/*
 * Copyright 2026 Kafdrop contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafdrop.consumers;

import jakarta.annotation.PreDestroy;
import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Batched Kafka {@link AdminClient} implementation of {@link ConsumerGroupAdminSource},
 * compatible with Kafka 3.4+ (including KRaft) and 4.x brokers.
 *
 * <p>Initializes its own lightweight {@link AdminClient} lazily on first use so homepage
 * and startup performance are completely unaffected when the Consumers view is unused.
 */
@Component
public class KafkaConsumerGroupAdminSource implements ConsumerGroupAdminSource {
  private static final Logger LOG = LoggerFactory.getLogger(KafkaConsumerGroupAdminSource.class);
  private static final int GROUP_BATCH_SIZE = 100;
  private static final int TOPIC_BATCH_SIZE = 200;
  private static final int PARTITION_OFFSET_BATCH_SIZE = 1_000;
  private static final int DETAIL_RPC_TIMEOUT_MS = 3_000;
  private static final long DETAIL_FUTURE_TIMEOUT_MS = 4_000L;

  private final KafkaConfiguration kafkaConfiguration;
  private volatile AdminClient adminClient;
  private volatile boolean listGroupsByTypeSupported = true;

  @Autowired
  public KafkaConsumerGroupAdminSource(KafkaConfiguration kafkaConfiguration) {
    this.kafkaConfiguration = kafkaConfiguration;
  }

  KafkaConsumerGroupAdminSource(KafkaConfiguration kafkaConfiguration, AdminClient adminClient) {
    this.kafkaConfiguration = kafkaConfiguration;
    this.adminClient = adminClient;
  }

  private AdminClient getAdminClient() {
    AdminClient client = this.adminClient;
    if (client == null) {
      synchronized (this) {
        client = this.adminClient;
        if (client == null) {
          final var properties = new Properties();
          kafkaConfiguration.applyCommon(properties);
          properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "kafdrop-consumers-admin");
          client = AdminClient.create(properties);
          this.adminClient = client;
        }
      }
    }
    return client;
  }

  @Override
  public RawConsumerClusterData loadAll() {
    final var client = getAdminClient();
    final Map<String, GroupListing> listingsById = listAllGroups(client);
    if (listingsById.isEmpty()) {
      return new RawConsumerClusterData(List.of(), Map.of(), Map.of());
    }

    final var groupIds = new ArrayList<>(listingsById.keySet());
    final Map<String, ConsumerGroupDescription> descriptions = describeGroupsBatch(client, groupIds);
    final Map<String, Map<TopicPartition, Long>> offsetsByGroup = listOffsetsByGroupBatch(client, groupIds);

    final var referencedTopics = new HashSet<String>();
    final var referencedPartitions = new HashSet<TopicPartition>();
    final var rawGroups = new ArrayList<RawGroupInfo>(groupIds.size());

    for (var groupId : groupIds) {
      final var listing = listingsById.get(groupId);
      final var description = descriptions.get(groupId);
      final var committedOffsets = offsetsByGroup.getOrDefault(groupId, Map.of());

      final var assignedPartitions = new HashSet<TopicPartition>();
      int memberCount = 0;
      if (description != null) {
        memberCount = description.members().size();
        for (MemberDescription member : description.members()) {
          if (member.assignment() != null && member.assignment().topicPartitions() != null) {
            assignedPartitions.addAll(member.assignment().topicPartitions());
          }
        }
      }

      for (var tp : committedOffsets.keySet()) {
        referencedTopics.add(tp.topic());
        referencedPartitions.add(tp);
      }
      for (var tp : assignedPartitions) {
        referencedTopics.add(tp.topic());
        referencedPartitions.add(tp);
      }

      rawGroups.add(new RawGroupInfo(
        groupId,
        resolveState(description, listing),
        resolveType(description, listing),
        memberCount,
        committedOffsets,
        assignedPartitions
      ));
    }

    final Map<String, Integer> topicPartitionCounts = describeTopicPartitionCounts(client, referencedTopics);
    final Set<TopicPartition> existingPartitions = referencedPartitions.stream()
      .filter(tp -> topicPartitionCounts.containsKey(tp.topic()))
      .collect(Collectors.toSet());
    final Map<TopicPartition, Long> latestOffsets = fetchLatestOffsetsBatch(client, existingPartitions);

    return new RawConsumerClusterData(rawGroups, topicPartitionCounts, latestOffsets);
  }

  @Override
  public ConsumerGroupDetailVO describeGroup(String groupId) {
    if (groupId == null || groupId.isBlank()) {
      return null;
    }
    try {
      final var options = new DescribeConsumerGroupsOptions().timeoutMs(DETAIL_RPC_TIMEOUT_MS);
      final var future = getAdminClient().describeConsumerGroups(List.of(groupId), options).describedGroups().get(groupId);
      if (future == null) {
        return null;
      }
      final ConsumerGroupDescription description = future.get(DETAIL_FUTURE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
      if (description == null) {
        return null;
      }
      return toGroupDetail(description);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    } catch (TimeoutException e) {
      LOG.debug("Timed out describing consumer group {}: {}", groupId, e.getMessage());
      return null;
    } catch (ExecutionException e) {
      final Throwable cause = e.getCause() != null ? e.getCause() : e;
      LOG.debug("Unable to describe consumer group {}: {}", groupId, cause.getMessage());
      return null;
    } catch (RuntimeException e) {
      LOG.debug("Unable to describe consumer group {}: {}", groupId, e.getMessage());
      return null;
    }
  }

  static ConsumerGroupDetailVO toGroupDetail(ConsumerGroupDescription description) {
    final var coordinator = description.coordinator();
    final Integer coordinatorId = (coordinator != null && coordinator.id() >= 0) ? coordinator.id() : null;
    final String coordinatorEndpoint = (coordinator != null && coordinator.host() != null && !coordinator.host().isBlank())
      ? (coordinator.host() + ":" + coordinator.port())
      : null;

    final var members = new ArrayList<ConsumerGroupDetailVO.ConsumerMemberVO>(description.members().size());
    final var partitionOwners = new HashMap<String, ConsumerGroupDetailVO.ConsumerMemberVO>();

    final var sortedMembers = new ArrayList<>(description.members());
    sortedMembers.sort(Comparator
      .comparing((MemberDescription m) -> m.clientId() != null ? m.clientId() : "", String.CASE_INSENSITIVE_ORDER)
      .thenComparing(m -> m.host() != null ? m.host() : "", String.CASE_INSENSITIVE_ORDER)
      .thenComparing(m -> m.consumerId() != null ? m.consumerId() : ""));

    for (var member : sortedMembers) {
      final var partitionsByTopic = new TreeMap<String, TreeSet<Integer>>();
      int assignedCount = 0;
      if (member.assignment() != null && member.assignment().topicPartitions() != null) {
        for (var tp : member.assignment().topicPartitions()) {
          partitionsByTopic.computeIfAbsent(tp.topic(), ignored -> new TreeSet<>()).add(tp.partition());
          assignedCount++;
        }
      }
      final String summary = formatAssignedPartitions(partitionsByTopic);
      final var memberVo = new ConsumerGroupDetailVO.ConsumerMemberVO(
        member.consumerId(),
        member.clientId(),
        member.host(),
        member.groupInstanceId().orElse(null),
        assignedCount,
        summary
      );
      members.add(memberVo);

      for (var entry : partitionsByTopic.entrySet()) {
        for (int partitionId : entry.getValue()) {
          partitionOwners.put(ConsumerGroupDetailVO.ownerKey(entry.getKey(), partitionId), memberVo);
        }
      }
    }

    return new ConsumerGroupDetailVO(
      description.groupId(),
      resolveState(description, null),
      resolveType(description, null),
      description.partitionAssignor(),
      coordinatorId,
      coordinatorEndpoint,
      members,
      partitionOwners
    );
  }

  private static String formatAssignedPartitions(Map<String, TreeSet<Integer>> partitionsByTopic) {
    if (partitionsByTopic.isEmpty()) {
      return "-";
    }
    return partitionsByTopic.entrySet().stream()
      .map(entry -> entry.getKey() + " [" + entry.getValue().stream().map(String::valueOf).collect(Collectors.joining(", ")) + "]")
      .collect(Collectors.joining("; "));
  }

  private Map<String, GroupListing> listAllGroups(AdminClient client) {
    final var listingsById = new LinkedHashMap<String, GroupListing>();
    try {
      if (!listGroupsByTypeSupported) {
        final var fallbackResult = client.listGroups();
        for (var listing : fallbackResult.valid().get()) {
          listingsById.putIfAbsent(listing.groupId(), listing);
        }
        fallbackResult.errors().get().forEach(err -> LOG.warn("Error listing consumer groups", err));
        return listingsById;
      }

      final var options = new ListGroupsOptions()
        .withTypes(Set.of(GroupType.CLASSIC, GroupType.CONSUMER, GroupType.STREAMS));
      var result = client.listGroups(options);
      boolean needsFallback = false;
      try {
        for (var listing : result.valid().get()) {
          listingsById.put(listing.groupId(), listing);
        }
        final var errors = result.errors().get();
        if (errors.stream().anyMatch(UnsupportedVersionException.class::isInstance)) {
          needsFallback = true;
          if (listingsById.isEmpty()) {
            listGroupsByTypeSupported = false;
          }
          errors.stream()
            .filter(err -> !(err instanceof UnsupportedVersionException))
            .forEach(err -> LOG.warn("Error listing consumer groups", err));
        } else {
          errors.forEach(err -> LOG.warn("Error listing consumer groups", err));
        }
      } catch (ExecutionException e) {
        if (e.getCause() instanceof UnsupportedVersionException) {
          needsFallback = true;
          if (listingsById.isEmpty()) {
            listGroupsByTypeSupported = false;
          }
        } else {
          throw e;
        }
      }

      if (needsFallback) {
        LOG.debug("Broker does not support ListGroups v5 group type filter; falling back to listing all groups");
        final var fallbackResult = client.listGroups();
        for (var listing : fallbackResult.valid().get()) {
          listingsById.putIfAbsent(listing.groupId(), listing);
        }
        fallbackResult.errors().get().forEach(err -> LOG.warn("Error listing consumer groups", err));
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
    } catch (ExecutionException e) {
      throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
    }
    return listingsById;
  }

  private Map<String, ConsumerGroupDescription> describeGroupsBatch(AdminClient client, List<String> groupIds) {
    final var result = new HashMap<String, ConsumerGroupDescription>(groupIds.size());
    for (var batch : partitionList(groupIds, GROUP_BATCH_SIZE)) {
      final var described = client.describeConsumerGroups(batch).describedGroups();
      for (var entry : described.entrySet()) {
        final String groupId = entry.getKey();
        try {
          final var description = entry.getValue().get();
          if (description != null) {
            result.put(groupId, description);
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
        } catch (ExecutionException e) {
          final Throwable cause = e.getCause();
          if (cause instanceof GroupAuthorizationException || cause instanceof GroupIdNotFoundException) {
            LOG.debug("Skipping group description for {}: {}", groupId, cause.getMessage());
          } else {
            LOG.warn("Failed to describe consumer group {}: {}", groupId, cause != null ? cause.getMessage() : e.getMessage());
          }
        }
      }
    }
    return result;
  }

  private Map<String, Map<TopicPartition, Long>> listOffsetsByGroupBatch(AdminClient client, List<String> groupIds) {
    final var result = new HashMap<String, Map<TopicPartition, Long>>(groupIds.size());
    for (var batch : partitionList(groupIds, GROUP_BATCH_SIZE)) {
      final var specs = batch.stream()
        .collect(Collectors.toMap(Function.identity(), ignored -> new ListConsumerGroupOffsetsSpec()));
      final var offsetsResult = client.listConsumerGroupOffsets(specs);
      for (var groupId : batch) {
        try {
          final Map<TopicPartition, OffsetAndMetadata> rawOffsets =
            offsetsResult.partitionsToOffsetAndMetadata(groupId).get();
          if (rawOffsets != null && !rawOffsets.isEmpty()) {
            final var cleaned = new HashMap<TopicPartition, Long>(rawOffsets.size());
            for (var entry : rawOffsets.entrySet()) {
              if (entry.getValue() != null) {
                cleaned.put(entry.getKey(), entry.getValue().offset());
              }
            }
            result.put(groupId, cleaned);
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
        } catch (ExecutionException e) {
          final Throwable cause = e.getCause();
          if (cause instanceof GroupAuthorizationException || cause instanceof GroupIdNotFoundException) {
            LOG.debug("Skipping committed offsets for group {}: {}", groupId, cause.getMessage());
          } else {
            LOG.warn("Failed to list offsets for consumer group {}: {}", groupId, cause != null ? cause.getMessage() : e.getMessage());
          }
        }
      }
    }
    return result;
  }

  private Map<String, Integer> describeTopicPartitionCounts(AdminClient client, Collection<String> topics) {
    if (topics.isEmpty()) {
      return Map.of();
    }
    final var counts = new HashMap<String, Integer>(topics.size());
    final var topicList = new ArrayList<>(topics);
    for (var batch : partitionList(topicList, TOPIC_BATCH_SIZE)) {
      final var values = client.describeTopics(batch).topicNameValues();
      for (var entry : values.entrySet()) {
        final String topic = entry.getKey();
        try {
          final var description = entry.getValue().get();
          if (description != null) {
            counts.put(topic, description.partitions().size());
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
        } catch (ExecutionException e) {
          final Throwable cause = e.getCause();
          if (cause instanceof UnknownTopicOrPartitionException || cause instanceof TopicAuthorizationException) {
            LOG.debug("Topic {} metadata unavailable for consumer overview: {}", topic, cause.getMessage());
          } else {
            LOG.warn("Failed to describe topic {} for consumer overview: {}", topic, cause != null ? cause.getMessage() : e.getMessage());
          }
        }
      }
    }
    return counts;
  }

  private Map<TopicPartition, Long> fetchLatestOffsetsBatch(AdminClient client, Collection<TopicPartition> partitions) {
    if (partitions.isEmpty()) {
      return Map.of();
    }
    final var latestOffsets = new HashMap<TopicPartition, Long>(partitions.size());
    final var partitionList = new ArrayList<>(partitions);
    for (var batch : partitionList(partitionList, PARTITION_OFFSET_BATCH_SIZE)) {
      final var specs = batch.stream()
        .collect(Collectors.toMap(Function.identity(), ignored -> OffsetSpec.latest()));
      final var offsetsResult = client.listOffsets(specs);
      for (var tp : batch) {
        try {
          final var info = offsetsResult.partitionResult(tp).get();
          if (info != null && info.offset() >= 0) {
            latestOffsets.put(tp, info.offset());
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
        } catch (ExecutionException e) {
          final Throwable cause = e.getCause();
          if (cause instanceof UnknownTopicOrPartitionException
            || cause instanceof LeaderNotAvailableException
            || cause instanceof TopicAuthorizationException) {
            LOG.debug("Latest offset unavailable for {}: {}", tp, cause.getMessage());
          } else {
            LOG.warn("Failed to fetch latest offset for {}: {}", tp, cause != null ? cause.getMessage() : e.getMessage());
          }
        }
      }
    }
    return latestOffsets;
  }

  static String resolveState(ConsumerGroupDescription description, GroupListing listing) {
    if (description != null && description.groupState() != null && description.groupState() != GroupState.UNKNOWN) {
      return description.groupState().toString();
    }
    if (listing != null && listing.groupState().isPresent() && listing.groupState().get() != GroupState.UNKNOWN) {
      return listing.groupState().get().toString();
    }
    return "Unknown";
  }

  static String resolveType(ConsumerGroupDescription description, GroupListing listing) {
    if (description != null && description.type() != null && description.type() != GroupType.UNKNOWN) {
      return formatGroupType(description.type());
    }
    if (listing != null && listing.type().isPresent() && listing.type().get() != GroupType.UNKNOWN) {
      return formatGroupType(listing.type().get());
    }
    return "Classic";
  }

  private static String formatGroupType(GroupType groupType) {
    return switch (groupType) {
      case CLASSIC -> "Classic";
      case CONSUMER -> "Consumer";
      case STREAMS -> "Streams";
      default -> groupType.toString();
    };
  }

  private static <T> List<List<T>> partitionList(List<T> items, int batchSize) {
    final var batches = new ArrayList<List<T>>();
    for (int i = 0; i < items.size(); i += batchSize) {
      batches.add(items.subList(i, Math.min(i + batchSize, items.size())));
    }
    return batches;
  }

  @PreDestroy
  public void shutdown() {
    final AdminClient client = this.adminClient;
    if (client != null) {
      try {
        client.close(Duration.ofSeconds(3));
      } catch (Exception ex) {
        LOG.debug("Error closing consumers AdminClient: {}", ex.getMessage());
      }
    }
  }
}
