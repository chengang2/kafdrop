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
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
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
  private static final int BATCH_RPC_TIMEOUT_MS = 15_000;
  private static final long BATCH_FUTURE_TIMEOUT_MS = 18_000L;
  private static final int DETAIL_RPC_TIMEOUT_MS = 3_000;
  private static final long DETAIL_FUTURE_TIMEOUT_MS = 4_000L;

  private final KafkaConfiguration kafkaConfiguration;
  private volatile AdminClient adminClient;
  private volatile boolean listGroupsByTypeSupported = true;
  private volatile boolean batchedOffsetFetchSupported = true;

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
    final long totalStartMs = System.currentTimeMillis();
    final var client = getAdminClient();

    final long listStartMs = System.currentTimeMillis();
    final Map<String, GroupListing> listingsById = listAllGroups(client);
    final long listMs = System.currentTimeMillis() - listStartMs;
    if (listingsById.isEmpty()) {
      return new RawConsumerClusterData(List.of(), Map.of(), Map.of());
    }

    final var groupIds = new ArrayList<>(listingsById.keySet());
    final long groupMetaStartMs = System.currentTimeMillis();
    final var groupMeta = fetchGroupDescriptionsAndOffsetsConcurrently(client, groupIds);
    final long groupMetaMs = System.currentTimeMillis() - groupMetaStartMs;
    final Map<String, ConsumerGroupDescription> descriptions = groupMeta.descriptions();
    final Map<String, Map<TopicPartition, Long>> offsetsByGroup = groupMeta.offsetsByGroup();

    final var referencedTopics = new HashSet<String>();
    final var committedPartitions = new HashSet<TopicPartition>();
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
        committedPartitions.add(tp);
      }
      for (var tp : assignedPartitions) {
        referencedTopics.add(tp.topic());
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

    final long topicsStartMs = System.currentTimeMillis();
    final Map<String, Integer> topicPartitionCounts = describeTopicPartitionCounts(client, referencedTopics);
    final long topicsMs = System.currentTimeMillis() - topicsStartMs;

    final Set<TopicPartition> existingCommittedPartitions = committedPartitions.stream()
      .filter(tp -> topicPartitionCounts.containsKey(tp.topic()))
      .collect(Collectors.toSet());

    final long offsetsStartMs = System.currentTimeMillis();
    final PartitionOffsetBounds offsetBounds = fetchPartitionOffsetBoundsBatch(client, existingCommittedPartitions);
    final long offsetsMs = System.currentTimeMillis() - offsetsStartMs;

    final long totalMs = System.currentTimeMillis() - totalStartMs;
    if (totalMs >= 2_000L) {
      LOG.info("Loaded consumer overview ({} groups, {} topics, {} partitions) in {}ms [listGroups={}ms, describeAndOffsets={}ms, describeTopics={}ms, listOffsets={}ms]",
        groupIds.size(), referencedTopics.size(), existingCommittedPartitions.size(),
        totalMs, listMs, groupMetaMs, topicsMs, offsetsMs);
    } else {
      LOG.debug("Loaded consumer overview ({} groups, {} topics, {} partitions) in {}ms [listGroups={}ms, describeAndOffsets={}ms, describeTopics={}ms, listOffsets={}ms]",
        groupIds.size(), referencedTopics.size(), existingCommittedPartitions.size(),
        totalMs, listMs, groupMetaMs, topicsMs, offsetsMs);
    }

    return new RawConsumerClusterData(rawGroups, topicPartitionCounts, offsetBounds.latestOffsets(), offsetBounds.earliestOffsets());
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
          batchedOffsetFetchSupported = false;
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
          batchedOffsetFetchSupported = false;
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

  /**
   * Fires both {@code describeConsumerGroups} and {@code listConsumerGroupOffsets} concurrently
   * before awaiting their futures so Kafka's AdminClient pipelines coordinator lookups and group
   * RPCs in parallel instead of waiting sequentially, with bounded per-batch deadlines.
   *
   * <p>On older brokers where batched {@code OffsetFetch v8} (KIP-709) may be unsupported,
   * kafka-clients 4.x {@code AdminApiDriver} falls back to sending 1 group per broker with
   * exponential backoff after every successful response ({@code clearInflightAndBackoff}),
   * causing multi-group batches to time out. Issuing concurrent 1-group {@code listConsumerGroupOffsets}
   * calls avoids that backoff path completely and pipelines at full network speed.
   */
  private GroupMetadataBatch fetchGroupDescriptionsAndOffsetsConcurrently(AdminClient client, List<String> groupIds) {
    final var descriptions = new HashMap<String, ConsumerGroupDescription>(groupIds.size());
    final var offsetsByGroup = new HashMap<String, Map<TopicPartition, Long>>(groupIds.size());

    final var batches = partitionList(groupIds, GROUP_BATCH_SIZE);
    final var describeOpts = new DescribeConsumerGroupsOptions().timeoutMs(BATCH_RPC_TIMEOUT_MS);
    final var offsetOpts = new ListConsumerGroupOffsetsOptions().timeoutMs(BATCH_RPC_TIMEOUT_MS);

    for (var batch : batches) {
      final boolean useBatchedOffsetFetch = batchedOffsetFetchSupported && batch.size() > 1;
      final DescribeConsumerGroupsResult described = client.describeConsumerGroups(batch, describeOpts);
      final ListConsumerGroupOffsetsResult batchedOffsetResult;
      final Map<String, ListConsumerGroupOffsetsResult> perGroupOffsetResults;

      if (useBatchedOffsetFetch) {
        final var specs = batch.stream()
          .collect(Collectors.toMap(Function.identity(), ignored -> new ListConsumerGroupOffsetsSpec()));
        batchedOffsetResult = client.listConsumerGroupOffsets(specs, offsetOpts);
        perGroupOffsetResults = null;
      } else {
        batchedOffsetResult = null;
        perGroupOffsetResults = new LinkedHashMap<>(batch.size());
        for (var groupId : batch) {
          perGroupOffsetResults.put(
            groupId,
            client.listConsumerGroupOffsets(Map.of(groupId, new ListConsumerGroupOffsetsSpec()), offsetOpts)
          );
        }
      }

      final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BATCH_FUTURE_TIMEOUT_MS);

      if (described != null && described.describedGroups() != null) {
        for (var entry : described.describedGroups().entrySet()) {
          final String groupId = entry.getKey();
          final long remainingMs = remainingMillis(deadlineNanos);
          try {
            final var description = entry.getValue().get(remainingMs, TimeUnit.MILLISECONDS);
            if (description != null) {
              descriptions.put(groupId, description);
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
          } catch (TimeoutException e) {
            LOG.warn("Timed out describing consumer group {}; skipping", groupId);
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

      for (var groupId : batch) {
        final ListConsumerGroupOffsetsResult offsetsResult = useBatchedOffsetFetch
          ? batchedOffsetResult
          : perGroupOffsetResults.get(groupId);
        if (offsetsResult == null) {
          continue;
        }
        final long remainingMs = remainingMillis(deadlineNanos);
        try {
          final Map<TopicPartition, OffsetAndMetadata> rawOffsets =
            offsetsResult.partitionsToOffsetAndMetadata(groupId).get(remainingMs, TimeUnit.MILLISECONDS);
          if (rawOffsets != null && !rawOffsets.isEmpty()) {
            final var cleaned = new HashMap<TopicPartition, Long>(rawOffsets.size());
            for (var entry : rawOffsets.entrySet()) {
              if (entry.getValue() != null) {
                cleaned.put(entry.getKey(), entry.getValue().offset());
              }
            }
            offsetsByGroup.put(groupId, cleaned);
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
        } catch (TimeoutException e) {
          if (useBatchedOffsetFetch) {
            batchedOffsetFetchSupported = false;
          }
          LOG.warn("Timed out listing offsets for consumer group {}; skipping", groupId);
        } catch (ExecutionException e) {
          final Throwable cause = e.getCause();
          if (cause instanceof GroupAuthorizationException || cause instanceof GroupIdNotFoundException) {
            LOG.debug("Skipping committed offsets for group {}: {}", groupId, cause.getMessage());
          } else {
            if (useBatchedOffsetFetch && cause instanceof org.apache.kafka.common.errors.TimeoutException) {
              batchedOffsetFetchSupported = false;
            }
            LOG.warn("Failed to list offsets for consumer group {}: {}", groupId, cause != null ? cause.getMessage() : e.getMessage());
          }
        }
      }
    }

    return new GroupMetadataBatch(descriptions, offsetsByGroup);
  }

  private static long remainingMillis(long deadlineNanos) {
    return Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
  }

  private record GroupMetadataBatch(
    Map<String, ConsumerGroupDescription> descriptions,
    Map<String, Map<TopicPartition, Long>> offsetsByGroup
  ) {
  }

  private Map<String, Integer> describeTopicPartitionCounts(AdminClient client, Collection<String> topics) {
    if (topics.isEmpty()) {
      return Map.of();
    }
    final var counts = new HashMap<String, Integer>(topics.size());
    final var topicList = new ArrayList<>(topics);
    final var describeOpts = new DescribeTopicsOptions().timeoutMs(BATCH_RPC_TIMEOUT_MS);
    for (var batch : partitionList(topicList, TOPIC_BATCH_SIZE)) {
      final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BATCH_FUTURE_TIMEOUT_MS);
      final var values = client.describeTopics(batch, describeOpts).topicNameValues();
      for (var entry : values.entrySet()) {
        final String topic = entry.getKey();
        try {
          final var description = entry.getValue().get(remainingMillis(deadlineNanos), TimeUnit.MILLISECONDS);
          if (description != null) {
            counts.put(topic, description.partitions().size());
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
        } catch (TimeoutException e) {
          LOG.warn("Timed out describing topic {} for consumer overview", topic);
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

  private PartitionOffsetBounds fetchPartitionOffsetBoundsBatch(AdminClient client, Collection<TopicPartition> partitions) {
    if (partitions.isEmpty()) {
      return new PartitionOffsetBounds(Map.of(), Map.of());
    }
    final var latestOffsets = new HashMap<TopicPartition, Long>(partitions.size());
    final var earliestOffsets = new HashMap<TopicPartition, Long>(partitions.size());
    final var partitionList = new ArrayList<>(partitions);
    final var listOpts = new ListOffsetsOptions().timeoutMs(BATCH_RPC_TIMEOUT_MS);
    for (var batch : partitionList(partitionList, PARTITION_OFFSET_BATCH_SIZE)) {
      final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(BATCH_FUTURE_TIMEOUT_MS);
      final var latestSpecs = batch.stream()
        .collect(Collectors.toMap(Function.identity(), ignored -> OffsetSpec.latest()));
      final var earliestSpecs = batch.stream()
        .collect(Collectors.toMap(Function.identity(), ignored -> OffsetSpec.earliest()));
      // Issue latest and earliest ListOffsets concurrently so both pipeline in a single round-trip window
      final var latestResult = client.listOffsets(latestSpecs, listOpts);
      final var earliestResult = client.listOffsets(earliestSpecs, listOpts);

      for (var tp : batch) {
        if (latestResult != null) {
          try {
            final var info = latestResult.partitionResult(tp).get(remainingMillis(deadlineNanos), TimeUnit.MILLISECONDS);
            if (info != null && info.offset() >= 0) {
              latestOffsets.put(tp, info.offset());
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
          } catch (TimeoutException e) {
            LOG.warn("Timed out fetching latest offset for {}; marking lag unavailable", tp);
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

        if (earliestResult != null) {
          try {
            final var info = earliestResult.partitionResult(tp).get(remainingMillis(deadlineNanos), TimeUnit.MILLISECONDS);
            if (info != null && info.offset() >= 0) {
              earliestOffsets.put(tp, info.offset());
            }
          } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Failed to load consumer group metadata from Kafka", e);
          } catch (TimeoutException e) {
            LOG.debug("Timed out fetching earliest offset for {}", tp);
          } catch (ExecutionException e) {
            final Throwable cause = e.getCause();
            if (cause instanceof UnknownTopicOrPartitionException
              || cause instanceof LeaderNotAvailableException
              || cause instanceof TopicAuthorizationException) {
              LOG.debug("Earliest offset unavailable for {}: {}", tp, cause.getMessage());
            } else {
              LOG.debug("Failed to fetch earliest offset for {}: {}", tp, cause != null ? cause.getMessage() : e.getMessage());
            }
          }
        }
      }
    }
    return new PartitionOffsetBounds(latestOffsets, earliestOffsets);
  }

  private record PartitionOffsetBounds(
    Map<TopicPartition, Long> latestOffsets,
    Map<TopicPartition, Long> earliestOffsets
  ) {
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
