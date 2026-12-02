package kafdrop.service;

import jakarta.annotation.PostConstruct;
import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.DeleteTopicsOptions;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.ConfigResource.Type;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;

@Service
public final class KafkaHighLevelAdminClient {
  private static final Logger LOG = LoggerFactory.getLogger(KafkaHighLevelAdminClient.class);
  private static final int GROUP_OFFSET_BATCH_SIZE = 100;
  private static final int GROUP_OFFSET_RPC_TIMEOUT_MS = 15_000;
  private static final long GROUP_OFFSET_FUTURE_TIMEOUT_MS = 18_000L;

  private final KafkaConfiguration kafkaConfiguration;

  private AdminClient adminClient;
  private volatile boolean listGroupsByTypeSupported = true;
  private volatile boolean batchedOffsetFetchSupported = true;

  public KafkaHighLevelAdminClient(KafkaConfiguration kafkaConfiguration) {
    this.kafkaConfiguration = kafkaConfiguration;
  }

  @PostConstruct
  public void init() {
    final var properties = new Properties();
    kafkaConfiguration.applyCommon(properties);
    properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "kafdrop-admin");
    adminClient = AdminClient.create(properties);
  }

  final class ClusterDescription {
    final Collection<Node> nodes;
    final Node controller;
    final String clusterId;

    ClusterDescription(Collection<Node> nodes, Node controller, String clusterId) {
      this.nodes = nodes;
      this.controller = controller;
      this.clusterId = clusterId;
    }
  }

  ClusterDescription describeCluster() {
    final var result = adminClient.describeCluster();
    final Collection<Node> nodes;
    final Node controller;
    final String clusterId;
    try {
      nodes = result.nodes().get();
      controller = result.controller().get();
      clusterId = result.clusterId().get();
    } catch (InterruptedException | ExecutionException e) {
      throw new KafkaAdminClientException(e);
    }

    return new ClusterDescription(nodes, controller, clusterId);
  }

  Set<String> listConsumerGroups() {
    final Collection<GroupListing> groupListing = new ArrayList<>();
    try {
      if (!listGroupsByTypeSupported) {
        final var result = adminClient.listGroups();
        groupListing.addAll(result.valid().get());
        result.errors().get().forEach(error -> LOG.warn("Error listing consumer groups", error));
      } else {
        ListGroupsOptions options = new ListGroupsOptions();
        options.withTypes(Set.of(GroupType.CLASSIC, GroupType.CONSUMER, GroupType.STREAMS));

        var result = adminClient.listGroups(options);
        groupListing.addAll(result.valid().get());
        var errors = result.errors().get();
        // Listing groups by type needs ListGroups v5. Older brokers only have classic groups, so list them all,
        // keeping the groups that brokers supporting v5 already returned.
        if (errors.stream().anyMatch(UnsupportedVersionException.class::isInstance)) {
          errors.stream()
            .filter(error -> !(error instanceof UnsupportedVersionException))
            .forEach(error -> LOG.warn("Error listing consumer groups", error));
          batchedOffsetFetchSupported = false;
          if (groupListing.isEmpty()) {
            listGroupsByTypeSupported = false;
          }
          LOG.debug("Broker does not support listing groups by type; listing all groups");
          result = adminClient.listGroups();
          groupListing.addAll(result.valid().get());
          errors = result.errors().get();
        }
        errors.forEach(error -> LOG.warn("Error listing consumer groups", error));
      }
    } catch (InterruptedException | ExecutionException e) {
      throw new KafkaAdminClientException(e);
    }
    return groupListing.stream().map(GroupListing::groupId).collect(Collectors.toSet());
  }

  Map<TopicPartition, OffsetAndMetadata> listConsumerGroupOffsetsIfAuthorized(String groupId) {
    final var offsets = adminClient.listConsumerGroupOffsets(groupId);

    return getGroupOffsets(offsets, groupId);
  }

  Map<String, Map<TopicPartition, OffsetAndMetadata>> listConsumerGroupOffsetsBatch(Set<String> groupIds) {
    return listConsumerGroupOffsetsBatch(groupIds, null);
  }

  Map<String, Map<TopicPartition, OffsetAndMetadata>> listConsumerGroupOffsetsBatch(
    Set<String> groupIds,
    Collection<TopicPartition> topicPartitions) {
    if (groupIds == null || groupIds.isEmpty()) {
      return Collections.emptyMap();
    }

    final var groupList = new ArrayList<>(groupIds);
    final var offsetsByGroup = new HashMap<String, Map<TopicPartition, OffsetAndMetadata>>(groupList.size(), 1f);
    final boolean filterPartitions = topicPartitions != null && !topicPartitions.isEmpty();
    final var options = new ListConsumerGroupOffsetsOptions().timeoutMs(GROUP_OFFSET_RPC_TIMEOUT_MS);

    for (int i = 0; i < groupList.size(); i += GROUP_OFFSET_BATCH_SIZE) {
      final var batch = groupList.subList(i, Math.min(i + GROUP_OFFSET_BATCH_SIZE, groupList.size()));
      final boolean useBatchedOffsetFetch = batchedOffsetFetchSupported && batch.size() > 1;
      final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(GROUP_OFFSET_FUTURE_TIMEOUT_MS);

      if (useBatchedOffsetFetch) {
        final var groupSpecs = batch.stream()
          .collect(Collectors.toMap(
            Function.identity(),
            ignored -> filterPartitions
              ? new ListConsumerGroupOffsetsSpec().topicPartitions(topicPartitions)
              : new ListConsumerGroupOffsetsSpec()
          ));
        final var result = adminClient.listConsumerGroupOffsets(groupSpecs, options);

        for (var groupId : batch) {
          offsetsByGroup.put(groupId, getBatchGroupOffsets(result, groupId, deadlineNanos, true));
        }
      } else {
        // Older brokers without batched OffsetFetch v8 hit kafka-clients 4.x AdminApiDriver's
        // per-group exponential backoff when given a multi-group map. Issuing concurrent 1-group
        // calls pipelines at wire speed with zero backoff.
        final var perGroupResults = new LinkedHashMap<String, ListConsumerGroupOffsetsResult>(batch.size());
        for (var groupId : batch) {
          final var spec = filterPartitions
            ? new ListConsumerGroupOffsetsSpec().topicPartitions(topicPartitions)
            : new ListConsumerGroupOffsetsSpec();
          perGroupResults.put(groupId, adminClient.listConsumerGroupOffsets(Map.of(groupId, spec), options));
        }
        for (var entry : perGroupResults.entrySet()) {
          offsetsByGroup.put(entry.getKey(), getBatchGroupOffsets(entry.getValue(), entry.getKey(), deadlineNanos, false));
        }
      }
    }

    return offsetsByGroup;
  }

  private Map<TopicPartition, OffsetAndMetadata> getBatchGroupOffsets(ListConsumerGroupOffsetsResult result,
                                                                      String groupId,
                                                                      long deadlineNanos,
                                                                      boolean wasBatched) {
    if (result == null) {
      return Collections.emptyMap();
    }
    final long remainingMs = Math.max(1L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
    try {
      final var offsets = result.partitionsToOffsetAndMetadata(groupId).get(remainingMs, TimeUnit.MILLISECONDS);
      return offsets != null ? offsets : Collections.emptyMap();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new KafkaAdminClientException(e);
    } catch (TimeoutException e) {
      if (wasBatched) {
        batchedOffsetFetchSupported = false;
      }
      LOG.warn("Timed out listing consumer group {} offsets; skipping", groupId);
      return Collections.emptyMap();
    } catch (ExecutionException e) {
      final Throwable cause = e.getCause();
      if (cause instanceof GroupAuthorizationException || cause instanceof GroupIdNotFoundException) {
        LOG.debug("Skipping consumer group {} offsets: {}", groupId, cause.getMessage());
        return Collections.emptyMap();
      } else if (cause instanceof org.apache.kafka.common.errors.TimeoutException) {
        if (wasBatched) {
          batchedOffsetFetchSupported = false;
        }
        LOG.warn("Timed out listing consumer group {} offsets: {}; skipping", groupId, cause.getMessage());
        return Collections.emptyMap();
      } else {
        throw new KafkaAdminClientException(e);
      }
    }
  }

  private Map<TopicPartition, OffsetAndMetadata> getGroupOffsets(ListConsumerGroupOffsetsResult result,
                                                                 String groupId) {
    try {
      return result.partitionsToOffsetAndMetadata(groupId).get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new KafkaAdminClientException(e);
    } catch (ExecutionException e) {
      if (e.getCause() instanceof GroupAuthorizationException || e.getCause() instanceof GroupIdNotFoundException) {
        LOG.debug("Skipping consumer group {} offsets: {}", groupId, e.getCause().getMessage());
        return Collections.emptyMap();
      } else {
        throw new KafkaAdminClientException(e);
      }
    }
  }

  Map<String, Config> describeTopicConfigs(Set<String> topicNames) {
    final var resources = topicNames.stream()
      .map(topic -> new ConfigResource(Type.TOPIC, topic))
      .collect(Collectors.toList());
    final var result = adminClient.describeConfigs(resources);
    final Map<String, Config> configsByTopic;
    try {
      final var allConfigs = result.all().get();
      configsByTopic = new HashMap<>(allConfigs.size(), 1f);
      for (var entry : allConfigs.entrySet()) {
        configsByTopic.put(entry.getKey().name(), entry.getValue());
      }
    } catch (InterruptedException | ExecutionException e) {
      if (e.getCause() instanceof UnsupportedVersionException) {
        return Map.of();
      } else if (e.getCause() instanceof TopicAuthorizationException) {
        printAcls();
        return Map.of();
      }
      throw new KafkaAdminClientException(e);
    }
    return configsByTopic;
  }

  /**
   * Create topic or throw ${@code KafkaAdminClientException}
   *
   * @param newTopic topic to create
   * @throws KafkaAdminClientException if computation threw an Exception
   */
  void createTopic(NewTopic newTopic) {
    final var creationResult = adminClient.createTopics(List.of(newTopic));
    try {
      creationResult.all().get();
      LOG.info("Topic {} successfully created", newTopic.name());
    } catch (InterruptedException | ExecutionException e) {
      LOG.error("Error while creating topic", e);
      throw new KafkaAdminClientException(e);
    }
  }

  /**
   * Delete topic or throw ${@code KafkaAdminClientException}
   *
   * @param topic name of the topic to delete
   * @throws KafkaAdminClientException if computation threw an Exception
   */
  void deleteTopic(String topic) {
    DeleteTopicsOptions options = new DeleteTopicsOptions();
    options.timeoutMs(5000); // timeout after 5 seconds
    final var deleteTopicsResult = adminClient.deleteTopics(List.of(topic), options);
    try {
      deleteTopicsResult.all().get();
      LOG.info("Topic {} successfully deleted", topic);
    } catch (InterruptedException | ExecutionException e) {
      LOG.error("Error while deleting topic", e);
      throw new KafkaAdminClientException(e);
    }
  }

  Collection<AclBinding> listAcls() {
    final Collection<AclBinding> aclsBindings;
    try {
      aclsBindings = adminClient.describeAcls(new AclBindingFilter(ResourcePatternFilter.ANY,
          AccessControlEntryFilter.ANY))
        .values().get();
    } catch (InterruptedException | ExecutionException e) {
      if (e.getCause() instanceof SecurityDisabledException) {
        return Collections.emptyList();
      } else {
        throw new KafkaAdminClientException(e);
      }
    }
    return aclsBindings;
  }

  private void printAcls() {
    try {
      final var acls = adminClient.describeAcls(new AclBindingFilter(ResourcePatternFilter.ANY,
        AccessControlEntryFilter.ANY)).values().get();
      final var newlineDelimitedAcls = new StringBuilder();
      for (var acl : acls) {
        newlineDelimitedAcls.append('\n').append(acl);
      }
      LOG.info("ACLs: {}", newlineDelimitedAcls);
    } catch (InterruptedException | ExecutionException e) {
      LOG.error("Error describing ACLs", e);
    }
  }
}
