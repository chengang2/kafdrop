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

package kafdrop.metrics;

import com.fasterxml.jackson.annotation.JsonIgnore;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Immutable point-in-time snapshot of cluster-wide and per-topic JMX metrics.
 */
public final class ClusterJmxMetricsSnapshot {
  private static final DateTimeFormatter TIME_FORMATTER =
    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault());

  private final boolean enabled;
  private final Instant lastUpdated;
  private final TopicJmxMetrics clusterMetrics;
  private final Map<String, TopicJmxMetrics> topicMetrics;
  private final Map<Integer, TopicJmxMetrics> brokerMetrics;
  private final Map<Integer, BrokerHealthMetrics> brokerHealthMetrics;
  private final Map<Integer, Long> brokerLogSizes;
  private final Map<String, Long> topicLogSizes;
  private final Map<String, Map<Integer, Long>> topicPartitionLogSizes;
  private final Map<Integer, String> brokerVersions;
  private final List<BrokerJmxStatus> brokerStatuses;
  private final String globalError;

  public ClusterJmxMetricsSnapshot(boolean enabled,
                                   Instant lastUpdated,
                                   TopicJmxMetrics clusterMetrics,
                                   Map<String, TopicJmxMetrics> topicMetrics,
                                   List<BrokerJmxStatus> brokerStatuses,
                                   String globalError) {
    this(enabled, lastUpdated, clusterMetrics, topicMetrics, Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), brokerStatuses, globalError);
  }

  public ClusterJmxMetricsSnapshot(boolean enabled,
                                   Instant lastUpdated,
                                   TopicJmxMetrics clusterMetrics,
                                   Map<String, TopicJmxMetrics> topicMetrics,
                                   Map<Integer, TopicJmxMetrics> brokerMetrics,
                                   Map<Integer, Long> brokerLogSizes,
                                   List<BrokerJmxStatus> brokerStatuses,
                                   String globalError) {
    this(enabled, lastUpdated, clusterMetrics, topicMetrics, brokerMetrics, Map.of(), brokerLogSizes, Map.of(), Map.of(), Map.of(), brokerStatuses, globalError);
  }

  public ClusterJmxMetricsSnapshot(boolean enabled,
                                   Instant lastUpdated,
                                   TopicJmxMetrics clusterMetrics,
                                   Map<String, TopicJmxMetrics> topicMetrics,
                                   Map<Integer, TopicJmxMetrics> brokerMetrics,
                                   Map<Integer, Long> brokerLogSizes,
                                   Map<Integer, String> brokerVersions,
                                   List<BrokerJmxStatus> brokerStatuses,
                                   String globalError) {
    this(enabled, lastUpdated, clusterMetrics, topicMetrics, brokerMetrics, Map.of(), brokerLogSizes, Map.of(), Map.of(), brokerVersions, brokerStatuses, globalError);
  }

  public ClusterJmxMetricsSnapshot(boolean enabled,
                                   Instant lastUpdated,
                                   TopicJmxMetrics clusterMetrics,
                                   Map<String, TopicJmxMetrics> topicMetrics,
                                   Map<Integer, TopicJmxMetrics> brokerMetrics,
                                   Map<Integer, Long> brokerLogSizes,
                                   Map<String, Long> topicLogSizes,
                                   Map<Integer, String> brokerVersions,
                                   List<BrokerJmxStatus> brokerStatuses,
                                   String globalError) {
    this(enabled, lastUpdated, clusterMetrics, topicMetrics, brokerMetrics, Map.of(), brokerLogSizes, topicLogSizes, Map.of(), brokerVersions, brokerStatuses, globalError);
  }

  public ClusterJmxMetricsSnapshot(boolean enabled,
                                   Instant lastUpdated,
                                   TopicJmxMetrics clusterMetrics,
                                   Map<String, TopicJmxMetrics> topicMetrics,
                                   Map<Integer, TopicJmxMetrics> brokerMetrics,
                                   Map<Integer, BrokerHealthMetrics> brokerHealthMetrics,
                                   Map<Integer, Long> brokerLogSizes,
                                   Map<String, Long> topicLogSizes,
                                   Map<String, Map<Integer, Long>> topicPartitionLogSizes,
                                   Map<Integer, String> brokerVersions,
                                   List<BrokerJmxStatus> brokerStatuses,
                                   String globalError) {
    this.enabled = enabled;
    this.lastUpdated = lastUpdated;
    this.clusterMetrics = clusterMetrics != null ? clusterMetrics : TopicJmxMetrics.ZERO;
    this.topicMetrics = topicMetrics != null ? Collections.unmodifiableMap(topicMetrics) : Collections.emptyMap();
    this.brokerMetrics = brokerMetrics != null ? Collections.unmodifiableMap(brokerMetrics) : Collections.emptyMap();
    this.brokerHealthMetrics = brokerHealthMetrics != null ? Collections.unmodifiableMap(brokerHealthMetrics) : Collections.emptyMap();
    this.brokerLogSizes = brokerLogSizes != null ? Collections.unmodifiableMap(brokerLogSizes) : Collections.emptyMap();
    this.topicLogSizes = topicLogSizes != null ? Collections.unmodifiableMap(topicLogSizes) : Collections.emptyMap();
    if (topicPartitionLogSizes == null || topicPartitionLogSizes.isEmpty()) {
      this.topicPartitionLogSizes = Collections.emptyMap();
    } else {
      final var copied = new HashMap<String, Map<Integer, Long>>(topicPartitionLogSizes.size());
      for (var entry : topicPartitionLogSizes.entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null) {
          copied.put(entry.getKey(), Collections.unmodifiableMap(new HashMap<>(entry.getValue())));
        }
      }
      this.topicPartitionLogSizes = Collections.unmodifiableMap(copied);
    }
    this.brokerVersions = brokerVersions != null ? Collections.unmodifiableMap(brokerVersions) : Collections.emptyMap();
    this.brokerStatuses = brokerStatuses != null ? List.copyOf(brokerStatuses) : List.of();
    this.globalError = globalError;
  }

  public static ClusterJmxMetricsSnapshot disabled() {
    return new ClusterJmxMetricsSnapshot(false, null, TopicJmxMetrics.ZERO, Collections.emptyMap(), List.of(), null);
  }

  public static ClusterJmxMetricsSnapshot pending() {
    return new ClusterJmxMetricsSnapshot(true, null, TopicJmxMetrics.ZERO, Collections.emptyMap(), List.of(), null);
  }

  public boolean isEnabled() {
    return enabled;
  }

  public Instant getLastUpdated() {
    return lastUpdated;
  }

  public String getFormattedLastUpdated() {
    return lastUpdated != null ? TIME_FORMATTER.format(lastUpdated) : "-";
  }

  public TopicJmxMetrics getClusterMetrics() {
    return clusterMetrics;
  }

  public Map<String, TopicJmxMetrics> getTopicMetrics() {
    return topicMetrics;
  }

  public Map<Integer, TopicJmxMetrics> getBrokerMetrics() {
    return brokerMetrics;
  }

  public Map<Integer, BrokerHealthMetrics> getBrokerHealthMetrics() {
    return brokerHealthMetrics;
  }

  public BrokerHealthMetrics getHealthForBroker(int brokerId) {
    if (!enabled) {
      return null;
    }
    return brokerHealthMetrics.get(brokerId);
  }

  public Map<Integer, Long> getBrokerLogSizes() {
    return brokerLogSizes;
  }

  public Map<String, Long> getTopicLogSizes() {
    return topicLogSizes;
  }

  @JsonIgnore
  public Map<String, Map<Integer, Long>> getTopicPartitionLogSizes() {
    return topicPartitionLogSizes;
  }

  public Long getTopicLogSizeBytes(String topicName) {
    return topicName != null ? topicLogSizes.get(topicName) : null;
  }

  public String getFormattedTopicLogSize(String topicName) {
    final Long bytes = getTopicLogSizeBytes(topicName);
    return bytes != null ? MetricRateFormatter.formatBytes(bytes) : "-";
  }

  public String getExactTopicLogSize(String topicName) {
    final Long bytes = getTopicLogSizeBytes(topicName);
    return bytes != null ? MetricRateFormatter.formatExactBytes(bytes) : "-";
  }

  public Long getPartitionLogSizeBytes(String topicName, int partitionId) {
    if (topicName == null) {
      return null;
    }
    final Map<Integer, Long> partitions = topicPartitionLogSizes.get(topicName);
    return partitions != null ? partitions.get(partitionId) : null;
  }

  public String getFormattedPartitionLogSize(String topicName, int partitionId) {
    final Long bytes = getPartitionLogSizeBytes(topicName, partitionId);
    return bytes != null ? MetricRateFormatter.formatBytes(bytes) : "-";
  }

  public String getExactPartitionLogSize(String topicName, int partitionId) {
    final Long bytes = getPartitionLogSizeBytes(topicName, partitionId);
    return bytes != null ? MetricRateFormatter.formatExactBytes(bytes) : "-";
  }

  public Map<Integer, String> getBrokerVersions() {
    return brokerVersions;
  }

  public String getVersionForBroker(int brokerId) {
    return brokerVersions.get(brokerId);
  }

  /**
   * Returns scraped JMX metrics for a single broker, or {@code null} if JMX is disabled
   * or that broker could not be reached in the latest snapshot.
   */
  public TopicJmxMetrics getMetricsForBroker(int brokerId) {
    if (!enabled) {
      return null;
    }
    return brokerMetrics.get(brokerId);
  }

  public BrokerJmxStatus getStatusForBroker(int brokerId) {
    for (var status : brokerStatuses) {
      if (status.getBrokerId() == brokerId) {
        return status;
      }
    }
    return null;
  }

  public boolean isBrokerReachable(int brokerId) {
    final var status = getStatusForBroker(brokerId);
    return status != null && status.isReachable();
  }

  public Integer getBrokerJmxPort(int brokerId) {
    final var status = getStatusForBroker(brokerId);
    return status != null ? status.getJmxPort() : null;
  }

  public Long getBrokerLogSizeBytes(int brokerId) {
    return brokerLogSizes.get(brokerId);
  }

  public String getFormattedBrokerLogSize(int brokerId) {
    final Long bytes = brokerLogSizes.get(brokerId);
    return bytes != null ? MetricRateFormatter.formatBytes(bytes) : "-";
  }

  public String getExactBrokerLogSize(int brokerId) {
    final Long bytes = brokerLogSizes.get(brokerId);
    return bytes != null ? MetricRateFormatter.formatExactBytes(bytes) : "-";
  }

  /**
   * Returns aggregated metrics for the given topic if at least one broker JMX endpoint is reachable.
   * When a topic has had no recent traffic on any broker, Kafka omits its per-topic MBean so zero rates are returned.
   * Returns {@code null} when JMX is disabled or no broker is currently reachable.
   */
  public TopicJmxMetrics getMetricsForTopic(String topicName) {
    if (!enabled || !isAnyBrokerReachable()) {
      return null;
    }
    return topicMetrics.getOrDefault(topicName, TopicJmxMetrics.ZERO);
  }

  public List<BrokerJmxStatus> getBrokerStatuses() {
    return brokerStatuses;
  }

  public List<BrokerJmxStatus> getUnreachableBrokers() {
    return brokerStatuses.stream().filter(s -> !s.isReachable()).toList();
  }

  public int getTotalBrokerCount() {
    return brokerStatuses.size();
  }

  public int getReachableBrokerCount() {
    return (int) brokerStatuses.stream().filter(BrokerJmxStatus::isReachable).count();
  }

  public boolean isAnyBrokerReachable() {
    return brokerStatuses.stream().anyMatch(BrokerJmxStatus::isReachable);
  }

  public boolean isAllBrokersReachable() {
    return !brokerStatuses.isEmpty() && getReachableBrokerCount() == brokerStatuses.size();
  }

  public String getGlobalError() {
    return globalError;
  }
}
