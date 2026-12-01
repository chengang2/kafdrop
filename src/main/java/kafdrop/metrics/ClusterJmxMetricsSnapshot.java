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

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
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
  private final List<BrokerJmxStatus> brokerStatuses;
  private final String globalError;

  public ClusterJmxMetricsSnapshot(boolean enabled,
                                   Instant lastUpdated,
                                   TopicJmxMetrics clusterMetrics,
                                   Map<String, TopicJmxMetrics> topicMetrics,
                                   List<BrokerJmxStatus> brokerStatuses,
                                   String globalError) {
    this.enabled = enabled;
    this.lastUpdated = lastUpdated;
    this.clusterMetrics = clusterMetrics != null ? clusterMetrics : TopicJmxMetrics.ZERO;
    this.topicMetrics = topicMetrics != null ? Collections.unmodifiableMap(topicMetrics) : Collections.emptyMap();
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
