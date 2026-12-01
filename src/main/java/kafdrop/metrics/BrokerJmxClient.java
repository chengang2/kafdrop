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

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

/**
 * Abstraction for scraping Kafka {@code BrokerTopicMetrics} from a single broker's JMX endpoint.
 */
public interface BrokerJmxClient {
  BrokerMetricsResult collect(String host, int port) throws IOException;

  default void evictUnusedEndpoints(Set<String> activeEndpoints) {
    // optional lifecycle hook
  }

  default void closeEndpoint(String host, int port) {
    // optional lifecycle hook
  }

  /**
   * Scraped metrics from one Kafka broker: broker-wide totals, per-topic breakdowns,
   * optional exact Kafka broker version from {@code kafka.server:type=app-info,*},
   * and optional broker thread-pool / partition health metrics.
   */
  final class BrokerMetricsResult {
    private final TopicJmxMetrics brokerTotalMetrics;
    private final Map<String, TopicJmxMetrics> perTopicMetrics;
    private final String kafkaVersion;
    private final BrokerHealthMetrics healthMetrics;

    public BrokerMetricsResult(TopicJmxMetrics brokerTotalMetrics, Map<String, TopicJmxMetrics> perTopicMetrics) {
      this(brokerTotalMetrics, perTopicMetrics, null, BrokerHealthMetrics.EMPTY);
    }

    public BrokerMetricsResult(TopicJmxMetrics brokerTotalMetrics,
                               Map<String, TopicJmxMetrics> perTopicMetrics,
                               String kafkaVersion) {
      this(brokerTotalMetrics, perTopicMetrics, kafkaVersion, BrokerHealthMetrics.EMPTY);
    }

    public BrokerMetricsResult(TopicJmxMetrics brokerTotalMetrics,
                               Map<String, TopicJmxMetrics> perTopicMetrics,
                               String kafkaVersion,
                               BrokerHealthMetrics healthMetrics) {
      this.brokerTotalMetrics = brokerTotalMetrics != null ? brokerTotalMetrics : TopicJmxMetrics.ZERO;
      this.perTopicMetrics = perTopicMetrics != null
        ? Collections.unmodifiableMap(perTopicMetrics)
        : Collections.emptyMap();
      this.kafkaVersion = normalizeVersion(kafkaVersion);
      this.healthMetrics = healthMetrics != null ? healthMetrics : BrokerHealthMetrics.EMPTY;
    }

    private static String normalizeVersion(String raw) {
      if (raw == null) {
        return null;
      }
      final String trimmed = raw.trim();
      if (trimmed.isEmpty() || "unknown".equalsIgnoreCase(trimmed)) {
        return null;
      }
      return trimmed;
    }

    public TopicJmxMetrics getBrokerTotalMetrics() {
      return brokerTotalMetrics;
    }

    public Map<String, TopicJmxMetrics> getPerTopicMetrics() {
      return perTopicMetrics;
    }

    public String getKafkaVersion() {
      return kafkaVersion;
    }

    public BrokerHealthMetrics getHealthMetrics() {
      return healthMetrics;
    }
  }
}
