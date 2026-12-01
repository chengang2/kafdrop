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
   * Scraped metrics from one Kafka broker: broker-wide totals and per-topic breakdowns.
   */
  final class BrokerMetricsResult {
    private final TopicJmxMetrics brokerTotalMetrics;
    private final Map<String, TopicJmxMetrics> perTopicMetrics;

    public BrokerMetricsResult(TopicJmxMetrics brokerTotalMetrics, Map<String, TopicJmxMetrics> perTopicMetrics) {
      this.brokerTotalMetrics = brokerTotalMetrics != null ? brokerTotalMetrics : TopicJmxMetrics.ZERO;
      this.perTopicMetrics = perTopicMetrics != null
        ? Collections.unmodifiableMap(perTopicMetrics)
        : Collections.emptyMap();
    }

    public TopicJmxMetrics getBrokerTotalMetrics() {
      return brokerTotalMetrics;
    }

    public Map<String, TopicJmxMetrics> getPerTopicMetrics() {
      return perTopicMetrics;
    }
  }
}
