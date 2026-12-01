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

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * JSON endpoints exposing cached Kafka BrokerTopicMetrics snapshots for troubleshooting and automation.
 */
@Tag(name = "jmx-metrics-controller", description = "Topic JMX Metrics Controller")
@RestController
@RequestMapping(path = "/metrics", produces = MediaType.APPLICATION_JSON_VALUE)
public final class TopicJmxMetricsController {
  private final TopicJmxMetricsService metricsService;

  public TopicJmxMetricsController(TopicJmxMetricsService metricsService) {
    this.metricsService = metricsService;
  }

  @Operation(summary = "getAllTopicMetrics", description = "Get cached JMX metrics snapshot for the cluster and all topics")
  @GetMapping("/topics")
  public ClusterJmxMetricsSnapshot getAllTopicMetrics() {
    return metricsService.getSnapshot();
  }

  @Operation(summary = "getTopicMetrics", description = "Get cached JMX metrics for a specific topic")
  @GetMapping("/topics/{name:.+}")
  public ResponseEntity<TopicJmxMetrics> getTopicMetrics(@PathVariable("name") String topicName) {
    final var snapshot = metricsService.getSnapshot();
    final var metrics = snapshot.getMetricsForTopic(topicName);
    if (metrics == null) {
      return ResponseEntity.noContent().build();
    }
    return ResponseEntity.ok(metrics);
  }

  @Operation(summary = "getBrokerMetrics", description = "Get cached JMX metrics for a specific broker")
  @GetMapping("/brokers/{id}")
  public ResponseEntity<TopicJmxMetrics> getBrokerMetrics(@PathVariable("id") int brokerId) {
    final var snapshot = metricsService.getSnapshot();
    final var metrics = snapshot.getMetricsForBroker(brokerId);
    if (metrics == null) {
      return ResponseEntity.noContent().build();
    }
    return ResponseEntity.ok(metrics);
  }
}
