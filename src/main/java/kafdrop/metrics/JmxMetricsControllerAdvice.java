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

import kafdrop.controller.BrokerController;
import kafdrop.controller.ClusterController;
import kafdrop.controller.TopicController;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;

/**
 * Injects cached JMX topic and broker metrics into Kafdrop's cluster overview, topic detail,
 * and broker detail views without requiring intrusive modifications to upstream controller classes.
 */
@ControllerAdvice(assignableTypes = {ClusterController.class, TopicController.class, BrokerController.class})
public final class JmxMetricsControllerAdvice {
  private final TopicJmxMetricsService metricsService;
  private final JmxMetricsProperties properties;

  public JmxMetricsControllerAdvice(TopicJmxMetricsService metricsService, JmxMetricsProperties properties) {
    this.metricsService = metricsService;
    this.properties = properties;
  }

  @ModelAttribute
  public void populateJmxMetrics(@PathVariable(value = "name", required = false) String topicName,
                                 @PathVariable(value = "id", required = false) Integer brokerId,
                                 Model model) {
    final var snapshot = metricsService.getSnapshot();
    model.addAttribute("jmxMetricsEnabled", snapshot.isEnabled());
    model.addAttribute("jmxMetricsSnapshot", snapshot);
    model.addAttribute("jmxDefaultSortByMessageRate", properties.isDefaultSortByMessageRate());
    model.addAttribute("topicDistributionHelper", TopicBrokerDistributionHelper.INSTANCE);
    if (topicName != null) {
      model.addAttribute("topicMetrics", snapshot.getMetricsForTopic(topicName));
      model.addAttribute("topicLogSize", snapshot.getFormattedTopicLogSize(topicName));
      model.addAttribute("topicLogSizeExact", snapshot.getExactTopicLogSize(topicName));
    }
    if (brokerId != null) {
      model.addAttribute("brokerMetrics", snapshot.getMetricsForBroker(brokerId));
      model.addAttribute("brokerHealth", snapshot.getHealthForBroker(brokerId));
      model.addAttribute("brokerJmxStatus", snapshot.getStatusForBroker(brokerId));
      model.addAttribute("brokerLogSize", snapshot.getFormattedBrokerLogSize(brokerId));
      model.addAttribute("brokerLogSizeExact", snapshot.getExactBrokerLogSize(brokerId));
    }
  }
}
