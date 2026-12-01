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

import java.util.Locale;

/**
 * Broker-level JMX thread-pool saturation and partition health snapshot collected alongside
 * {@code BrokerTopicMetrics} using the same JMX connection.
 */
public final class BrokerHealthMetrics {
  public static final BrokerHealthMetrics EMPTY = new BrokerHealthMetrics(null, null, null, null, null);
  private static final double IDLE_WARNING_THRESHOLD = 0.30;

  private final Double requestHandlerIdlePercent;
  private final Double networkProcessorIdlePercent;
  private final Long underReplicatedPartitions;
  private final Long underMinIsrPartitions;
  private final Long offlinePartitionsCount;

  public BrokerHealthMetrics(Double requestHandlerIdlePercent,
                             Double networkProcessorIdlePercent,
                             Long underReplicatedPartitions,
                             Long underMinIsrPartitions,
                             Long offlinePartitionsCount) {
    this.requestHandlerIdlePercent = clampRatio(requestHandlerIdlePercent);
    this.networkProcessorIdlePercent = clampRatio(networkProcessorIdlePercent);
    this.underReplicatedPartitions = sanitizeCount(underReplicatedPartitions);
    this.underMinIsrPartitions = sanitizeCount(underMinIsrPartitions);
    this.offlinePartitionsCount = sanitizeCount(offlinePartitionsCount);
  }

  private static Double clampRatio(Double value) {
    if (value == null || !Double.isFinite(value)) {
      return null;
    }
    if (value < 0.0) {
      return 0.0;
    }
    if (value > 1.0) {
      return 1.0;
    }
    return value;
  }

  private static Long sanitizeCount(Long value) {
    if (value == null || value < 0L) {
      return null;
    }
    return value;
  }

  public boolean isAvailable() {
    return requestHandlerIdlePercent != null
      || networkProcessorIdlePercent != null
      || underReplicatedPartitions != null
      || underMinIsrPartitions != null
      || offlinePartitionsCount != null;
  }

  public Double getRequestHandlerIdlePercent() {
    return requestHandlerIdlePercent;
  }

  public Double getNetworkProcessorIdlePercent() {
    return networkProcessorIdlePercent;
  }

  public Long getUnderReplicatedPartitions() {
    return underReplicatedPartitions;
  }

  public Long getUnderMinIsrPartitions() {
    return underMinIsrPartitions;
  }

  public Long getOfflinePartitionsCount() {
    return offlinePartitionsCount;
  }

  public String getFormattedRequestHandlerIdle() {
    return formatPercent(requestHandlerIdlePercent);
  }

  public boolean isRequestHandlerIdleLow() {
    return requestHandlerIdlePercent != null && requestHandlerIdlePercent < IDLE_WARNING_THRESHOLD;
  }

  public String getFormattedNetworkProcessorIdle() {
    return formatPercent(networkProcessorIdlePercent);
  }

  public boolean isNetworkProcessorIdleLow() {
    return networkProcessorIdlePercent != null && networkProcessorIdlePercent < IDLE_WARNING_THRESHOLD;
  }

  public String getFormattedUnderReplicatedPartitions() {
    return underReplicatedPartitions != null ? String.valueOf(underReplicatedPartitions) : "-";
  }

  public boolean hasUnderReplicatedPartitions() {
    return underReplicatedPartitions != null && underReplicatedPartitions > 0L;
  }

  public String getFormattedUnderMinIsrPartitions() {
    return underMinIsrPartitions != null ? String.valueOf(underMinIsrPartitions) : "-";
  }

  public boolean hasUnderMinIsrPartitions() {
    return underMinIsrPartitions != null && underMinIsrPartitions > 0L;
  }

  public String getFormattedOfflinePartitionsCount() {
    return offlinePartitionsCount != null ? String.valueOf(offlinePartitionsCount) : "-";
  }

  public boolean hasOfflinePartitions() {
    return offlinePartitionsCount != null && offlinePartitionsCount > 0L;
  }

  private static String formatPercent(Double ratio) {
    if (ratio == null) {
      return "-";
    }
    return String.format(Locale.US, "%.1f%%", ratio * 100.0);
  }
}
