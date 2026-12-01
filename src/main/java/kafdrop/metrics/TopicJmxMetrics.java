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

/**
 * Aggregated Kafka {@code BrokerTopicMetrics} across all reachable brokers for a single topic
 * (or for the entire cluster when aggregated from broker-wide MBeans).
 */
public final class TopicJmxMetrics {
  public static final TopicJmxMetrics ZERO = new TopicJmxMetrics(
    MeterRates.ZERO,
    MeterRates.ZERO,
    MeterRates.ZERO,
    MeterRates.ZERO,
    MeterRates.ZERO,
    MeterRates.ZERO
  );

  private final MeterRates messagesInPerSec;
  private final MeterRates bytesInPerSec;
  private final MeterRates bytesOutPerSec;
  private final MeterRates bytesRejectedPerSec;
  private final MeterRates failedFetchRequestsPerSec;
  private final MeterRates failedProduceRequestsPerSec;

  public TopicJmxMetrics(MeterRates messagesInPerSec,
                         MeterRates bytesInPerSec,
                         MeterRates bytesOutPerSec,
                         MeterRates bytesRejectedPerSec,
                         MeterRates failedFetchRequestsPerSec,
                         MeterRates failedProduceRequestsPerSec) {
    this.messagesInPerSec = messagesInPerSec != null ? messagesInPerSec : MeterRates.ZERO;
    this.bytesInPerSec = bytesInPerSec != null ? bytesInPerSec : MeterRates.ZERO;
    this.bytesOutPerSec = bytesOutPerSec != null ? bytesOutPerSec : MeterRates.ZERO;
    this.bytesRejectedPerSec = bytesRejectedPerSec != null ? bytesRejectedPerSec : MeterRates.ZERO;
    this.failedFetchRequestsPerSec = failedFetchRequestsPerSec != null ? failedFetchRequestsPerSec : MeterRates.ZERO;
    this.failedProduceRequestsPerSec = failedProduceRequestsPerSec != null ? failedProduceRequestsPerSec : MeterRates.ZERO;
  }

  public MeterRates getMessagesInPerSec() {
    return messagesInPerSec;
  }

  public MeterRates getBytesInPerSec() {
    return bytesInPerSec;
  }

  public MeterRates getBytesOutPerSec() {
    return bytesOutPerSec;
  }

  public MeterRates getBytesRejectedPerSec() {
    return bytesRejectedPerSec;
  }

  public MeterRates getFailedFetchRequestsPerSec() {
    return failedFetchRequestsPerSec;
  }

  public MeterRates getFailedProduceRequestsPerSec() {
    return failedProduceRequestsPerSec;
  }

  public TopicJmxMetrics plus(TopicJmxMetrics other) {
    if (other == null || other == ZERO) {
      return this;
    }
    if (this == ZERO) {
      return other;
    }
    return new TopicJmxMetrics(
      this.messagesInPerSec.plus(other.messagesInPerSec),
      this.bytesInPerSec.plus(other.bytesInPerSec),
      this.bytesOutPerSec.plus(other.bytesOutPerSec),
      this.bytesRejectedPerSec.plus(other.bytesRejectedPerSec),
      this.failedFetchRequestsPerSec.plus(other.failedFetchRequestsPerSec),
      this.failedProduceRequestsPerSec.plus(other.failedProduceRequestsPerSec)
    );
  }

  public static Builder builder() {
    return new Builder();
  }

  public static final class Builder {
    private MeterRates messagesInPerSec = MeterRates.ZERO;
    private MeterRates bytesInPerSec = MeterRates.ZERO;
    private MeterRates bytesOutPerSec = MeterRates.ZERO;
    private MeterRates bytesRejectedPerSec = MeterRates.ZERO;
    private MeterRates failedFetchRequestsPerSec = MeterRates.ZERO;
    private MeterRates failedProduceRequestsPerSec = MeterRates.ZERO;

    public Builder addMetric(String metricName, MeterRates rates) {
      if (metricName == null || rates == null) {
        return this;
      }
      switch (metricName) {
        case "MessagesInPerSec" -> this.messagesInPerSec = this.messagesInPerSec.plus(rates);
        case "BytesInPerSec" -> this.bytesInPerSec = this.bytesInPerSec.plus(rates);
        case "BytesOutPerSec" -> this.bytesOutPerSec = this.bytesOutPerSec.plus(rates);
        case "BytesRejectedPerSec" -> this.bytesRejectedPerSec = this.bytesRejectedPerSec.plus(rates);
        case "FailedFetchRequestsPerSec" -> this.failedFetchRequestsPerSec = this.failedFetchRequestsPerSec.plus(rates);
        case "FailedProduceRequestsPerSec" -> this.failedProduceRequestsPerSec = this.failedProduceRequestsPerSec.plus(rates);
        default -> {
          // ignore untracked BrokerTopicMetrics
        }
      }
      return this;
    }

    public TopicJmxMetrics build() {
      return new TopicJmxMetrics(
        messagesInPerSec,
        bytesInPerSec,
        bytesOutPerSec,
        bytesRejectedPerSec,
        failedFetchRequestsPerSec,
        failedProduceRequestsPerSec
      );
    }
  }
}
