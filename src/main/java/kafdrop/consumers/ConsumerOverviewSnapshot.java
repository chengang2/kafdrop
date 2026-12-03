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

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;

/**
 * Immutable point-in-time snapshot of all consumer groups in the Kafka cluster.
 */
public final class ConsumerOverviewSnapshot {
  private static final DateTimeFormatter TIME_FORMATTER =
    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault());

  private final Instant lastUpdated;
  private final List<ConsumerOverviewVO> consumers;
  private final int activeConsumerCount;
  private final int laggingConsumerCount;
  private final int expiredOffsetConsumerCount;
  private final long clusterTotalLag;

  public ConsumerOverviewSnapshot(Instant lastUpdated, List<ConsumerOverviewVO> consumers) {
    this.lastUpdated = lastUpdated;
    this.consumers = consumers != null ? List.copyOf(consumers) : List.of();
    this.activeConsumerCount = (int) this.consumers.stream().filter(ConsumerOverviewVO::isActive).count();
    this.laggingConsumerCount = (int) this.consumers.stream().filter(ConsumerOverviewVO::isHasLag).count();
    this.expiredOffsetConsumerCount = (int) this.consumers.stream().filter(ConsumerOverviewVO::isHasExpiredOffset).count();
    this.clusterTotalLag = this.consumers.stream()
      .filter(ConsumerOverviewVO::isLagAvailable)
      .mapToLong(ConsumerOverviewVO::getTotalLag)
      .sum();
  }

  public Instant getLastUpdated() {
    return lastUpdated;
  }

  public String getFormattedLastUpdated() {
    return lastUpdated != null ? TIME_FORMATTER.format(lastUpdated) : "-";
  }

  public List<ConsumerOverviewVO> getConsumers() {
    return consumers;
  }

  public int getTotalConsumerCount() {
    return consumers.size();
  }

  public int getActiveConsumerCount() {
    return activeConsumerCount;
  }

  public int getLaggingConsumerCount() {
    return laggingConsumerCount;
  }

  public int getExpiredOffsetConsumerCount() {
    return expiredOffsetConsumerCount;
  }

  public long getClusterTotalLag() {
    return clusterTotalLag;
  }

  public String getFormattedClusterTotalLag() {
    return String.format(Locale.US, "%,d", clusterTotalLag);
  }
}
