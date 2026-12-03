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

import java.util.Locale;

/**
 * Per-topic coverage and lag summary for a consumer group on the cluster Consumers overview page.
 */
public final class ConsumerOverviewTopicVO {
  private final String topic;
  private final int coveredPartitions;
  private final int totalPartitions;
  private final int coveragePercent;
  private final long lag;
  private final boolean lagAvailable;
  private final int expiredOffsetPartitionCount;

  public ConsumerOverviewTopicVO(String topic,
                                 int coveredPartitions,
                                 int totalPartitions,
                                 long lag,
                                 boolean lagAvailable) {
    this(topic, coveredPartitions, totalPartitions, lag, lagAvailable, 0);
  }

  public ConsumerOverviewTopicVO(String topic,
                                 int coveredPartitions,
                                 int totalPartitions,
                                 long lag,
                                 boolean lagAvailable,
                                 int expiredOffsetPartitionCount) {
    this.topic = topic;
    this.coveredPartitions = Math.max(0, coveredPartitions);
    this.totalPartitions = Math.max(0, totalPartitions);
    this.coveragePercent = totalPartitions > 0
      ? Math.min(100, (int) Math.round((this.coveredPartitions * 100.0) / totalPartitions))
      : -1;
    this.lagAvailable = lagAvailable;
    this.lag = lagAvailable ? Math.max(0L, lag) : -1L;
    this.expiredOffsetPartitionCount = Math.max(0, expiredOffsetPartitionCount);
  }

  public String getTopic() {
    return topic;
  }

  public int getCoveredPartitions() {
    return coveredPartitions;
  }

  public int getTotalPartitions() {
    return totalPartitions;
  }

  public int getCoveragePercent() {
    return coveragePercent;
  }

  public long getLag() {
    return lag;
  }

  public boolean isLagAvailable() {
    return lagAvailable;
  }

  public boolean isHasLag() {
    return lagAvailable && lag > 0L;
  }

  public int getExpiredOffsetPartitionCount() {
    return expiredOffsetPartitionCount;
  }

  public boolean isHasExpiredOffset() {
    return expiredOffsetPartitionCount > 0;
  }

  public String getLagCssClass() {
    if (isHasExpiredOffset()) {
      return "text-danger font-weight-bold";
    }
    if (isHasLag()) {
      return "text-warning font-weight-bold";
    }
    if (!lagAvailable) {
      return "text-muted";
    }
    return "";
  }

  public String getExpiredOffsetTooltip() {
    if (expiredOffsetPartitionCount <= 0) {
      return "";
    }
    return "Committed offset is behind First Offset (log retention) on "
      + expiredOffsetPartitionCount
      + (expiredOffsetPartitionCount == 1 ? " partition" : " partitions");
  }

  public String getCoverageLabel() {
    return coveragePercent >= 0 ? (coveragePercent + "% coverage") : "coverage unavailable";
  }

  public String getLagLabel() {
    return lagAvailable ? (String.format(Locale.US, "%,d", lag) + " lag") : "Lag unavailable";
  }

  public String getSummaryLabel() {
    return "(" + getCoverageLabel() + ", " + getLagLabel() + ")";
  }
}
