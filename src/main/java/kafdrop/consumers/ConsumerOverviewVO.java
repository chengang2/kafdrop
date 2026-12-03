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

import java.util.List;
import java.util.Locale;

/**
 * Cluster-wide summary row for a single Kafka consumer group.
 */
public final class ConsumerOverviewVO {
  private final String groupId;
  private final String state;
  private final String type;
  private final int memberCount;
  private final long totalLag;
  private final boolean lagAvailable;
  private final boolean hasCommittedOffsets;
  private final List<ConsumerOverviewTopicVO> topics;
  private final int expiredOffsetPartitionCount;

  public ConsumerOverviewVO(String groupId,
                            String state,
                            String type,
                            int memberCount,
                            long totalLag,
                            boolean lagAvailable,
                            boolean hasCommittedOffsets,
                            List<ConsumerOverviewTopicVO> topics) {
    this.groupId = groupId;
    this.state = (state != null && !state.isBlank()) ? state : "Unknown";
    this.type = (type != null && !type.isBlank()) ? type : "Classic";
    this.memberCount = Math.max(0, memberCount);
    this.lagAvailable = lagAvailable;
    this.totalLag = lagAvailable ? Math.max(0L, totalLag) : -1L;
    this.hasCommittedOffsets = hasCommittedOffsets;
    this.topics = topics != null ? List.copyOf(topics) : List.of();
    this.expiredOffsetPartitionCount = this.topics.stream()
      .mapToInt(ConsumerOverviewTopicVO::getExpiredOffsetPartitionCount)
      .sum();
  }

  public String getGroupId() {
    return groupId;
  }

  public String getState() {
    return state;
  }

  public String getType() {
    return type;
  }

  public int getMemberCount() {
    return memberCount;
  }

  public long getTotalLag() {
    return totalLag;
  }

  public boolean isLagAvailable() {
    return lagAvailable;
  }

  public boolean isHasCommittedOffsets() {
    return hasCommittedOffsets;
  }

  public boolean isHasLag() {
    return lagAvailable && totalLag > 0L;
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

  public boolean isActive() {
    return memberCount > 0 || "Stable".equalsIgnoreCase(state);
  }

  public List<ConsumerOverviewTopicVO> getTopics() {
    return topics;
  }

  public int getTopicCount() {
    return topics.size();
  }

  public long getSortLagValue() {
    return lagAvailable ? totalLag : -1L;
  }

  public String getFormattedTotalLag() {
    return lagAvailable ? String.format(Locale.US, "%,d", totalLag) : "-";
  }

  public String getStateBadgeClass() {
    if ("Stable".equalsIgnoreCase(state)) {
      return "badge-info";
    }
    if ("PreparingRebalance".equalsIgnoreCase(state) || "CompletingRebalance".equalsIgnoreCase(state)) {
      return "badge-warning";
    }
    if ("Dead".equalsIgnoreCase(state)) {
      return "badge-danger";
    }
    return "badge-secondary";
  }
}
