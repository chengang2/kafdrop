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

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Live runtime metadata for a single consumer group (state, coordinator, active members,
 * and partition-to-member ownership mapping) shown on {@code /consumer/{groupId}}.
 */
public final class ConsumerGroupDetailVO {
  private final String groupId;
  private final String state;
  private final String type;
  private final String partitionAssignor;
  private final Integer coordinatorId;
  private final String coordinatorEndpoint;
  private final List<ConsumerMemberVO> members;
  private final Map<String, ConsumerMemberVO> partitionOwners;

  public ConsumerGroupDetailVO(String groupId,
                               String state,
                               String type,
                               String partitionAssignor,
                               Integer coordinatorId,
                               String coordinatorEndpoint,
                               List<ConsumerMemberVO> members,
                               Map<String, ConsumerMemberVO> partitionOwners) {
    this.groupId = groupId;
    this.state = state != null ? state : "Unknown";
    this.type = type != null ? type : "Classic";
    this.partitionAssignor = (partitionAssignor != null && !partitionAssignor.isBlank()) ? partitionAssignor.trim() : null;
    this.coordinatorId = coordinatorId;
    this.coordinatorEndpoint = coordinatorEndpoint;
    this.members = members != null ? List.copyOf(members) : List.of();
    this.partitionOwners = partitionOwners != null ? Collections.unmodifiableMap(partitionOwners) : Map.of();
  }

  public static String ownerKey(String topic, int partitionId) {
    return topic + ":" + partitionId;
  }

  public String getGroupId() {
    return groupId;
  }

  public String getState() {
    return state;
  }

  public String getStateBadgeClass() {
    return switch (state.toLowerCase()) {
      case "stable" -> "badge-success";
      case "preparingrebalance", "completingrebalance", "assigning", "reconciling" -> "badge-warning";
      case "dead" -> "badge-danger";
      default -> "badge-secondary";
    };
  }

  public String getType() {
    return type;
  }

  public String getPartitionAssignor() {
    return partitionAssignor;
  }

  public Integer getCoordinatorId() {
    return coordinatorId;
  }

  public String getCoordinatorEndpoint() {
    return coordinatorEndpoint;
  }

  public List<ConsumerMemberVO> getMembers() {
    return members;
  }

  public int getMemberCount() {
    return members.size();
  }

  public ConsumerMemberVO getOwner(String topic, int partitionId) {
    if (topic == null) {
      return null;
    }
    return partitionOwners.get(ownerKey(topic, partitionId));
  }

  public static final class ConsumerMemberVO {
    private final String memberId;
    private final String clientId;
    private final String host;
    private final String groupInstanceId;
    private final int assignedPartitionCount;
    private final String assignedPartitionsSummary;

    public ConsumerMemberVO(String memberId,
                            String clientId,
                            String host,
                            String groupInstanceId,
                            int assignedPartitionCount,
                            String assignedPartitionsSummary) {
      this.memberId = memberId != null ? memberId : "";
      this.clientId = clientId != null ? clientId : "";
      this.host = cleanHost(host);
      this.groupInstanceId = (groupInstanceId != null && !groupInstanceId.isBlank()) ? groupInstanceId.trim() : null;
      this.assignedPartitionCount = Math.max(0, assignedPartitionCount);
      this.assignedPartitionsSummary = assignedPartitionsSummary != null ? assignedPartitionsSummary : "-";
    }

    static String cleanHost(String rawHost) {
      if (rawHost == null) {
        return "";
      }
      final String trimmed = rawHost.trim();
      return trimmed.startsWith("/") ? trimmed.substring(1) : trimmed;
    }

    public String getMemberId() {
      return memberId;
    }

    public String getClientId() {
      return clientId;
    }

    public String getHost() {
      return host;
    }

    public String getGroupInstanceId() {
      return groupInstanceId;
    }

    public int getAssignedPartitionCount() {
      return assignedPartitionCount;
    }

    public String getAssignedPartitionsSummary() {
      return assignedPartitionsSummary;
    }

    public String getDisplayOwner() {
      if (!clientId.isEmpty() && !host.isEmpty()) {
        return clientId + " (" + host + ")";
      }
      if (!clientId.isEmpty()) {
        return clientId;
      }
      if (!host.isEmpty()) {
        return host;
      }
      return !memberId.isEmpty() ? memberId : "-";
    }

    public String getTooltip() {
      final var sb = new StringBuilder();
      sb.append("Member ID: ").append(memberId);
      if (groupInstanceId != null) {
        sb.append(" | Instance ID: ").append(groupInstanceId);
      }
      if (!host.isEmpty()) {
        sb.append(" | Host: ").append(host);
      }
      return sb.toString();
    }
  }
}
