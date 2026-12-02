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

package kafdrop.kraft;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Immutable snapshot of KRaft metadata quorum state (active controller leader, epoch, voters,
 * observers, and optional voter {@code host:port} endpoints).
 * When connected to a legacy ZooKeeper-backed Kafka cluster, {@link #isAvailable()} returns {@code false}
 * so UI views seamlessly fall back to Kafdrop's original controller flag.
 */
public final class KRaftQuorumSnapshot {
  private static final DateTimeFormatter TIME_FORMATTER =
    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneId.systemDefault());

  private static final KRaftQuorumSnapshot UNAVAILABLE =
    new KRaftQuorumSnapshot(false, -1, -1L, -1L, List.of(), List.of(), Map.of(), null);

  private final boolean available;
  private final int leaderId;
  private final long leaderEpoch;
  private final long highWatermark;
  private final List<Integer> voterIds;
  private final List<Integer> observerIds;
  private final Map<Integer, String> voterEndpoints;
  private final Instant lastUpdated;

  public KRaftQuorumSnapshot(boolean available,
                             int leaderId,
                             long leaderEpoch,
                             long highWatermark,
                             List<Integer> voterIds,
                             List<Integer> observerIds,
                             Instant lastUpdated) {
    this(available, leaderId, leaderEpoch, highWatermark, voterIds, observerIds, Map.of(), lastUpdated);
  }

  public KRaftQuorumSnapshot(boolean available,
                             int leaderId,
                             long leaderEpoch,
                             long highWatermark,
                             List<Integer> voterIds,
                             List<Integer> observerIds,
                             Map<Integer, String> voterEndpoints,
                             Instant lastUpdated) {
    this.available = available;
    this.leaderId = leaderId;
    this.leaderEpoch = leaderEpoch;
    this.highWatermark = highWatermark;
    this.voterIds = voterIds != null ? voterIds.stream().distinct().sorted().toList() : List.of();
    this.observerIds = observerIds != null ? observerIds.stream().distinct().sorted().toList() : List.of();
    if (voterEndpoints == null || voterEndpoints.isEmpty()) {
      this.voterEndpoints = Map.of();
    } else {
      final var sorted = new TreeMap<Integer, String>();
      for (var entry : voterEndpoints.entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null && !entry.getValue().isBlank()) {
          sorted.put(entry.getKey(), entry.getValue().trim());
        }
      }
      this.voterEndpoints = Collections.unmodifiableMap(sorted);
    }
    this.lastUpdated = lastUpdated;
  }

  public static KRaftQuorumSnapshot unavailable() {
    return UNAVAILABLE;
  }

  public boolean isAvailable() {
    return available;
  }

  public int getLeaderId() {
    return leaderId;
  }

  public long getLeaderEpoch() {
    return leaderEpoch;
  }

  public long getHighWatermark() {
    return highWatermark;
  }

  public List<Integer> getVoterIds() {
    return voterIds;
  }

  public List<Integer> getObserverIds() {
    return observerIds;
  }

  public Map<Integer, String> getVoterEndpoints() {
    return voterEndpoints;
  }

  public String getEndpointForNode(int nodeId) {
    return voterEndpoints.get(nodeId);
  }

  public String getLeaderEndpoint() {
    return leaderId >= 0 ? voterEndpoints.get(leaderId) : null;
  }

  public Instant getLastUpdated() {
    return lastUpdated;
  }

  public boolean isLeader(int nodeId) {
    return available && leaderId >= 0 && leaderId == nodeId;
  }

  /**
   * Resolves whether the given broker should display as the active controller:
   * uses the real KRaft quorum leader ID when available, and falls back to Kafdrop's
   * original {@code DescribeCluster} flag on ZooKeeper clusters.
   */
  public boolean isBrokerController(int brokerId, boolean fallbackFlag) {
    if (!available) {
      return fallbackFlag;
    }
    return leaderId >= 0 && leaderId == brokerId;
  }

  public String getFormattedLeader() {
    if (leaderId < 0) {
      return "None (electing)";
    }
    final String endpoint = voterEndpoints.get(leaderId);
    return endpoint != null ? ("Node " + leaderId + " (" + endpoint + ")") : ("Node " + leaderId);
  }

  public String getFormattedVoters() {
    if (voterIds.isEmpty()) {
      return "-";
    }
    return voterIds.stream()
      .map(id -> {
        final String endpoint = voterEndpoints.get(id);
        return endpoint != null ? (id + " (" + endpoint + ")") : String.valueOf(id);
      })
      .collect(Collectors.joining(", "));
  }

  public String getFormattedObservers() {
    if (observerIds.isEmpty()) {
      return "-";
    }
    return observerIds.stream().map(String::valueOf).collect(Collectors.joining(", "));
  }

  public String getFormattedLastUpdated() {
    return lastUpdated != null ? TIME_FORMATTER.format(lastUpdated) : "-";
  }
}
