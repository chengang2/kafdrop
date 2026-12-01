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

import kafdrop.model.TopicPartitionVO;
import kafdrop.model.TopicVO;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Computes a CMAK-style {@code Partitions by Broker} summary directly from {@link TopicVO}
 * metadata already loaded on {@code /topic/{name}} (zero additional RPCs).
 */
public final class TopicBrokerDistributionHelper {
  public static final TopicBrokerDistributionHelper INSTANCE = new TopicBrokerDistributionHelper();

  public List<BrokerPartitionDistribution> summarize(TopicVO topic) {
    if (topic == null || topic.getPartitions().isEmpty()) {
      return List.of();
    }

    final var byBroker = new TreeMap<Integer, MutableBrokerStats>();
    int totalPartitions = topic.getPartitions().size();
    int totalReplicas = 0;

    for (TopicPartitionVO partition : topic.getPartitions()) {
      final var leader = partition.getLeader();
      if (leader != null) {
        byBroker.computeIfAbsent(leader.getId(), MutableBrokerStats::new)
          .leaderPartitionIds.add(partition.getId());
      }
      for (var replica : partition.getReplicas()) {
        byBroker.computeIfAbsent(replica.getId(), MutableBrokerStats::new)
          .replicaPartitionIds.add(partition.getId());
        totalReplicas++;
      }
    }

    if (byBroker.isEmpty()) {
      return List.of();
    }

    final int brokerCount = byBroker.size();
    final int expectedMaxLeaders = (int) Math.ceil((double) totalPartitions / brokerCount);
    final int expectedMaxReplicas = (int) Math.ceil((double) totalReplicas / brokerCount);

    final var result = new ArrayList<BrokerPartitionDistribution>(brokerCount);
    for (var stats : byBroker.values()) {
      final int leaderCount = stats.leaderPartitionIds.size();
      final int replicaCount = stats.replicaPartitionIds.size();
      result.add(new BrokerPartitionDistribution(
        stats.brokerId,
        leaderCount,
        formatPercent(leaderCount, totalPartitions),
        leaderCount > expectedMaxLeaders,
        replicaCount,
        formatPercent(replicaCount, totalPartitions),
        replicaCount > expectedMaxReplicas,
        joinIds(stats.leaderPartitionIds),
        joinIds(stats.replicaPartitionIds)
      ));
    }
    return List.copyOf(result);
  }

  private static String formatPercent(int count, int totalPartitions) {
    if (totalPartitions <= 0) {
      return "0%";
    }
    return Math.round((count * 100.0) / totalPartitions) + "%";
  }

  private static String joinIds(TreeSet<Integer> ids) {
    if (ids.isEmpty()) {
      return "-";
    }
    return ids.stream().map(String::valueOf).collect(Collectors.joining(", "));
  }

  private static final class MutableBrokerStats {
    final int brokerId;
    final TreeSet<Integer> leaderPartitionIds = new TreeSet<>();
    final TreeSet<Integer> replicaPartitionIds = new TreeSet<>();

    MutableBrokerStats(int brokerId) {
      this.brokerId = brokerId;
    }
  }

  public static final class BrokerPartitionDistribution {
    private final int brokerId;
    private final int leaderCount;
    private final String leaderSharePercent;
    private final boolean leaderSkewed;
    private final int replicaCount;
    private final String replicaSharePercent;
    private final boolean replicaSkewed;
    private final String leaderPartitionIds;
    private final String replicaPartitionIds;

    public BrokerPartitionDistribution(int brokerId,
                                       int leaderCount,
                                       String leaderSharePercent,
                                       boolean leaderSkewed,
                                       int replicaCount,
                                       String replicaSharePercent,
                                       boolean replicaSkewed,
                                       String leaderPartitionIds,
                                       String replicaPartitionIds) {
      this.brokerId = brokerId;
      this.leaderCount = leaderCount;
      this.leaderSharePercent = leaderSharePercent;
      this.leaderSkewed = leaderSkewed;
      this.replicaCount = replicaCount;
      this.replicaSharePercent = replicaSharePercent;
      this.replicaSkewed = replicaSkewed;
      this.leaderPartitionIds = leaderPartitionIds;
      this.replicaPartitionIds = replicaPartitionIds;
    }

    public int getBrokerId() {
      return brokerId;
    }

    public int getLeaderCount() {
      return leaderCount;
    }

    public String getLeaderSharePercent() {
      return leaderSharePercent;
    }

    public boolean isLeaderSkewed() {
      return leaderSkewed;
    }

    public int getReplicaCount() {
      return replicaCount;
    }

    public String getReplicaSharePercent() {
      return replicaSharePercent;
    }

    public boolean isReplicaSkewed() {
      return replicaSkewed;
    }

    public String getLeaderPartitionIds() {
      return leaderPartitionIds;
    }

    public String getReplicaPartitionIds() {
      return replicaPartitionIds;
    }
  }
}
