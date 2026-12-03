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

import org.apache.kafka.common.TopicPartition;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Abstraction for loading raw cluster consumer group metadata, committed offsets, and partition end offsets.
 */
public interface ConsumerGroupAdminSource {
  RawConsumerClusterData loadAll();

  default ConsumerGroupDetailVO describeGroup(String groupId) {
    return null;
  }

  record RawGroupInfo(
    String groupId,
    String state,
    String type,
    int memberCount,
    Map<TopicPartition, Long> committedOffsets,
    Set<TopicPartition> assignedPartitions
  ) {
    public RawGroupInfo {
      committedOffsets = committedOffsets != null ? Collections.unmodifiableMap(committedOffsets) : Map.of();
      assignedPartitions = assignedPartitions != null ? Set.copyOf(assignedPartitions) : Set.of();
    }
  }

  record RawConsumerClusterData(
    List<RawGroupInfo> groups,
    Map<String, Integer> topicPartitionCounts,
    Map<TopicPartition, Long> latestOffsets,
    Map<TopicPartition, Long> earliestOffsets
  ) {
    public RawConsumerClusterData(List<RawGroupInfo> groups,
                                  Map<String, Integer> topicPartitionCounts,
                                  Map<TopicPartition, Long> latestOffsets) {
      this(groups, topicPartitionCounts, latestOffsets, Map.of());
    }

    public RawConsumerClusterData {
      groups = groups != null ? List.copyOf(groups) : List.of();
      topicPartitionCounts = topicPartitionCounts != null ? Collections.unmodifiableMap(topicPartitionCounts) : Map.of();
      latestOffsets = latestOffsets != null ? Collections.unmodifiableMap(latestOffsets) : Map.of();
      earliestOffsets = earliestOffsets != null ? Collections.unmodifiableMap(earliestOffsets) : Map.of();
    }
  }
}
