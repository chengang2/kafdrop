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

import java.util.Collection;
import java.util.Collections;
import java.util.Map;

/**
 * Abstraction for collecting real log directory disk sizes (bytes) per broker and per topic.
 */
@FunctionalInterface
public interface BrokerDiskSizeSource {
  Map<Integer, Long> collectBrokerLogSizes(Collection<Integer> brokerIds);

  default LogDirSizes collectLogSizes(Collection<Integer> brokerIds) {
    return new LogDirSizes(collectBrokerLogSizes(brokerIds), Map.of());
  }

  final class LogDirSizes {
    public static final LogDirSizes EMPTY = new LogDirSizes(Map.of(), Map.of(), Map.of());

    private final Map<Integer, Long> brokerLogSizes;
    private final Map<String, Long> topicLogSizes;
    private final Map<String, Map<Integer, Long>> topicPartitionLogSizes;

    public LogDirSizes(Map<Integer, Long> brokerLogSizes, Map<String, Long> topicLogSizes) {
      this(brokerLogSizes, topicLogSizes, Map.of());
    }

    public LogDirSizes(Map<Integer, Long> brokerLogSizes,
                       Map<String, Long> topicLogSizes,
                       Map<String, Map<Integer, Long>> topicPartitionLogSizes) {
      this.brokerLogSizes = brokerLogSizes != null ? Collections.unmodifiableMap(brokerLogSizes) : Map.of();
      this.topicLogSizes = topicLogSizes != null ? Collections.unmodifiableMap(topicLogSizes) : Map.of();
      if (topicPartitionLogSizes == null || topicPartitionLogSizes.isEmpty()) {
        this.topicPartitionLogSizes = Map.of();
      } else {
        final var copied = new java.util.HashMap<String, Map<Integer, Long>>(topicPartitionLogSizes.size());
        for (var entry : topicPartitionLogSizes.entrySet()) {
          if (entry.getKey() != null && entry.getValue() != null) {
            copied.put(entry.getKey(), Collections.unmodifiableMap(new java.util.HashMap<>(entry.getValue())));
          }
        }
        this.topicPartitionLogSizes = Collections.unmodifiableMap(copied);
      }
    }

    public Map<Integer, Long> getBrokerLogSizes() {
      return brokerLogSizes;
    }

    public Map<String, Long> getTopicLogSizes() {
      return topicLogSizes;
    }

    public Map<String, Map<Integer, Long>> getTopicPartitionLogSizes() {
      return topicPartitionLogSizes;
    }
  }
}
