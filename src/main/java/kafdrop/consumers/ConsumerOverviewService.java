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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Builds and caches cluster-wide consumer group overview snapshots (coverage and lag per topic),
 * sorted by total lag descending by default.
 */
@Service
public class ConsumerOverviewService {
  private static final Comparator<ConsumerOverviewTopicVO> TOPIC_ORDER = Comparator
    .comparingLong((ConsumerOverviewTopicVO t) -> t.isLagAvailable() ? t.getLag() : -1L).reversed()
    .thenComparing(ConsumerOverviewTopicVO::getTopic, String.CASE_INSENSITIVE_ORDER)
    .thenComparing(ConsumerOverviewTopicVO::getTopic);

  private static final Comparator<ConsumerOverviewVO> CONSUMER_ORDER = Comparator
    .comparingLong(ConsumerOverviewVO::getSortLagValue).reversed()
    .thenComparing(ConsumerOverviewVO::getGroupId, String.CASE_INSENSITIVE_ORDER)
    .thenComparing(ConsumerOverviewVO::getGroupId);

  private final ConsumerGroupAdminSource adminSource;
  private final long cacheTtlMs;
  private final Clock clock;

  private volatile ConsumerOverviewSnapshot cachedSnapshot;
  private final Object refreshLock = new Object();

  @Autowired
  public ConsumerOverviewService(ConsumerGroupAdminSource adminSource,
                                 @Value("${consumers.cache-ttl-ms:10000}") long cacheTtlMs) {
    this(adminSource, cacheTtlMs, Clock.systemDefaultZone());
  }

  ConsumerOverviewService(ConsumerGroupAdminSource adminSource, long cacheTtlMs, Clock clock) {
    this.adminSource = adminSource;
    this.cacheTtlMs = Math.max(0L, cacheTtlMs);
    this.clock = clock;
  }

  public ConsumerOverviewSnapshot getSnapshot(boolean forceRefresh) {
    final Instant now = Instant.now(clock);
    final ConsumerOverviewSnapshot current = cachedSnapshot;
    if (!forceRefresh && isFresh(current, now)) {
      return current;
    }

    synchronized (refreshLock) {
      final Instant lockedNow = Instant.now(clock);
      final ConsumerOverviewSnapshot again = cachedSnapshot;
      if (!forceRefresh && isFresh(again, lockedNow)) {
        return again;
      }
      final ConsumerOverviewSnapshot fresh = buildSnapshot(adminSource.loadAll(), lockedNow);
      cachedSnapshot = fresh;
      return fresh;
    }
  }

  private boolean isFresh(ConsumerOverviewSnapshot snapshot, Instant now) {
    if (snapshot == null || snapshot.getLastUpdated() == null || cacheTtlMs <= 0L) {
      return false;
    }
    return now.toEpochMilli() - snapshot.getLastUpdated().toEpochMilli() < cacheTtlMs;
  }

  static ConsumerOverviewSnapshot buildSnapshot(ConsumerGroupAdminSource.RawConsumerClusterData raw, Instant timestamp) {
    final var consumers = new ArrayList<ConsumerOverviewVO>(raw.groups().size());

    for (var group : raw.groups()) {
      final var committedByTopic = new HashMap<String, Map<Integer, Long>>();
      for (var entry : group.committedOffsets().entrySet()) {
        final TopicPartition tp = entry.getKey();
        committedByTopic
          .computeIfAbsent(tp.topic(), ignored -> new HashMap<>())
          .put(tp.partition(), entry.getValue());
      }

      final var assignedByTopic = new HashMap<String, Set<Integer>>();
      for (var tp : group.assignedPartitions()) {
        assignedByTopic
          .computeIfAbsent(tp.topic(), ignored -> new HashSet<>())
          .add(tp.partition());
      }

      final var allTopics = new HashSet<String>();
      allTopics.addAll(committedByTopic.keySet());
      allTopics.addAll(assignedByTopic.keySet());

      final var topicVos = new ArrayList<ConsumerOverviewTopicVO>(allTopics.size());
      long totalLag = 0L;
      boolean anyTopicLagAvailable = false;

      for (var topic : allTopics) {
        final Map<Integer, Long> topicCommitted = committedByTopic.getOrDefault(topic, Map.of());
        final Set<Integer> topicAssigned = assignedByTopic.getOrDefault(topic, Set.of());

        final var coveredPartitions = new HashSet<Integer>();
        coveredPartitions.addAll(topicCommitted.keySet());
        coveredPartitions.addAll(topicAssigned);

        final int totalPartitions = raw.topicPartitionCounts().getOrDefault(topic, 0);

        long topicLag = 0L;
        boolean topicLagAvailable = !topicCommitted.isEmpty() && totalPartitions > 0;
        if (topicLagAvailable) {
          for (var entry : topicCommitted.entrySet()) {
            final Long latestOffset = raw.latestOffsets().get(new TopicPartition(topic, entry.getKey()));
            if (latestOffset == null || latestOffset < 0L) {
              topicLagAvailable = false;
              break;
            }
            topicLag += Math.max(0L, latestOffset - entry.getValue());
          }
        }

        if (topicLagAvailable) {
          totalLag += topicLag;
          anyTopicLagAvailable = true;
        }

        topicVos.add(new ConsumerOverviewTopicVO(
          topic,
          coveredPartitions.size(),
          totalPartitions,
          topicLag,
          topicLagAvailable
        ));
      }

      topicVos.sort(TOPIC_ORDER);

      final boolean groupLagAvailable = topicVos.isEmpty() || anyTopicLagAvailable;
      consumers.add(new ConsumerOverviewVO(
        group.groupId(),
        group.state(),
        group.type(),
        group.memberCount(),
        groupLagAvailable ? totalLag : -1L,
        groupLagAvailable,
        !group.committedOffsets().isEmpty(),
        topicVos
      ));
    }

    consumers.sort(CONSUMER_ORDER);
    return new ConsumerOverviewSnapshot(timestamp, consumers);
  }
}
