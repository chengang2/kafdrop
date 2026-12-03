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

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Builds and caches cluster-wide consumer group overview snapshots (coverage and lag per topic),
 * sorted by total lag descending by default.
 *
 * <p>Uses a lightweight background warm-up and stale-while-revalidate refresh so opening
 * {@code /consumers} renders immediately from cache instead of blocking the browser thread,
 * while explicit {@code Refresh} forces a synchronous reload.
 */
@Service
public class ConsumerOverviewService {
  private static final Logger LOG = LoggerFactory.getLogger(ConsumerOverviewService.class);
  private static final long INITIAL_WARMUP_DELAY_SECONDS = 5L;
  private static final long FAILURE_RETRY_BACKOFF_MS = 15_000L;

  private static final Comparator<ConsumerOverviewTopicVO> TOPIC_ORDER = Comparator
    .comparing(ConsumerOverviewTopicVO::isHasExpiredOffset, Comparator.reverseOrder())
    .thenComparing(Comparator.comparingLong((ConsumerOverviewTopicVO t) -> t.isLagAvailable() ? t.getLag() : -1L).reversed())
    .thenComparing(ConsumerOverviewTopicVO::getTopic, String.CASE_INSENSITIVE_ORDER)
    .thenComparing(ConsumerOverviewTopicVO::getTopic);

  private static final Comparator<ConsumerOverviewVO> CONSUMER_ORDER = Comparator
    .comparing(ConsumerOverviewVO::isHasExpiredOffset, Comparator.reverseOrder())
    .thenComparing(Comparator.comparingLong(ConsumerOverviewVO::getSortLagValue).reversed())
    .thenComparing(ConsumerOverviewVO::getGroupId, String.CASE_INSENSITIVE_ORDER)
    .thenComparing(ConsumerOverviewVO::getGroupId);

  private final ConsumerGroupAdminSource adminSource;
  private final long cacheTtlMs;
  private final Clock clock;
  private final boolean enableBackgroundRefresh;

  private volatile ConsumerOverviewSnapshot cachedSnapshot;
  private volatile Instant nextRetryAllowedAt = Instant.EPOCH;
  private final Object refreshLock = new Object();
  private final AtomicBoolean asyncRefreshInFlight = new AtomicBoolean(false);
  private ScheduledExecutorService refreshExecutor;

  @Autowired
  public ConsumerOverviewService(ConsumerGroupAdminSource adminSource,
                                 @Value("${consumers.cache-ttl-ms:30000}") long cacheTtlMs) {
    this(adminSource, cacheTtlMs, Clock.systemDefaultZone(), true);
  }

  ConsumerOverviewService(ConsumerGroupAdminSource adminSource, long cacheTtlMs, Clock clock) {
    this(adminSource, cacheTtlMs, clock, false);
  }

  ConsumerOverviewService(ConsumerGroupAdminSource adminSource,
                          long cacheTtlMs,
                          Clock clock,
                          boolean enableBackgroundRefresh) {
    this.adminSource = adminSource;
    this.cacheTtlMs = Math.max(0L, cacheTtlMs);
    this.clock = clock;
    this.enableBackgroundRefresh = enableBackgroundRefresh;
  }

  @PostConstruct
  public void start() {
    if (!enableBackgroundRefresh || cacheTtlMs <= 0L) {
      return;
    }
    this.refreshExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
      final var thread = new Thread(r, "kafdrop-consumers-refresh");
      thread.setDaemon(true);
      return thread;
    });
    refreshExecutor.schedule(this::runAsyncRefresh, INITIAL_WARMUP_DELAY_SECONDS, TimeUnit.SECONDS);
  }

  public ConsumerOverviewSnapshot getSnapshot(boolean forceRefresh) {
    final Instant now = Instant.now(clock);
    final ConsumerOverviewSnapshot current = cachedSnapshot;
    if (!forceRefresh && current != null) {
      if (isFresh(current, now)) {
        return current;
      }
      if (enableBackgroundRefresh && refreshExecutor != null && !refreshExecutor.isShutdown()) {
        // Stale-while-revalidate: serve immediately without spinning the browser and refresh in background
        triggerAsyncRefresh();
        return current;
      }
    }

    synchronized (refreshLock) {
      final Instant lockedNow = Instant.now(clock);
      final ConsumerOverviewSnapshot again = cachedSnapshot;
      if (!forceRefresh && isFresh(again, lockedNow)) {
        return again;
      }
      final ConsumerOverviewSnapshot fresh = buildSnapshot(adminSource.loadAll(), lockedNow);
      cachedSnapshot = fresh;
      nextRetryAllowedAt = Instant.EPOCH;
      return fresh;
    }
  }

  private void triggerAsyncRefresh() {
    final ScheduledExecutorService executor = this.refreshExecutor;
    if (executor == null || executor.isShutdown()) {
      return;
    }
    if (Instant.now(clock).isBefore(nextRetryAllowedAt)) {
      return;
    }
    if (!asyncRefreshInFlight.compareAndSet(false, true)) {
      return;
    }
    try {
      executor.execute(this::executeAsyncRefreshHoldingFlag);
    } catch (RuntimeException ex) {
      asyncRefreshInFlight.set(false);
    }
  }

  private void runAsyncRefresh() {
    if (!asyncRefreshInFlight.compareAndSet(false, true)) {
      return;
    }
    executeAsyncRefreshHoldingFlag();
  }

  private void executeAsyncRefreshHoldingFlag() {
    try {
      synchronized (refreshLock) {
        final Instant now = Instant.now(clock);
        if (isFresh(cachedSnapshot, now)) {
          return;
        }
        final ConsumerOverviewSnapshot fresh = buildSnapshot(adminSource.loadAll(), now);
        cachedSnapshot = fresh;
        nextRetryAllowedAt = Instant.EPOCH;
      }
    } catch (Throwable t) {
      nextRetryAllowedAt = Instant.now(clock).plusMillis(FAILURE_RETRY_BACKOFF_MS);
      LOG.debug("Background consumer overview refresh failed: {}", t.getMessage());
    } finally {
      asyncRefreshInFlight.set(false);
    }
  }

  @PreDestroy
  public void shutdown() {
    if (refreshExecutor != null) {
      refreshExecutor.shutdownNow();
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
        int expiredOffsetPartitions = 0;
        boolean topicLagAvailable = !topicCommitted.isEmpty() && totalPartitions > 0;
        if (topicLagAvailable) {
          for (var entry : topicCommitted.entrySet()) {
            final var tp = new TopicPartition(topic, entry.getKey());
            final Long latestOffset = raw.latestOffsets().get(tp);
            if (latestOffset == null || latestOffset < 0L) {
              topicLagAvailable = false;
              expiredOffsetPartitions = 0;
              break;
            }
            final long committedOffset = entry.getValue();
            final Long earliestOffset = raw.earliestOffsets().get(tp);
            final long effectiveOffset;
            if (earliestOffset != null && earliestOffset >= 0L && committedOffset < earliestOffset) {
              expiredOffsetPartitions++;
              effectiveOffset = earliestOffset;
            } else {
              effectiveOffset = committedOffset;
            }
            topicLag += Math.max(0L, latestOffset - effectiveOffset);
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
          topicLagAvailable,
          expiredOffsetPartitions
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
