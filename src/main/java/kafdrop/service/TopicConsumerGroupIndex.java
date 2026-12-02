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

package kafdrop.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Maintains a lightweight in-memory {@code topic -> consumerGroupIds} inverted index with
 * background warm-up and stale-while-revalidate refresh so viewing {@code /topic/{name}} only
 * fetches live committed offsets for the few consumer groups that actually consume that topic
 * (instead of scanning every consumer group in the cluster on every page load).
 */
@Component
public final class TopicConsumerGroupIndex {
  private static final Logger LOG = LoggerFactory.getLogger(TopicConsumerGroupIndex.class);
  private static final long INITIAL_WARMUP_DELAY_SECONDS = 3L;
  private static final long FAILURE_RETRY_BACKOFF_MS = 15_000L;

  private final Supplier<Map<String, Map<TopicPartition, OffsetAndMetadata>>> fullScanSupplier;
  private final long ttlMs;
  private final Clock clock;
  private final boolean enableBackgroundRefresh;

  private final AtomicReference<IndexSnapshot> snapshotRef = new AtomicReference<>();
  private final AtomicBoolean refreshInFlight = new AtomicBoolean(false);
  private volatile Instant nextRetryAllowedAt = Instant.EPOCH;
  private ScheduledExecutorService refreshExecutor;

  @Autowired
  public TopicConsumerGroupIndex(KafkaHighLevelAdminClient adminClient,
                                 @Value("${consumers.topic-index-ttl-ms:60000}") long ttlMs) {
    this(() -> {
      final Set<String> groups = adminClient.listConsumerGroups();
      return adminClient.listConsumerGroupOffsetsBatch(groups);
    }, ttlMs, Clock.systemDefaultZone(), true);
  }

  TopicConsumerGroupIndex(Supplier<Map<String, Map<TopicPartition, OffsetAndMetadata>>> fullScanSupplier,
                          long ttlMs,
                          Clock clock,
                          boolean enableBackgroundRefresh) {
    this.fullScanSupplier = fullScanSupplier;
    this.ttlMs = Math.max(0L, ttlMs);
    this.clock = clock;
    this.enableBackgroundRefresh = enableBackgroundRefresh;
  }

  @PostConstruct
  public void start() {
    if (ttlMs <= 0L || !enableBackgroundRefresh) {
      return;
    }
    this.refreshExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
      final var thread = new Thread(r, "kafdrop-topic-consumer-index");
      thread.setDaemon(true);
      return thread;
    });
    refreshExecutor.schedule(this::runAsyncRefresh, INITIAL_WARMUP_DELAY_SECONDS, TimeUnit.SECONDS);
  }

  /**
   * Returns cached candidate consumer group IDs for the given topics if the index is ready,
   * triggering a non-blocking background refresh when the cached index has aged past {@link #ttlMs}.
   * Returns {@link Optional#empty()} when indexing is disabled or the initial index has not completed yet.
   */
  public Optional<Set<String>> findCandidateGroups(Set<String> topics) {
    if (topics == null || topics.isEmpty()) {
      return Optional.of(Set.of());
    }
    if (ttlMs <= 0L) {
      return Optional.empty();
    }

    final IndexSnapshot snapshot = snapshotRef.get();
    if (snapshot == null) {
      triggerAsyncRefresh();
      return Optional.empty();
    }

    final Instant now = Instant.now(clock);
    if (now.toEpochMilli() - snapshot.builtAt.toEpochMilli() >= ttlMs) {
      triggerAsyncRefresh();
    }

    final var candidates = new HashSet<String>();
    for (String topic : topics) {
      final Set<String> groups = snapshot.topicToGroups.get(topic);
      if (groups != null) {
        candidates.addAll(groups);
      }
    }
    return Optional.of(candidates);
  }

  /**
   * Updates the inverted index from a completed full-cluster consumer-group offset scan.
   */
  public void recordFullScan(Map<String, Map<TopicPartition, OffsetAndMetadata>> offsetsByGroup) {
    if (ttlMs <= 0L || offsetsByGroup == null) {
      return;
    }
    final var mutableIndex = new HashMap<String, Set<String>>();
    for (var groupEntry : offsetsByGroup.entrySet()) {
      final String groupId = groupEntry.getKey();
      final Map<TopicPartition, OffsetAndMetadata> offsets = groupEntry.getValue();
      if (groupId == null || offsets == null || offsets.isEmpty()) {
        continue;
      }
      for (var tpEntry : offsets.entrySet()) {
        if (tpEntry.getKey() != null && tpEntry.getValue() != null && tpEntry.getKey().topic() != null) {
          mutableIndex.computeIfAbsent(tpEntry.getKey().topic(), ignored -> new HashSet<>()).add(groupId);
        }
      }
    }

    final var immutableIndex = new HashMap<String, Set<String>>(mutableIndex.size());
    for (var entry : mutableIndex.entrySet()) {
      immutableIndex.put(entry.getKey(), Set.copyOf(entry.getValue()));
    }
    snapshotRef.set(new IndexSnapshot(Collections.unmodifiableMap(immutableIndex), Instant.now(clock)));
  }

  void triggerAsyncRefresh() {
    final ScheduledExecutorService executor = this.refreshExecutor;
    if (executor == null || executor.isShutdown()) {
      return;
    }
    if (Instant.now(clock).isBefore(nextRetryAllowedAt)) {
      return;
    }
    if (!refreshInFlight.compareAndSet(false, true)) {
      return;
    }
    try {
      executor.execute(this::executeRefreshHoldingFlag);
    } catch (RuntimeException ex) {
      refreshInFlight.set(false);
    }
  }

  private void runAsyncRefresh() {
    if (!refreshInFlight.compareAndSet(false, true)) {
      return;
    }
    executeRefreshHoldingFlag();
  }

  private void executeRefreshHoldingFlag() {
    try {
      final long startMs = System.currentTimeMillis();
      final var offsetsByGroup = fullScanSupplier.get();
      recordFullScan(offsetsByGroup);
      nextRetryAllowedAt = Instant.EPOCH;
      final long elapsedMs = System.currentTimeMillis() - startMs;
      if (elapsedMs >= 2_000L) {
        LOG.info("Refreshed topic-to-consumer-group index ({} groups) in {}ms",
          offsetsByGroup != null ? offsetsByGroup.size() : 0, elapsedMs);
      } else {
        LOG.debug("Refreshed topic-to-consumer-group index ({} groups) in {}ms",
          offsetsByGroup != null ? offsetsByGroup.size() : 0, elapsedMs);
      }
    } catch (Throwable t) {
      nextRetryAllowedAt = Instant.now(clock).plusMillis(FAILURE_RETRY_BACKOFF_MS);
      LOG.warn("Background refresh of topic-to-consumer-group index failed: {}", t.getMessage());
    } finally {
      refreshInFlight.set(false);
    }
  }

  @PreDestroy
  public void shutdown() {
    if (refreshExecutor != null) {
      refreshExecutor.shutdownNow();
    }
  }

  private record IndexSnapshot(Map<String, Set<String>> topicToGroups, Instant builtAt) {
  }
}
