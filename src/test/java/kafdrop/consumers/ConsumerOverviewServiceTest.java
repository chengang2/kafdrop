package kafdrop.consumers;

import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class ConsumerOverviewServiceTest {
  @Test
  void aggregatesCoverageAndLagAndSortsByTotalLagDescending() {
    final var rawData = new ConsumerGroupAdminSource.RawConsumerClusterData(
      List.of(
        // Group with zero lag (committed offset slightly ahead of latest due to race -> clamped to 0)
        new ConsumerGroupAdminSource.RawGroupInfo(
          "alpha-zero-lag",
          "Stable",
          "Classic",
          2,
          Map.of(
            new TopicPartition("orders-topic", 0), 105L,
            new TopicPartition("orders-topic", 1), 200L
          ),
          Set.of(
            new TopicPartition("orders-topic", 0),
            new TopicPartition("orders-topic", 1)
          )
        ),
        // Group with highest lag across two topics + one deleted topic
        new ConsumerGroupAdminSource.RawGroupInfo(
          "zeta-lagging-group",
          "Stable",
          "Consumer",
          4,
          Map.of(
            new TopicPartition("orders-topic", 0), 50L,
            new TopicPartition("payments-topic", 0), 100L,
            new TopicPartition("payments-topic", 1), 150L,
            new TopicPartition("deleted-topic", 0), 10L
          ),
          Set.of(
            new TopicPartition("orders-topic", 0),
            new TopicPartition("payments-topic", 0),
            new TopicPartition("payments-topic", 1)
          )
        ),
        // Brand-new group with assigned partitions but no committed offsets yet
        new ConsumerGroupAdminSource.RawGroupInfo(
          "new-assigned-group",
          "Stable",
          "Classic",
          1,
          Map.of(),
          Set.of(
            new TopicPartition("orders-topic", 0),
            new TopicPartition("orders-topic", 1)
          )
        ),
        // Empty group with no committed offsets or assignments
        new ConsumerGroupAdminSource.RawGroupInfo(
          "idle-empty-group",
          "Empty",
          "Classic",
          0,
          Map.of(),
          Set.of()
        )
      ),
      Map.of(
        "orders-topic", 2,
        "payments-topic", 2
      ),
      Map.of(
        new TopicPartition("orders-topic", 0), 100L,
        new TopicPartition("orders-topic", 1), 200L,
        new TopicPartition("payments-topic", 0), 600L,
        new TopicPartition("payments-topic", 1), 900L
      )
    );

    final var now = Instant.parse("2026-12-01T06:00:00Z");
    final var snapshot = ConsumerOverviewService.buildSnapshot(rawData, now);

    assertEquals(4, snapshot.getTotalConsumerCount());
    assertEquals(3, snapshot.getActiveConsumerCount());
    assertEquals(1, snapshot.getLaggingConsumerCount());
    assertEquals(1300L, snapshot.getClusterTotalLag());

    // Default sort order: Total Lag desc, then groupId asc (lagAvailable >= 0 before unavailable -1)
    assertEquals(
      List.of("zeta-lagging-group", "alpha-zero-lag", "idle-empty-group", "new-assigned-group"),
      snapshot.getConsumers().stream().map(ConsumerOverviewVO::getGroupId).toList()
    );

    final var lagging = snapshot.getConsumers().get(0);
    assertEquals(1300L, lagging.getTotalLag());
    assertTrue(lagging.isHasLag());
    assertTrue(lagging.isHasCommittedOffsets());
    assertEquals(3, lagging.getTopicCount());

    // Topics inside a consumer are sorted by lag desc (payments: 1250, orders: 50, deleted: unavailable)
    assertEquals("payments-topic", lagging.getTopics().get(0).getTopic());
    assertEquals(100, lagging.getTopics().get(0).getCoveragePercent());
    assertEquals(1250L, lagging.getTopics().get(0).getLag());
    assertEquals("(100% coverage, 1,250 lag)", lagging.getTopics().get(0).getSummaryLabel());

    assertEquals("orders-topic", lagging.getTopics().get(1).getTopic());
    assertEquals(50, lagging.getTopics().get(1).getCoveragePercent());
    assertEquals(50L, lagging.getTopics().get(1).getLag());
    assertEquals("(50% coverage, 50 lag)", lagging.getTopics().get(1).getSummaryLabel());

    assertEquals("deleted-topic", lagging.getTopics().get(2).getTopic());
    assertFalse(lagging.getTopics().get(2).isLagAvailable());
    assertEquals("(coverage unavailable, Lag unavailable)", lagging.getTopics().get(2).getSummaryLabel());

    final var zeroLag = snapshot.getConsumers().get(1);
    assertEquals(0L, zeroLag.getTotalLag());
    assertFalse(zeroLag.isHasLag());
    assertEquals("(100% coverage, 0 lag)", zeroLag.getTopics().get(0).getSummaryLabel());

    final var newAssigned = snapshot.getConsumers().get(3);
    assertFalse(newAssigned.isHasCommittedOffsets());
    assertFalse(newAssigned.isLagAvailable());
    assertEquals("-", newAssigned.getFormattedTotalLag());
    assertEquals("(100% coverage, Lag unavailable)", newAssigned.getTopics().get(0).getSummaryLabel());
  }

  @Test
  void clampsExpiredOffsetLagToRetentionWindowAndSortsExpiredFirstThenByLag() {
    final var tpExpiredSmall = new TopicPartition("events-topic", 0);
    final var tpNormal = new TopicPartition("events-topic", 1);
    final var tpExpiredBig = new TopicPartition("big-expired-topic", 0);
    final var tpHugeNormal = new TopicPartition("huge-normal-topic", 0);
    final var tpClean = new TopicPartition("clean-topic", 0);

    final var rawData = new ConsumerGroupAdminSource.RawConsumerClusterData(
      List.of(
        // Normal lag within retention with HUGE lag (5,000) -> yellow, must sort AFTER red expired groups
        new ConsumerGroupAdminSource.RawGroupInfo(
          "huge-normal-lag-group",
          "Stable",
          "Classic",
          1,
          Map.of(tpHugeNormal, 5000L),
          Set.of(tpHugeNormal)
        ),
        // Red expired group with smaller total lag (520 on expired events-topic + 2,000 on normal huge-normal-topic = 2,520)
        // Inside this group, expired events-topic (520) must sort BEFORE normal huge-normal-topic (2,000)
        new ConsumerGroupAdminSource.RawGroupInfo(
          "expired-small-group",
          "Stable",
          "Classic",
          2,
          Map.of(tpExpiredSmall, 200L, tpNormal, 1480L, tpHugeNormal, 8000L),
          Set.of(tpExpiredSmall, tpNormal, tpHugeNormal)
        ),
        // Red expired group with larger total lag (4,000) -> must sort #1 before expired-small-group
        new ConsumerGroupAdminSource.RawGroupInfo(
          "expired-big-group",
          "Stable",
          "Classic",
          1,
          Map.of(tpExpiredBig, 100L),
          Set.of(tpExpiredBig)
        ),
        // Zero lag -> white
        new ConsumerGroupAdminSource.RawGroupInfo(
          "zero-lag-group",
          "Stable",
          "Classic",
          1,
          Map.of(tpClean, 500L),
          Set.of(tpClean)
        )
      ),
      Map.of("events-topic", 2, "big-expired-topic", 1, "huge-normal-topic", 1, "clean-topic", 1),
      Map.of(tpExpiredSmall, 1500L, tpNormal, 1500L, tpExpiredBig, 5000L, tpHugeNormal, 10000L, tpClean, 500L),
      Map.of(tpExpiredSmall, 1000L, tpNormal, 1000L, tpExpiredBig, 1000L, tpHugeNormal, 1000L, tpClean, 100L)
    );

    final var snapshot = ConsumerOverviewService.buildSnapshot(rawData, Instant.parse("2026-12-03T02:00:00Z"));
    assertEquals(2, snapshot.getExpiredOffsetConsumerCount());
    assertEquals(3, snapshot.getLaggingConsumerCount());
    assertEquals(11520L, snapshot.getClusterTotalLag());

    // Order: expired groups by lag desc first, then normal groups by lag desc
    assertEquals(
      List.of("expired-big-group", "expired-small-group", "huge-normal-lag-group", "zero-lag-group"),
      snapshot.getConsumers().stream().map(ConsumerOverviewVO::getGroupId).toList()
    );

    final var expiredBig = snapshot.getConsumers().get(0);
    assertEquals(4000L, expiredBig.getTotalLag());
    assertTrue(expiredBig.isHasExpiredOffset());
    assertEquals("text-danger font-weight-bold", expiredBig.getLagCssClass());

    final var expiredSmall = snapshot.getConsumers().get(1);
    assertEquals(2520L, expiredSmall.getTotalLag());
    assertTrue(expiredSmall.isHasExpiredOffset());
    assertEquals(1, expiredSmall.getExpiredOffsetPartitionCount());
    assertEquals("text-danger font-weight-bold", expiredSmall.getLagCssClass());
    // Within a consumer group, the red expired topic (520 lag) sorts ahead of the yellow normal topic (2,000 lag)
    assertEquals("events-topic", expiredSmall.getTopics().get(0).getTopic());
    assertEquals(520L, expiredSmall.getTopics().get(0).getLag());
    assertEquals("text-danger font-weight-bold", expiredSmall.getTopics().get(0).getLagCssClass());
    assertEquals("huge-normal-topic", expiredSmall.getTopics().get(1).getTopic());
    assertEquals(2000L, expiredSmall.getTopics().get(1).getLag());
    assertEquals("text-warning font-weight-bold", expiredSmall.getTopics().get(1).getLagCssClass());

    final var normal = snapshot.getConsumers().get(2);
    assertEquals(5000L, normal.getTotalLag());
    assertFalse(normal.isHasExpiredOffset());
    assertEquals("text-warning font-weight-bold", normal.getLagCssClass());
    assertEquals("text-warning font-weight-bold", normal.getTopics().get(0).getLagCssClass());

    final var zero = snapshot.getConsumers().get(3);
    assertEquals(0L, zero.getTotalLag());
    assertFalse(zero.isHasExpiredOffset());
    assertEquals("", zero.getLagCssClass());
    assertEquals("", zero.getTopics().get(0).getLagCssClass());
  }

  @Test
  void cachesSnapshotWithinTtlAndRefreshesOnDemandOrExpiry() {
    final var source = mock(ConsumerGroupAdminSource.class);
    when(source.loadAll()).thenReturn(new ConsumerGroupAdminSource.RawConsumerClusterData(List.of(), Map.of(), Map.of()));

    final var nowRef = new AtomicReference<>(Instant.parse("2026-12-01T06:00:00Z"));
    final Clock mutableClock = new Clock() {
      @Override
      public java.time.ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(java.time.ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return nowRef.get();
      }
    };

    final var service = new ConsumerOverviewService(source, 10_000L, mutableClock);

    service.getSnapshot(false);
    nowRef.set(Instant.parse("2026-12-01T06:00:05Z"));
    service.getSnapshot(false);
    verify(source, times(1)).loadAll();

    // Force refresh bypasses TTL
    service.getSnapshot(true);
    verify(source, times(2)).loadAll();

    // Expiry triggers reload
    nowRef.set(Instant.parse("2026-12-01T06:00:20Z"));
    service.getSnapshot(false);
    verify(source, times(3)).loadAll();
  }

  @Test
  void servesStaleSnapshotImmediatelyAndRefreshesInBackgroundWhenEnabled() throws Exception {
    final var calls = new AtomicInteger();
    final var secondLoadStarted = new CountDownLatch(1);
    final var allowSecondLoad = new CountDownLatch(1);
    final var secondLoadFinished = new CountDownLatch(1);

    final var v1 = new ConsumerGroupAdminSource.RawConsumerClusterData(
      List.of(new ConsumerGroupAdminSource.RawGroupInfo("group-v1", "Stable", "Classic", 1, Map.of(), Set.of())),
      Map.of(),
      Map.of()
    );
    final var v2 = new ConsumerGroupAdminSource.RawConsumerClusterData(
      List.of(new ConsumerGroupAdminSource.RawGroupInfo("group-v2", "Stable", "Classic", 2, Map.of(), Set.of())),
      Map.of(),
      Map.of()
    );

    final ConsumerGroupAdminSource source = new ConsumerGroupAdminSource() {
      @Override
      public RawConsumerClusterData loadAll() {
        final int n = calls.incrementAndGet();
        if (n == 1) {
          return v1;
        }
        secondLoadStarted.countDown();
        try {
          allowSecondLoad.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        try {
          return v2;
        } finally {
          secondLoadFinished.countDown();
        }
      }

      @Override
      public ConsumerGroupDetailVO describeGroup(String groupId) {
        return null;
      }
    };

    final var nowRef = new AtomicReference<>(Instant.parse("2026-12-01T06:00:00Z"));
    final Clock mutableClock = new Clock() {
      @Override
      public java.time.ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(java.time.ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return nowRef.get();
      }
    };

    final var service = new ConsumerOverviewService(source, 10_000L, mutableClock, true);
    service.start();
    try {
      final var initial = service.getSnapshot(false);
      assertEquals(1, initial.getTotalConsumerCount());
      assertEquals("group-v1", initial.getConsumers().get(0).getGroupId());

      // Advance past TTL: getSnapshot(false) must return stale v1 immediately without blocking on v2
      nowRef.set(Instant.parse("2026-12-01T06:00:25Z"));
      final var stale = service.getSnapshot(false);
      assertEquals("group-v1", stale.getConsumers().get(0).getGroupId());
      assertTrue(secondLoadStarted.await(5, TimeUnit.SECONDS));

      // Allow background refresh to finish and confirm cached snapshot switches to v2
      allowSecondLoad.countDown();
      assertTrue(secondLoadFinished.await(5, TimeUnit.SECONDS));

      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      ConsumerOverviewSnapshot updated = service.getSnapshot(false);
      while (!"group-v2".equals(updated.getConsumers().get(0).getGroupId()) && System.nanoTime() < deadline) {
        Thread.sleep(10);
        updated = service.getSnapshot(false);
      }
      assertEquals("group-v2", updated.getConsumers().get(0).getGroupId());
      assertEquals(2, calls.get());
    } finally {
      allowSecondLoad.countDown();
      service.shutdown();
    }
  }

  @Test
  void springComponentScanInstantiatesAllConsumersBeans() {
    try (var context = new AnnotationConfigApplicationContext()) {
      context.registerBean(KafkaConfiguration.class, KafkaConfiguration::new);
      context.scan("kafdrop.consumers");
      context.refresh();

      assertNotNull(context.getBean(KafkaConsumerGroupAdminSource.class));
      assertNotNull(context.getBean(ConsumerOverviewService.class));
      assertNotNull(context.getBean(ConsumerOverviewController.class));
    }
  }
}
