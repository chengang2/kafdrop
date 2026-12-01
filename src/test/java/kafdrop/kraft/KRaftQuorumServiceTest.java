package kafdrop.kraft;

import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumOptions;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumResult;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class KRaftQuorumServiceTest {
  @Test
  void resolvesControllerFlagForCombinedSeparatedAndZooKeeperModes() {
    final var combined = new KRaftQuorumSnapshot(true, 1, 5L, 100L, List.of(2, 1), List.of(), Instant.now());
    assertTrue(combined.isBrokerController(1, false));
    assertFalse(combined.isBrokerController(2, true));
    assertEquals("Node 1", combined.getFormattedLeader());
    assertEquals("1, 2", combined.getFormattedVoters());
    assertEquals("-", combined.getFormattedObservers());

    final var separated = new KRaftQuorumSnapshot(true, 101, 9L, 200L, List.of(103, 101, 102), List.of(2, 1), Instant.now());
    assertFalse(separated.isBrokerController(1, true));
    assertFalse(separated.isBrokerController(2, true));
    assertEquals("Node 101", separated.getFormattedLeader());
    assertEquals("101, 102, 103", separated.getFormattedVoters());
    assertEquals("1, 2", separated.getFormattedObservers());

    final var zkFallback = KRaftQuorumSnapshot.unavailable();
    assertFalse(zkFallback.isAvailable());
    assertTrue(zkFallback.isBrokerController(2, true));
    assertFalse(zkFallback.isBrokerController(1, false));
  }

  @Test
  void permanentlyCachesUnsupportedZooKeeperClusterAfterFirstProbe() {
    final var source = mock(KRaftQuorumAdminSource.class);
    when(source.describeQuorum()).thenReturn(KRaftQuorumAdminSource.ProbeResult.unsupported("DescribeQuorum unsupported"));

    final var nowRef = new AtomicReference<>(Instant.parse("2026-12-01T06:00:00Z"));
    final var service = new KRaftQuorumService(source, 10_000L, mutableClock(nowRef));

    assertFalse(service.getQuorumSnapshot().isAvailable());
    nowRef.set(Instant.parse("2026-12-01T06:10:00Z"));
    assertFalse(service.getQuorumSnapshot().isAvailable());

    verify(source, times(1)).describeQuorum();
  }

  @Test
  void cachesAvailableQuorumAndKeepsLastGoodSnapshotOnTransientFailure() {
    final var source = mock(KRaftQuorumAdminSource.class);
    final var initial = new KRaftQuorumSnapshot(true, 1, 3L, 50L, List.of(1, 2, 3), List.of(), Instant.now());
    when(source.describeQuorum())
      .thenReturn(KRaftQuorumAdminSource.ProbeResult.available(initial))
      .thenReturn(KRaftQuorumAdminSource.ProbeResult.transientFailure("Timeout"));

    final var nowRef = new AtomicReference<>(Instant.parse("2026-12-01T06:00:00Z"));
    final var service = new KRaftQuorumService(source, 10_000L, mutableClock(nowRef));

    final var first = service.getQuorumSnapshot();
    assertTrue(first.isAvailable());
    assertEquals(1, first.getLeaderId());

    // Within TTL -> cached
    nowRef.set(Instant.parse("2026-12-01T06:00:05Z"));
    assertEquals(1, service.getQuorumSnapshot().getLeaderId());
    verify(source, times(1)).describeQuorum();

    // After TTL -> transient failure preserves last known good snapshot
    nowRef.set(Instant.parse("2026-12-01T06:00:20Z"));
    final var afterFailure = service.getQuorumSnapshot();
    assertTrue(afterFailure.isAvailable());
    assertEquals(1, afterFailure.getLeaderId());
    verify(source, times(2)).describeQuorum();
  }

  @Test
  void adminSourceParsesQuorumInfoAndDetectsUnsupportedOrUnauthorizedBrokers() {
    final var adminClient = mock(AdminClient.class);
    final var quorumResult = mock(DescribeMetadataQuorumResult.class);
    final var quorumInfo = mock(QuorumInfo.class);
    final var voter1 = mock(QuorumInfo.ReplicaState.class);
    final var voter2 = mock(QuorumInfo.ReplicaState.class);
    final var observer1 = mock(QuorumInfo.ReplicaState.class);

    when(voter1.replicaId()).thenReturn(101);
    when(voter2.replicaId()).thenReturn(102);
    when(observer1.replicaId()).thenReturn(1);
    when(quorumInfo.leaderId()).thenReturn(101);
    when(quorumInfo.leaderEpoch()).thenReturn(4L);
    when(quorumInfo.highWatermark()).thenReturn(999L);
    when(quorumInfo.voters()).thenReturn(List.of(voter2, voter1));
    when(quorumInfo.observers()).thenReturn(List.of(observer1));
    when(quorumResult.quorumInfo()).thenReturn(KafkaFuture.completedFuture(quorumInfo));
    when(adminClient.describeMetadataQuorum(any(DescribeMetadataQuorumOptions.class))).thenReturn(quorumResult);

    final var source = new KafkaKRaftQuorumAdminSource(new KafkaConfiguration(), adminClient);
    final var available = source.describeQuorum();
    assertEquals(KRaftQuorumAdminSource.Status.AVAILABLE, available.status());
    assertEquals(101, available.snapshot().getLeaderId());
    assertEquals(4L, available.snapshot().getLeaderEpoch());
    assertEquals(List.of(101, 102), available.snapshot().getVoterIds());
    assertEquals(List.of(1), available.snapshot().getObserverIds());

    // ZooKeeper cluster throws UnsupportedVersionException
    when(quorumResult.quorumInfo()).thenReturn(failedFuture(new UnsupportedVersionException("DescribeQuorum")));
    final var unsupported = source.describeQuorum();
    assertEquals(KRaftQuorumAdminSource.Status.UNSUPPORTED, unsupported.status());

    // ACL denied -> transient failure (falls back cleanly)
    when(quorumResult.quorumInfo()).thenReturn(failedFuture(new ClusterAuthorizationException("Denied")));
    final var authDenied = source.describeQuorum();
    assertEquals(KRaftQuorumAdminSource.Status.TRANSIENT_FAILURE, authDenied.status());
  }

  @Test
  void springComponentScanInstantiatesAllKRaftBeans() {
    try (var context = new AnnotationConfigApplicationContext()) {
      context.registerBean(KafkaConfiguration.class, KafkaConfiguration::new);
      context.scan("kafdrop.kraft");
      context.refresh();

      assertNotNull(context.getBean(KafkaKRaftQuorumAdminSource.class));
      assertNotNull(context.getBean(KRaftQuorumService.class));
      assertNotNull(context.getBean(KRaftQuorumControllerAdvice.class));
    }
  }

  private static Clock mutableClock(AtomicReference<Instant> nowRef) {
    return new Clock() {
      @Override
      public ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return nowRef.get();
      }
    };
  }

  private static <T> KafkaFuture<T> failedFuture(Throwable throwable) {
    final var future = new KafkaFutureImpl<T>();
    future.completeExceptionally(throwable);
    return future;
  }
}
