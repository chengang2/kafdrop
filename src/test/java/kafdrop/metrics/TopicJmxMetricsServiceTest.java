package kafdrop.metrics;

import kafdrop.config.KafkaConfiguration;
import kafdrop.model.BrokerVO;
import kafdrop.service.KafkaMonitor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeLogDirsOptions;
import org.apache.kafka.clients.admin.DescribeLogDirsResult;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class TopicJmxMetricsServiceTest {
  private static final Clock FIXED_CLOCK = Clock.fixed(Instant.parse("2026-11-30T12:00:00Z"), ZoneOffset.UTC);

  @Test
  void propertiesAutoEnableWhenPortConfiguredUnlessExplicitlyDisabled() {
    final var props = new JmxMetricsProperties();
    assertFalse(props.isEffectiveEnabled());

    props.setPort(9999);
    assertTrue(props.isEffectiveEnabled());
    assertEquals(9999, props.resolvePort(1));

    props.setBrokerPorts(Map.of(2, 9992));
    assertEquals(9999, props.resolvePort(1));
    assertEquals(9992, props.resolvePort(2));

    props.setEnabled(false);
    assertFalse(props.isEffectiveEnabled());
  }

  @Test
  void aggregatesMetricsAcrossBrokersAndDegradesGracefullyOnPartialFailure() throws Exception {
    final var kafkaMonitor = mock(KafkaMonitor.class);
    final var jmxClient = mock(BrokerJmxClient.class);
    final var props = new JmxMetricsProperties();
    props.setPort(9999);

    when(kafkaMonitor.getBrokers()).thenReturn(List.of(
      new BrokerVO(2, "10.0.0.2", 9092, null, false),
      new BrokerVO(1, "10.0.0.1", 9092, null, false),
      new BrokerVO(3, "10.0.0.3", 9092, null, false)
    ));

    final var b1Topic = TopicJmxMetrics.builder()
      .addMetric("MessagesInPerSec", new MeterRates(1000, 600, 500, 400))
      .addMetric("BytesInPerSec", new MeterRates(500_000, 300_000, 250_000, 200_000))
      .build();
    final var b2Topic = TopicJmxMetrics.builder()
      .addMetric("MessagesInPerSec", new MeterRates(2000, 1000, 1100, 1300))
      .addMetric("BytesInPerSec", new MeterRates(900_000, 499_000, 571_000, 658_000))
      .build();

    when(jmxClient.collect("10.0.0.1", 9999)).thenReturn(
      new BrokerJmxClient.BrokerMetricsResult(b1Topic, Map.of("orders", b1Topic), "3.7.0")
    );
    when(jmxClient.collect("10.0.0.2", 9999)).thenReturn(
      new BrokerJmxClient.BrokerMetricsResult(b2Topic, Map.of("orders", b2Topic), "3.7.0")
    );
    when(jmxClient.collect("10.0.0.3", 9999)).thenThrow(new IOException("Connection refused"));

    final BrokerDiskSizeSource diskSizeSource = new BrokerDiskSizeSource() {
      @Override
      public Map<Integer, Long> collectBrokerLogSizes(java.util.Collection<Integer> brokerIds) {
        return Map.of(1, 1536L * 1024L * 1024L, 2, 512L * 1024L * 1024L);
      }

      @Override
      public LogDirSizes collectLogSizes(java.util.Collection<Integer> brokerIds) {
        return new LogDirSizes(
          Map.of(1, 1536L * 1024L * 1024L, 2, 512L * 1024L * 1024L),
          Map.of("orders", 2L * 1024L * 1024L * 1024L, "idle-topic", 0L)
        );
      }
    };
    final var service = new TopicJmxMetricsService(kafkaMonitor, jmxClient, diskSizeSource, props, FIXED_CLOCK);
    final var snapshot = service.pollOnce();

    assertTrue(snapshot.isEnabled());
    assertTrue(snapshot.isAnyBrokerReachable());
    assertFalse(snapshot.isAllBrokersReachable());
    assertEquals(3, snapshot.getTotalBrokerCount());
    assertEquals(2, snapshot.getReachableBrokerCount());
    assertEquals(1, snapshot.getUnreachableBrokers().size());
    assertEquals(3, snapshot.getUnreachableBrokers().get(0).getBrokerId());
    assertEquals("10.0.0.3:9999", snapshot.getUnreachableBrokers().get(0).getEndpoint());
    assertEquals(Instant.parse("2026-11-30T12:00:00Z"), snapshot.getLastUpdated());

    // Brokers sorted by ID in status list
    assertEquals(List.of(1, 2, 3), snapshot.getBrokerStatuses().stream().map(BrokerJmxStatus::getBrokerId).toList());

    final var orders = snapshot.getMetricsForTopic("orders");
    assertNotNull(orders);
    assertEquals(3000.0, orders.getMessagesInPerSec().getMeanRate());
    assertEquals(1600.0, orders.getMessagesInPerSec().getOneMinuteRate());
    assertEquals(1600.0, orders.getMessagesInPerSec().getFiveMinuteRate());
    assertEquals(1700.0, orders.getMessagesInPerSec().getFifteenMinuteRate());
    assertEquals("1.4m", orders.getBytesInPerSec().getFormattedMeanRate());
    assertEquals("799k", orders.getBytesInPerSec().getFormattedOneMinuteRate());

    // Idle topic with no JMX MBean defaults to ZERO when at least one broker is reachable
    final var idle = snapshot.getMetricsForTopic("idle-topic");
    assertNotNull(idle);
    assertEquals(0.0, idle.getMessagesInPerSec().getOneMinuteRate());

    // Per-broker metrics and disk sizes are preserved independently
    assertNotNull(snapshot.getMetricsForBroker(1));
    assertEquals(600.0, snapshot.getMetricsForBroker(1).getMessagesInPerSec().getOneMinuteRate());
    assertNotNull(snapshot.getMetricsForBroker(2));
    assertEquals(1000.0, snapshot.getMetricsForBroker(2).getMessagesInPerSec().getOneMinuteRate());
    assertNull(snapshot.getMetricsForBroker(3));
    assertEquals("1.5 GB", snapshot.getFormattedBrokerLogSize(1));
    assertEquals("512 MB", snapshot.getFormattedBrokerLogSize(2));
    assertEquals("-", snapshot.getFormattedBrokerLogSize(3));
    assertEquals("2 GB", snapshot.getFormattedTopicLogSize("orders"));
    assertEquals("0 B", snapshot.getFormattedTopicLogSize("idle-topic"));
    assertEquals("-", snapshot.getFormattedTopicLogSize("missing-topic"));
    assertEquals("3.7.0", snapshot.getVersionForBroker(1));
    assertEquals("3.7.0", snapshot.getVersionForBroker(2));
    assertNull(snapshot.getVersionForBroker(3));

    verify(jmxClient).evictUnusedEndpoints(Set.of("10.0.0.1:9999", "10.0.0.2:9999", "10.0.0.3:9999"));
  }

  @Test
  void returnsNullTopicMetricsWhenNoBrokerReachableOrBrokerDiscoveryFails() throws Exception {
    final var kafkaMonitor = mock(KafkaMonitor.class);
    final var jmxClient = mock(BrokerJmxClient.class);
    final var props = new JmxMetricsProperties();
    props.setPort(9999);

    when(kafkaMonitor.getBrokers()).thenReturn(List.of(new BrokerVO(1, "10.0.0.1", 9092, null, false)));
    when(jmxClient.collect("10.0.0.1", 9999)).thenThrow(new IOException("Timed out"));

    final var service = new TopicJmxMetricsService(kafkaMonitor, jmxClient, props, FIXED_CLOCK);
    final var unreachableSnapshot = service.pollOnce();

    assertFalse(unreachableSnapshot.isAnyBrokerReachable());
    assertNull(unreachableSnapshot.getMetricsForTopic("orders"));

    when(kafkaMonitor.getBrokers()).thenThrow(new RuntimeException("AdminClient unavailable"));
    final var errorSnapshot = service.pollOnce();
    assertNotNull(errorSnapshot.getGlobalError());
    assertTrue(errorSnapshot.getGlobalError().contains("AdminClient unavailable"));
    assertNull(errorSnapshot.getMetricsForTopic("orders"));
  }

  @Test
  void diskSizeSourceSumsNonFutureReplicasAndSkipsErroredDirs() {
    final var adminClient = mock(AdminClient.class);
    final var logDirsResult = mock(DescribeLogDirsResult.class);

    final var goodDir = new LogDirDescription(null, Map.of(
      new TopicPartition("orders", 0), new ReplicaInfo(1024L, 0L, false),
      new TopicPartition("orders", 1), new ReplicaInfo(2048L, 0L, false),
      new TopicPartition("empty_topic", 0), new ReplicaInfo(0L, 0L, false),
      new TopicPartition("orders", 2), new ReplicaInfo(9999L, 0L, true) // future replica ignored
    ));
    final var failedDir = new LogDirDescription(new KafkaStorageException("Offline dir"), Map.of());

    when(logDirsResult.descriptions()).thenReturn(Map.of(
      1, KafkaFuture.completedFuture(Map.of("/data/kafka-1", goodDir, "/data/kafka-bad", failedDir))
    ));
    when(adminClient.describeLogDirs(org.mockito.ArgumentMatchers.anyCollection(),
      org.mockito.ArgumentMatchers.any(DescribeLogDirsOptions.class))).thenReturn(logDirsResult);

    final var source = new KafkaBrokerDiskSizeSource(new KafkaConfiguration(), adminClient);
    final var sizes = source.collectLogSizes(List.of(1));
    assertEquals(Map.of(1, 3072L), sizes.getBrokerLogSizes());
    assertEquals(Map.of("orders", 3072L, "empty_topic", 0L), sizes.getTopicLogSizes());
    assertEquals(Map.of(0, 1024L, 1, 2048L), sizes.getTopicPartitionLogSizes().get("orders"));
    assertEquals(Map.of(0, 0L), sizes.getTopicPartitionLogSizes().get("empty_topic"));

    final var unsupportedFuture = new KafkaFutureImpl<Map<String, LogDirDescription>>();
    unsupportedFuture.completeExceptionally(new UnsupportedVersionException("DescribeLogDirs"));
    when(logDirsResult.descriptions()).thenReturn(Map.of(1, unsupportedFuture));
    final var unsupportedSizes = source.collectLogSizes(List.of(1));
    assertEquals(Map.of(), unsupportedSizes.getBrokerLogSizes());
    assertEquals(Map.of(), unsupportedSizes.getTopicLogSizes());
    assertEquals(Map.of(), unsupportedSizes.getTopicPartitionLogSizes());
  }

  @Test
  void topicBrokerDistributionDetectsLeaderSkewAndBrokerHealthFlagsThresholds() {
    final var topic = new kafdrop.model.TopicVO("skewed_topic");
    final var p0 = new kafdrop.model.TopicPartitionVO(0);
    p0.addReplica(new kafdrop.model.TopicPartitionVO.PartitionReplica(1, true, true, false));
    p0.addReplica(new kafdrop.model.TopicPartitionVO.PartitionReplica(2, true, false, false));
    final var p1 = new kafdrop.model.TopicPartitionVO(1);
    p1.addReplica(new kafdrop.model.TopicPartitionVO.PartitionReplica(1, true, true, false));
    p1.addReplica(new kafdrop.model.TopicPartitionVO.PartitionReplica(2, true, false, false));
    final var p2 = new kafdrop.model.TopicPartitionVO(2);
    p2.addReplica(new kafdrop.model.TopicPartitionVO.PartitionReplica(1, true, true, false));
    p2.addReplica(new kafdrop.model.TopicPartitionVO.PartitionReplica(2, true, false, false));
    topic.setPartitions(Map.of(0, p0, 1, p1, 2, p2));

    final var dist = TopicBrokerDistributionHelper.INSTANCE.summarize(topic);
    assertEquals(2, dist.size());
    assertEquals(1, dist.get(0).getBrokerId());
    assertEquals(3, dist.get(0).getLeaderCount());
    assertTrue(dist.get(0).isLeaderSkewed());
    assertFalse(dist.get(0).isReplicaSkewed());
    assertEquals("0, 1, 2", dist.get(0).getReplicaPartitionIds());
    assertEquals(2, dist.get(1).getBrokerId());
    assertEquals(0, dist.get(1).getLeaderCount());
    assertFalse(dist.get(1).isLeaderSkewed());

    final var health = new BrokerHealthMetrics(1.05, 0.245, 2L, 1L, 0L);
    assertTrue(health.isAvailable());
    assertEquals("100.0%", health.getFormattedRequestHandlerIdle());
    assertFalse(health.isRequestHandlerIdleLow());
    assertEquals("24.5%", health.getFormattedNetworkProcessorIdle());
    assertTrue(health.isNetworkProcessorIdleLow());
    assertTrue(health.hasUnderReplicatedPartitions());
    assertTrue(health.hasUnderMinIsrPartitions());
    assertFalse(health.hasOfflinePartitions());
  }

  @Test
  void springComponentScanInstantiatesAllMetricsBeans() {
    try (var context = new AnnotationConfigApplicationContext()) {
      context.registerBean(KafkaConfiguration.class, KafkaConfiguration::new);
      context.registerBean(KafkaMonitor.class, () -> mock(KafkaMonitor.class));
      context.scan("kafdrop.metrics");
      context.refresh();

      assertNotNull(context.getBean(JmxMetricsProperties.class));
      assertNotNull(context.getBean(RmiBrokerJmxClient.class));
      assertNotNull(context.getBean(KafkaBrokerDiskSizeSource.class));
      assertNotNull(context.getBean(TopicJmxMetricsService.class));
      assertNotNull(context.getBean(JmxMetricsControllerAdvice.class));
      assertNotNull(context.getBean(TopicJmxMetricsController.class));
    }
  }
}
