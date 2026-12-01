package kafdrop.version;

import kafdrop.config.KafkaConfiguration;
import kafdrop.metrics.ClusterJmxMetricsSnapshot;
import kafdrop.metrics.TopicJmxMetrics;
import kafdrop.metrics.TopicJmxMetricsService;
import kafdrop.service.KafkaMonitor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeFeaturesOptions;
import org.apache.kafka.clients.admin.DescribeFeaturesResult;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.FinalizedVersionRange;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class ClusterVersionServiceTest {

  @Test
  void metadataVersionMapperMapsOfficialLevelsAndHandlesFutureLevels() {
    assertNull(KafkaMetadataVersionMapper.toReleaseVersion((short) 0));
    assertEquals("3.4-IV0", KafkaMetadataVersionMapper.toReleaseVersion((short) 8));
    assertEquals("3.6-IV2", KafkaMetadataVersionMapper.toReleaseVersion((short) 14));
    assertEquals("3.7-IV4", KafkaMetadataVersionMapper.toReleaseVersion((short) 19));
    assertEquals("3.8-IV0", KafkaMetadataVersionMapper.toReleaseVersion((short) 20));
    assertEquals("3.9-IV0", KafkaMetadataVersionMapper.toReleaseVersion((short) 21));
    assertEquals("4.0-IV0", KafkaMetadataVersionMapper.toReleaseVersion((short) 22));
    assertEquals("4.0-IV3", KafkaMetadataVersionMapper.toReleaseVersion((short) 25));
    assertEquals("4.1-IV0", KafkaMetadataVersionMapper.toReleaseVersion((short) 26));
    assertEquals("level 99", KafkaMetadataVersionMapper.toReleaseVersion((short) 99));
  }

  @Test
  void protocolSourceReadsKRaftMetadataVersionWithoutTouchingDescribeConfigs() {
    final var adminClient = mock(AdminClient.class);
    final var featuresResult = mock(DescribeFeaturesResult.class);
    final var featureMetadata = mock(FeatureMetadata.class);

    when(featureMetadata.finalizedFeatures()).thenReturn(
      Map.of("metadata.version", new FinalizedVersionRange((short) 19, (short) 19))
    );
    when(featuresResult.featureMetadata()).thenReturn(KafkaFuture.completedFuture(featureMetadata));
    when(adminClient.describeFeatures(any(DescribeFeaturesOptions.class))).thenReturn(featuresResult);

    final var source = new KafkaClusterProtocolVersionSource(new KafkaConfiguration(), adminClient);
    final var info = source.probe();

    assertEquals((short) 19, info.metadataVersionLevel());
    assertEquals("3.7-IV4", info.metadataVersion());
    assertNull(info.interBrokerProtocolVersion());
    verify(adminClient, never()).describeConfigs(anyCollection(), any(DescribeConfigsOptions.class));
  }

  @Test
  void protocolSourceFallsBackToInterBrokerProtocolVersionOnZooKeeperClusters() {
    final var adminClient = mock(AdminClient.class);
    final var featuresResult = mock(DescribeFeaturesResult.class);
    final var unsupportedFeatures = new KafkaFutureImpl<FeatureMetadata>();
    unsupportedFeatures.completeExceptionally(new UnsupportedVersionException("DescribeFeatures unsupported"));
    when(featuresResult.featureMetadata()).thenReturn(unsupportedFeatures);
    when(adminClient.describeFeatures(any(DescribeFeaturesOptions.class))).thenReturn(featuresResult);

    final var clusterResult = mock(DescribeClusterResult.class);
    when(clusterResult.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(new Node(1, "10.0.0.1", 9092))));
    when(adminClient.describeCluster(any(DescribeClusterOptions.class))).thenReturn(clusterResult);

    final var brokerResource = new ConfigResource(ConfigResource.Type.BROKER, "1");
    final var brokerConfig = new Config(List.of(new ConfigEntry("inter.broker.protocol.version", "2.8-IV1")));
    final var configsResult = mock(DescribeConfigsResult.class);
    when(configsResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(brokerResource, brokerConfig)));
    when(adminClient.describeConfigs(anyCollection(), any(DescribeConfigsOptions.class))).thenReturn(configsResult);

    final var source = new KafkaClusterProtocolVersionSource(new KafkaConfiguration(), adminClient);
    final var info = source.probe();

    assertNull(info.metadataVersion());
    assertEquals("2.8-IV1", info.interBrokerProtocolVersion());
  }

  @Test
  void serviceCombinesLiveJmxBrokerVersionsWithCachedProtocolVersion() {
    final var nowRef = new AtomicReference<>(Instant.parse("2026-12-01T07:00:00Z"));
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

    final var probeCalls = new AtomicInteger(0);
    final ClusterProtocolVersionSource source = () -> {
      probeCalls.incrementAndGet();
      return new ClusterProtocolVersionSource.ProtocolVersionInfo((short) 21, "3.9-IV0", null);
    };

    final var jmxService = mock(TopicJmxMetricsService.class);
    when(jmxService.getSnapshot()).thenReturn(new ClusterJmxMetricsSnapshot(
      true,
      nowRef.get(),
      TopicJmxMetrics.ZERO,
      Map.of(),
      Map.of(),
      Map.of(),
      Map.of(1, "3.9.0", 2, "3.9.0"),
      List.of(),
      null
    ));

    final var service = new ClusterVersionService(source, jmxService, 60_000L, mutableClock);

    final var first = service.getClusterVersion();
    assertTrue(first.isAvailable());
    assertTrue(first.isExactBrokerVersion());
    assertFalse(first.isMixedVersions());
    assertEquals("3.9.0", first.getPrimaryVersion());
    assertEquals("metadata.version: 3.9-IV0", first.getSecondaryDetail());
    assertEquals("3.9.0", first.getVersionForBroker(1));
    assertEquals("Broker 1: 3.9.0, Broker 2: 3.9.0 | metadata.version: 3.9-IV0 (level 21)", first.getTooltip());
    assertEquals(1, probeCalls.get());

    // Rolling upgrade: JMX versions update immediately without re-probing AdminClient within TTL
    when(jmxService.getSnapshot()).thenReturn(new ClusterJmxMetricsSnapshot(
      true,
      nowRef.get(),
      TopicJmxMetrics.ZERO,
      Map.of(),
      Map.of(),
      Map.of(),
      Map.of(1, "3.9.0", 2, "4.0.0"),
      List.of(),
      null
    ));
    nowRef.set(nowRef.get().plusSeconds(10));

    final var mixed = service.getClusterVersion();
    assertTrue(mixed.isMixedVersions());
    assertEquals("3.9.0, 4.0.0", mixed.getPrimaryVersion());
    assertEquals(1, probeCalls.get());

    // Advance past TTL triggers a fresh protocol probe
    nowRef.set(nowRef.get().plus(Duration.ofSeconds(61)));
    service.getClusterVersion();
    assertEquals(2, probeCalls.get());
  }

  @Test
  void springComponentScanInstantiatesVersionAndMetricsBeansTogether() {
    try (var context = new AnnotationConfigApplicationContext()) {
      context.registerBean(KafkaConfiguration.class, KafkaConfiguration::new);
      context.registerBean(KafkaMonitor.class, () -> mock(KafkaMonitor.class));
      context.scan("kafdrop.metrics", "kafdrop.version");
      context.refresh();

      assertNotNull(context.getBean(KafkaClusterProtocolVersionSource.class));
      assertNotNull(context.getBean(ClusterVersionService.class));
      assertNotNull(context.getBean(ClusterVersionControllerAdvice.class));
    }
  }
}
