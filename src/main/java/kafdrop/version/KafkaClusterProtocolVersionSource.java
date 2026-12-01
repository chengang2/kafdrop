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

package kafdrop.version;

import jakarta.annotation.PreDestroy;
import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.DescribeFeaturesOptions;
import org.apache.kafka.clients.admin.FeatureMetadata;
import org.apache.kafka.clients.admin.FinalizedVersionRange;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Probes Kafka's {@code DescribeFeatures} API for KRaft {@code metadata.version} and falls back
 * to reading {@code inter.broker.protocol.version} from broker configs on legacy ZooKeeper clusters.
 */
@Component
public class KafkaClusterProtocolVersionSource implements ClusterProtocolVersionSource {
  private static final Logger LOG = LoggerFactory.getLogger(KafkaClusterProtocolVersionSource.class);
  private static final String METADATA_VERSION_FEATURE = "metadata.version";
  private static final String IBP_CONFIG_NAME = "inter.broker.protocol.version";
  private static final int RPC_TIMEOUT_MS = 3_000;
  private static final long FUTURE_TIMEOUT_MS = 4_000L;

  private final KafkaConfiguration kafkaConfiguration;
  private volatile AdminClient adminClient;

  @Autowired
  public KafkaClusterProtocolVersionSource(KafkaConfiguration kafkaConfiguration) {
    this.kafkaConfiguration = kafkaConfiguration;
  }

  KafkaClusterProtocolVersionSource(KafkaConfiguration kafkaConfiguration, AdminClient adminClient) {
    this.kafkaConfiguration = kafkaConfiguration;
    this.adminClient = adminClient;
  }

  private AdminClient getAdminClient() {
    AdminClient client = this.adminClient;
    if (client == null) {
      synchronized (this) {
        client = this.adminClient;
        if (client == null) {
          final var properties = new Properties();
          kafkaConfiguration.applyCommon(properties);
          properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "kafdrop-version-admin");
          client = AdminClient.create(properties);
          this.adminClient = client;
        }
      }
    }
    return client;
  }

  @Override
  public ProtocolVersionInfo probe() {
    final Short metadataLevel = probeMetadataVersionLevel();
    if (metadataLevel != null && metadataLevel > 0) {
      final String release = KafkaMetadataVersionMapper.toReleaseVersion(metadataLevel);
      return new ProtocolVersionInfo(metadataLevel, release, null);
    }

    final String ibp = probeInterBrokerProtocolVersion();
    if (ibp != null) {
      return new ProtocolVersionInfo(null, null, ibp);
    }

    return ProtocolVersionInfo.EMPTY;
  }

  private Short probeMetadataVersionLevel() {
    try {
      final var options = new DescribeFeaturesOptions().timeoutMs(RPC_TIMEOUT_MS);
      final FeatureMetadata metadata = getAdminClient()
        .describeFeatures(options)
        .featureMetadata()
        .get(FUTURE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
      if (metadata == null || metadata.finalizedFeatures() == null) {
        return null;
      }
      final FinalizedVersionRange range = metadata.finalizedFeatures().get(METADATA_VERSION_FEATURE);
      if (range != null && range.maxVersionLevel() > 0) {
        return range.maxVersionLevel();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (Exception ex) {
      LOG.debug("Unable to probe Kafka metadata.version via DescribeFeatures: {}", ex.getMessage());
    }
    return null;
  }

  private String probeInterBrokerProtocolVersion() {
    try {
      final Collection<Node> nodes = getAdminClient()
        .describeCluster(new DescribeClusterOptions().timeoutMs(RPC_TIMEOUT_MS))
        .nodes()
        .get(FUTURE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
      if (nodes == null || nodes.isEmpty()) {
        return null;
      }
      final Node firstNode = nodes.iterator().next();
      final var resource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(firstNode.id()));
      final Config config = getAdminClient()
        .describeConfigs(List.of(resource), new DescribeConfigsOptions().timeoutMs(RPC_TIMEOUT_MS))
        .all()
        .get(FUTURE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
        .get(resource);
      if (config == null) {
        return null;
      }
      final ConfigEntry entry = config.get(IBP_CONFIG_NAME);
      if (entry != null && entry.value() != null && !entry.value().isBlank()) {
        return entry.value().trim();
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (Exception ex) {
      LOG.debug("Unable to probe inter.broker.protocol.version via DescribeConfigs: {}", ex.getMessage());
    }
    return null;
  }

  @PreDestroy
  public void shutdown() {
    final AdminClient client = this.adminClient;
    if (client != null) {
      try {
        client.close(Duration.ofSeconds(3));
      } catch (Exception ex) {
        LOG.debug("Error closing cluster version AdminClient: {}", ex.getMessage());
      }
    }
  }
}
