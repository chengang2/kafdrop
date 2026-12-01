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

package kafdrop.kraft;

import jakarta.annotation.PreDestroy;
import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumOptions;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Queries Kafka's {@code DescribeMetadataQuorum} AdminClient API (KIP-836, Kafka 3.3+ KRaft).
 * Gracefully detects ZooKeeper-mode clusters ({@link UnsupportedVersionException}) so they
 * seamlessly fall back to Kafdrop's legacy controller detection.
 */
@Component
public class KafkaKRaftQuorumAdminSource implements KRaftQuorumAdminSource {
  private static final Logger LOG = LoggerFactory.getLogger(KafkaKRaftQuorumAdminSource.class);
  private static final int RPC_TIMEOUT_MS = 3_000;
  private static final long FUTURE_TIMEOUT_MS = 4_000L;

  private final KafkaConfiguration kafkaConfiguration;
  private volatile AdminClient adminClient;

  @Autowired
  public KafkaKRaftQuorumAdminSource(KafkaConfiguration kafkaConfiguration) {
    this.kafkaConfiguration = kafkaConfiguration;
  }

  KafkaKRaftQuorumAdminSource(KafkaConfiguration kafkaConfiguration, AdminClient adminClient) {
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
          properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "kafdrop-kraft-admin");
          client = AdminClient.create(properties);
          this.adminClient = client;
        }
      }
    }
    return client;
  }

  @Override
  public ProbeResult describeQuorum() {
    try {
      final var options = new DescribeMetadataQuorumOptions().timeoutMs(RPC_TIMEOUT_MS);
      final QuorumInfo info = getAdminClient()
        .describeMetadataQuorum(options)
        .quorumInfo()
        .get(FUTURE_TIMEOUT_MS, TimeUnit.MILLISECONDS);

      if (info == null || (info.leaderId() < 0 && info.voters().isEmpty())) {
        return ProbeResult.unsupported("Empty quorum info returned");
      }

      final var voterIds = info.voters().stream()
        .map(QuorumInfo.ReplicaState::replicaId)
        .toList();
      final var observerIds = info.observers().stream()
        .map(QuorumInfo.ReplicaState::replicaId)
        .toList();

      return ProbeResult.available(new KRaftQuorumSnapshot(
        true,
        info.leaderId(),
        info.leaderEpoch(),
        info.highWatermark(),
        voterIds,
        observerIds,
        Instant.now()
      ));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return ProbeResult.transientFailure("Interrupted while querying KRaft metadata quorum");
    } catch (TimeoutException e) {
      return ProbeResult.transientFailure("Timed out querying KRaft metadata quorum after " + FUTURE_TIMEOUT_MS + "ms");
    } catch (ExecutionException e) {
      final Throwable cause = e.getCause() != null ? e.getCause() : e;
      if (cause instanceof UnsupportedVersionException || cause instanceof InvalidRequestException) {
        return ProbeResult.unsupported(cause.getClass().getSimpleName() + ": " + cause.getMessage());
      }
      if (cause instanceof ClusterAuthorizationException) {
        return ProbeResult.transientFailure("Not authorized to describe metadata quorum: " + cause.getMessage());
      }
      return ProbeResult.transientFailure(cause.getClass().getSimpleName() + ": " + cause.getMessage());
    } catch (RuntimeException e) {
      return ProbeResult.transientFailure(e.getClass().getSimpleName() + ": " + e.getMessage());
    }
  }

  @PreDestroy
  public void shutdown() {
    final AdminClient client = this.adminClient;
    if (client != null) {
      try {
        client.close(Duration.ofSeconds(3));
      } catch (Exception ex) {
        LOG.debug("Error closing KRaft AdminClient: {}", ex.getMessage());
      }
    }
  }
}
