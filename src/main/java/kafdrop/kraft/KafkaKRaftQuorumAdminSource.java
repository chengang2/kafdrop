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
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.DescribeMetadataQuorumOptions;
import org.apache.kafka.clients.admin.QuorumInfo;
import org.apache.kafka.clients.admin.RaftVoterEndpoint;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
  private static final String QUORUM_VOTERS_CONFIG = "controller.quorum.voters";
  private static final int RPC_TIMEOUT_MS = 3_000;
  private static final long FUTURE_TIMEOUT_MS = 4_000L;
  private static final long VOTER_CONFIG_CACHE_TTL_MS = 300_000L;
  private static final long VOTER_CONFIG_RETRY_BACKOFF_MS = 30_000L;

  private final KafkaConfiguration kafkaConfiguration;
  private volatile AdminClient adminClient;
  private volatile Map<Integer, String> cachedConfigEndpoints = Map.of();
  private volatile long nextConfigProbeMs = 0L;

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
      final Map<Integer, String> voterEndpoints = resolveVoterEndpoints(info, voterIds, observerIds);

      return ProbeResult.available(new KRaftQuorumSnapshot(
        true,
        info.leaderId(),
        info.leaderEpoch(),
        info.highWatermark(),
        voterIds,
        observerIds,
        voterEndpoints,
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

  private Map<Integer, String> resolveVoterEndpoints(QuorumInfo info,
                                                     List<Integer> voterIds,
                                                     List<Integer> observerIds) {
    final var endpoints = new HashMap<Integer, String>();

    // Primary path (Kafka 3.9+ / KIP-853): DescribeMetadataQuorum includes controller endpoints directly
    final Map<Integer, QuorumInfo.Node> nodes = info.nodes();
    if (nodes != null && !nodes.isEmpty()) {
      for (var entry : nodes.entrySet()) {
        final QuorumInfo.Node node = entry.getValue();
        if (node == null || node.endpoints() == null) {
          continue;
        }
        for (RaftVoterEndpoint ep : node.endpoints()) {
          if (ep != null && ep.host() != null && !ep.host().isBlank() && ep.port() > 0) {
            endpoints.put(entry.getKey(), formatHostPort(ep.host(), ep.port()));
            break;
          }
        }
      }
    }

    // Fallback path (Kafka 3.4-3.8): read static broker config controller.quorum.voters with long cache TTL
    final boolean missingAnyVoter = voterIds.stream().anyMatch(id -> !endpoints.containsKey(id));
    if (missingAnyVoter) {
      final Map<Integer, String> configEndpoints = getCachedQuorumVotersFromConfig(observerIds, voterIds);
      for (var entry : configEndpoints.entrySet()) {
        endpoints.putIfAbsent(entry.getKey(), entry.getValue());
      }
    }
    return endpoints;
  }

  private Map<Integer, String> getCachedQuorumVotersFromConfig(List<Integer> observerIds, List<Integer> voterIds) {
    final long nowMs = System.currentTimeMillis();
    if (nowMs < nextConfigProbeMs) {
      return cachedConfigEndpoints;
    }

    final List<Integer> candidateBrokerIds = !observerIds.isEmpty() ? observerIds : voterIds;
    if (candidateBrokerIds.isEmpty()) {
      return cachedConfigEndpoints;
    }

    for (Integer brokerId : candidateBrokerIds) {
      try {
        final var resource = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(brokerId));
        final var describeResult = getAdminClient()
          .describeConfigs(List.of(resource), new DescribeConfigsOptions().timeoutMs(RPC_TIMEOUT_MS));
        if (describeResult == null) {
          continue;
        }
        final Map<ConfigResource, Config> configs = describeResult.all().get(FUTURE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        final Config brokerConfig = configs != null ? configs.get(resource) : null;
        final ConfigEntry entry = brokerConfig != null ? brokerConfig.get(QUORUM_VOTERS_CONFIG) : null;
        if (entry != null && entry.value() != null && !entry.value().isBlank()) {
          final Map<Integer, String> parsed = parseQuorumVotersConfig(entry.value());
          if (!parsed.isEmpty()) {
            cachedConfigEndpoints = parsed;
            nextConfigProbeMs = nowMs + VOTER_CONFIG_CACHE_TTL_MS;
            return cachedConfigEndpoints;
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return cachedConfigEndpoints;
      } catch (Exception ex) {
        LOG.debug("Unable to read {} from broker {}: {}", QUORUM_VOTERS_CONFIG, brokerId, ex.getMessage());
      }
    }

    nextConfigProbeMs = nowMs + VOTER_CONFIG_RETRY_BACKOFF_MS;
    return cachedConfigEndpoints;
  }

  static Map<Integer, String> parseQuorumVotersConfig(String rawConfig) {
    if (rawConfig == null || rawConfig.isBlank()) {
      return Map.of();
    }
    final var parsed = new HashMap<Integer, String>();
    for (String item : rawConfig.split(",")) {
      final String trimmed = item.trim();
      final int atIdx = trimmed.indexOf('@');
      if (atIdx <= 0 || atIdx >= trimmed.length() - 1) {
        continue;
      }
      final String idPart = trimmed.substring(0, atIdx).trim();
      final String endpointPart = trimmed.substring(atIdx + 1).trim();
      if (endpointPart.isEmpty()) {
        continue;
      }
      try {
        final int nodeId = Integer.parseInt(idPart);
        parsed.put(nodeId, endpointPart);
      } catch (NumberFormatException ignored) {
        // ignore malformed voter entry
      }
    }
    return parsed;
  }

  private static String formatHostPort(String host, int port) {
    final String trimmed = host.trim();
    if (trimmed.contains(":") && !trimmed.startsWith("[")) {
      return "[" + trimmed + "]:" + port;
    }
    return trimmed + ":" + port;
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
