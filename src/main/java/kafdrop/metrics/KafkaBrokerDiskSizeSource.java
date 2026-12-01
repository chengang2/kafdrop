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

package kafdrop.metrics;

import jakarta.annotation.PreDestroy;
import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeLogDirsOptions;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Uses Kafka's native {@code AdminClient.describeLogDirs(brokerIds)} API to collect real
 * per-broker log disk usage in bytes during background metrics polling.
 */
@Component
public class KafkaBrokerDiskSizeSource implements BrokerDiskSizeSource {
  private static final Logger LOG = LoggerFactory.getLogger(KafkaBrokerDiskSizeSource.class);
  private static final int RPC_TIMEOUT_MS = 3_000;
  private static final long FUTURE_TIMEOUT_MS = 4_000L;

  private final KafkaConfiguration kafkaConfiguration;
  private volatile AdminClient adminClient;
  private volatile boolean permanentlyUnsupported = false;
  private volatile boolean errorLogged = false;

  @Autowired
  public KafkaBrokerDiskSizeSource(KafkaConfiguration kafkaConfiguration) {
    this.kafkaConfiguration = kafkaConfiguration;
  }

  KafkaBrokerDiskSizeSource(KafkaConfiguration kafkaConfiguration, AdminClient adminClient) {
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
          properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "kafdrop-logdirs-admin");
          client = AdminClient.create(properties);
          this.adminClient = client;
        }
      }
    }
    return client;
  }

  @Override
  public Map<Integer, Long> collectBrokerLogSizes(Collection<Integer> brokerIds) {
    return collectLogSizes(brokerIds).getBrokerLogSizes();
  }

  @Override
  public LogDirSizes collectLogSizes(Collection<Integer> brokerIds) {
    if (permanentlyUnsupported || brokerIds == null || brokerIds.isEmpty()) {
      return LogDirSizes.EMPTY;
    }

    final var brokerSizes = new HashMap<Integer, Long>(brokerIds.size());
    final var topicSizes = new HashMap<String, Long>();
    final var topicPartitionSizes = new HashMap<String, Map<Integer, Long>>();
    try {
      final var options = new DescribeLogDirsOptions().timeoutMs(RPC_TIMEOUT_MS);
      final var descriptions = getAdminClient().describeLogDirs(brokerIds, options).descriptions();
      for (var entry : descriptions.entrySet()) {
        final Integer brokerId = entry.getKey();
        try {
          final Map<String, LogDirDescription> logDirs = entry.getValue().get(FUTURE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
          if (logDirs != null) {
            long brokerBytes = 0L;
            boolean hasValidDir = false;
            for (var dir : logDirs.values()) {
              if (dir == null || dir.error() != null || dir.replicaInfos() == null) {
                continue;
              }
              hasValidDir = true;
              for (var replicaEntry : dir.replicaInfos().entrySet()) {
                final ReplicaInfo replica = replicaEntry.getValue();
                if (replica != null && !replica.isFuture() && replica.size() >= 0L) {
                  brokerBytes += replica.size();
                  final var tp = replicaEntry.getKey();
                  if (tp != null && tp.topic() != null) {
                    topicSizes.merge(tp.topic(), replica.size(), Long::sum);
                    topicPartitionSizes
                      .computeIfAbsent(tp.topic(), ignored -> new HashMap<>())
                      .merge(tp.partition(), replica.size(), Long::sum);
                  }
                }
              }
            }
            if (hasValidDir) {
              brokerSizes.put(brokerId, brokerBytes);
            }
          }
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return new LogDirSizes(brokerSizes, topicSizes, topicPartitionSizes);
        } catch (TimeoutException e) {
          logErrorOnce("Timed out describing log dirs for broker " + brokerId);
        } catch (ExecutionException e) {
          final Throwable cause = e.getCause() != null ? e.getCause() : e;
          if (cause instanceof UnsupportedVersionException) {
            permanentlyUnsupported = true;
            LOG.info("Broker {} does not support DescribeLogDirs; broker and topic disk size display will be omitted", brokerId);
            return LogDirSizes.EMPTY;
          }
          if (cause instanceof ClusterAuthorizationException) {
            logErrorOnce("Not authorized to describe log dirs (" + cause.getMessage() + ")");
          } else {
            logErrorOnce("Failed to describe log dirs for broker " + brokerId + ": " + cause.getMessage());
          }
        }
      }
      if (!brokerSizes.isEmpty() && errorLogged) {
        errorLogged = false;
      }
    } catch (RuntimeException ex) {
      logErrorOnce("Error querying broker log dirs: " + ex.getMessage());
    }
    return new LogDirSizes(brokerSizes, topicSizes, topicPartitionSizes);
  }

  private void logErrorOnce(String message) {
    if (!errorLogged) {
      LOG.warn(message);
      errorLogged = true;
    } else {
      LOG.debug(message);
    }
  }

  @PreDestroy
  public void shutdown() {
    final AdminClient client = this.adminClient;
    if (client != null) {
      try {
        client.close(Duration.ofSeconds(3));
      } catch (Exception ex) {
        LOG.debug("Error closing logdirs AdminClient: {}", ex.getMessage());
      }
    }
  }
}
