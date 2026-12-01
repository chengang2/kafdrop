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

import kafdrop.metrics.TopicJmxMetricsService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.Map;

/**
 * Combines cached protocol version metadata ({@link ClusterProtocolVersionSource}) with live
 * exact per-broker versions scraped via JMX ({@link TopicJmxMetricsService}).
 */
@Service
public class ClusterVersionService {
  private final ClusterProtocolVersionSource protocolVersionSource;
  private final TopicJmxMetricsService jmxMetricsService;
  private final long cacheTtlMs;
  private final Clock clock;

  private final Object lock = new Object();
  private volatile Instant lastProtocolProbeAt;
  private volatile ClusterProtocolVersionSource.ProtocolVersionInfo cachedProtocolInfo =
    ClusterProtocolVersionSource.ProtocolVersionInfo.EMPTY;

  @Autowired
  public ClusterVersionService(ClusterProtocolVersionSource protocolVersionSource,
                               TopicJmxMetricsService jmxMetricsService,
                               @Value("${cluster-version.cache-ttl-ms:60000}") long cacheTtlMs) {
    this(protocolVersionSource, jmxMetricsService, cacheTtlMs, Clock.systemDefaultZone());
  }

  ClusterVersionService(ClusterProtocolVersionSource protocolVersionSource,
                        TopicJmxMetricsService jmxMetricsService,
                        long cacheTtlMs,
                        Clock clock) {
    this.protocolVersionSource = protocolVersionSource;
    this.jmxMetricsService = jmxMetricsService;
    this.cacheTtlMs = Math.max(0L, cacheTtlMs);
    this.clock = clock;
  }

  public ClusterVersionSnapshot getClusterVersion() {
    final var protocolInfo = getCachedProtocolVersion();
    final Map<Integer, String> brokerVersions = jmxMetricsService != null
      ? jmxMetricsService.getSnapshot().getBrokerVersions()
      : Map.of();

    return new ClusterVersionSnapshot(
      brokerVersions,
      protocolInfo.metadataVersionLevel(),
      protocolInfo.metadataVersion(),
      protocolInfo.interBrokerProtocolVersion()
    );
  }

  private ClusterProtocolVersionSource.ProtocolVersionInfo getCachedProtocolVersion() {
    final Instant now = Instant.now(clock);
    if (isCacheFresh(now)) {
      return cachedProtocolInfo;
    }

    synchronized (lock) {
      final Instant lockedNow = Instant.now(clock);
      if (isCacheFresh(lockedNow)) {
        return cachedProtocolInfo;
      }

      final var probed = protocolVersionSource.probe();
      if (probed != null && probed.hasAnyVersion()) {
        cachedProtocolInfo = probed;
      } else if (!cachedProtocolInfo.hasAnyVersion()) {
        cachedProtocolInfo = ClusterProtocolVersionSource.ProtocolVersionInfo.EMPTY;
      }
      lastProtocolProbeAt = lockedNow;
      return cachedProtocolInfo;
    }
  }

  private boolean isCacheFresh(Instant now) {
    final Instant probed = lastProtocolProbeAt;
    if (probed == null || cacheTtlMs <= 0L) {
      return false;
    }
    return now.toEpochMilli() - probed.toEpochMilli() < cacheTtlMs;
  }
}
