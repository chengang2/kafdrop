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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;

/**
 * Caches KRaft metadata quorum snapshots with a short TTL and remembers non-KRaft (ZooKeeper)
 * clusters after the first probe so legacy clusters incur zero repeated RPC overhead.
 */
@Service
public class KRaftQuorumService {
  private static final Logger LOG = LoggerFactory.getLogger(KRaftQuorumService.class);

  private final KRaftQuorumAdminSource adminSource;
  private final long cacheTtlMs;
  private final Clock clock;

  private final Object lock = new Object();
  private volatile boolean permanentlyUnsupported = false;
  private volatile Instant lastProbeAt;
  private volatile KRaftQuorumSnapshot cachedSnapshot = KRaftQuorumSnapshot.unavailable();
  private volatile boolean failureLogged = false;

  @Autowired
  public KRaftQuorumService(KRaftQuorumAdminSource adminSource,
                            @Value("${kraft.quorum-cache-ttl-ms:10000}") long cacheTtlMs) {
    this(adminSource, cacheTtlMs, Clock.systemDefaultZone());
  }

  KRaftQuorumService(KRaftQuorumAdminSource adminSource, long cacheTtlMs, Clock clock) {
    this.adminSource = adminSource;
    this.cacheTtlMs = Math.max(0L, cacheTtlMs);
    this.clock = clock;
  }

  public KRaftQuorumSnapshot getQuorumSnapshot() {
    if (permanentlyUnsupported) {
      return KRaftQuorumSnapshot.unavailable();
    }

    final Instant now = Instant.now(clock);
    if (isCacheFresh(now)) {
      return cachedSnapshot;
    }

    synchronized (lock) {
      if (permanentlyUnsupported) {
        return KRaftQuorumSnapshot.unavailable();
      }
      final Instant lockedNow = Instant.now(clock);
      if (isCacheFresh(lockedNow)) {
        return cachedSnapshot;
      }

      final var result = adminSource.describeQuorum();
      lastProbeAt = lockedNow;

      switch (result.status()) {
        case AVAILABLE -> {
          final var raw = result.snapshot();
          cachedSnapshot = new KRaftQuorumSnapshot(
            true,
            raw.getLeaderId(),
            raw.getLeaderEpoch(),
            raw.getHighWatermark(),
            raw.getVoterIds(),
            raw.getObserverIds(),
            raw.getVoterEndpoints(),
            lockedNow
          );
          if (failureLogged) {
            LOG.info("Recovered KRaft metadata quorum probing (active leader: node {})", raw.getLeaderId());
            failureLogged = false;
          }
        }
        case UNSUPPORTED -> {
          permanentlyUnsupported = true;
          cachedSnapshot = KRaftQuorumSnapshot.unavailable();
          LOG.info("Cluster does not support DescribeMetadataQuorum ({}); falling back to legacy ZooKeeper controller flag",
            result.detail());
        }
        case TRANSIENT_FAILURE -> {
          if (!failureLogged) {
            LOG.warn("Unable to query KRaft metadata quorum ({}); using cached/fallback controller state", result.detail());
            failureLogged = true;
          } else {
            LOG.debug("KRaft metadata quorum query still failing: {}", result.detail());
          }
        }
      }
      return cachedSnapshot;
    }
  }

  private boolean isCacheFresh(Instant now) {
    final Instant probed = lastProbeAt;
    if (probed == null || cacheTtlMs <= 0L) {
      return false;
    }
    return now.toEpochMilli() - probed.toEpochMilli() < cacheTtlMs;
  }
}
