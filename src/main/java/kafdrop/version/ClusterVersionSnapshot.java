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

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Immutable view model combining exact per-broker Kafka versions (scraped from JMX
 * {@code kafka.server:type=app-info,*}) with cluster protocol version metadata
 * ({@code metadata.version} or {@code inter.broker.protocol.version}).
 */
public final class ClusterVersionSnapshot {
  private static final ClusterVersionSnapshot UNAVAILABLE =
    new ClusterVersionSnapshot(Map.of(), null, null, null);

  private final Map<Integer, String> brokerVersions;
  private final List<String> distinctBrokerVersions;
  private final Short metadataVersionLevel;
  private final String metadataVersion;
  private final String interBrokerProtocolVersion;

  public ClusterVersionSnapshot(Map<Integer, String> brokerVersions,
                                Short metadataVersionLevel,
                                String metadataVersion,
                                String interBrokerProtocolVersion) {
    final var sorted = new TreeMap<Integer, String>();
    if (brokerVersions != null) {
      for (var entry : brokerVersions.entrySet()) {
        if (entry.getKey() != null && entry.getValue() != null) {
          final String trimmed = entry.getValue().trim();
          if (!trimmed.isEmpty() && !"unknown".equalsIgnoreCase(trimmed)) {
            sorted.put(entry.getKey(), trimmed);
          }
        }
      }
    }
    this.brokerVersions = Collections.unmodifiableMap(sorted);
    this.distinctBrokerVersions = sorted.values().stream().distinct().sorted().toList();
    this.metadataVersionLevel = metadataVersionLevel;
    this.metadataVersion = normalize(metadataVersion);
    this.interBrokerProtocolVersion = normalize(interBrokerProtocolVersion);
  }

  public static ClusterVersionSnapshot ofUnavailable() {
    return UNAVAILABLE;
  }

  private static String normalize(String value) {
    if (value == null) {
      return null;
    }
    final String trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }

  public boolean isAvailable() {
    return !distinctBrokerVersions.isEmpty() || metadataVersion != null || interBrokerProtocolVersion != null;
  }

  public boolean isExactBrokerVersion() {
    return !distinctBrokerVersions.isEmpty();
  }

  public boolean isMixedVersions() {
    return distinctBrokerVersions.size() > 1;
  }

  public String getPrimaryVersion() {
    if (!distinctBrokerVersions.isEmpty()) {
      return String.join(", ", distinctBrokerVersions);
    }
    if (metadataVersion != null) {
      return metadataVersion;
    }
    return interBrokerProtocolVersion;
  }

  public String getSecondaryDetail() {
    if (!distinctBrokerVersions.isEmpty()) {
      if (metadataVersion != null) {
        return "metadata.version: " + metadataVersion;
      }
      return null;
    }
    if (metadataVersion != null) {
      return "metadata.version";
    }
    if (interBrokerProtocolVersion != null) {
      return "inter.broker.protocol.version";
    }
    return null;
  }

  public String getTooltip() {
    final var sb = new StringBuilder();
    if (!brokerVersions.isEmpty()) {
      final String perBroker = brokerVersions.entrySet().stream()
        .map(e -> "Broker " + e.getKey() + ": " + e.getValue())
        .collect(Collectors.joining(", "));
      sb.append(perBroker);
    }
    if (metadataVersion != null) {
      if (sb.length() > 0) {
        sb.append(" | ");
      }
      sb.append("metadata.version: ").append(metadataVersion);
      if (metadataVersionLevel != null) {
        sb.append(" (level ").append(metadataVersionLevel).append(")");
      }
    } else if (interBrokerProtocolVersion != null) {
      if (sb.length() > 0) {
        sb.append(" | ");
      }
      sb.append("inter.broker.protocol.version: ").append(interBrokerProtocolVersion);
    }
    return sb.toString();
  }

  public Map<Integer, String> getBrokerVersions() {
    return brokerVersions;
  }

  public String getVersionForBroker(int brokerId) {
    return brokerVersions.get(brokerId);
  }

  public Short getMetadataVersionLevel() {
    return metadataVersionLevel;
  }

  public String getMetadataVersion() {
    return metadataVersion;
  }

  public String getInterBrokerProtocolVersion() {
    return interBrokerProtocolVersion;
  }
}
