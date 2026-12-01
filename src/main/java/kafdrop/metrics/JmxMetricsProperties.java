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

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Configuration properties for collecting Kafka BrokerTopicMetrics over JMX.
 *
 * <p>Supports cluster-wide uniform JMX port configuration (typical for KRaft clusters where
 * brokers share one JMX port per cluster and run one broker per host), with optional per-broker
 * overrides and optional authentication/SSL.
 */
@Component
@ConfigurationProperties(prefix = "jmx")
public class JmxMetricsProperties {
  private static final long MIN_POLL_INTERVAL_MS = 2_000L;
  private static final int MIN_TIMEOUT_MS = 500;
  private static final int MIN_CONCURRENCY = 1;

  /**
   * Explicitly enable or disable JMX metrics collection.
   * When omitted (null), JMX collection is automatically enabled if {@link #port} or
   * {@link #brokerPorts} is configured.
   */
  private Boolean enabled;

  /**
   * Uniform broker JMX port shared by all brokers in the connected cluster.
   * In KRaft clusters with separate broker and controller processes on the same node,
   * configure the broker process's JMX port here.
   */
  private Integer port;

  /**
   * Optional per-broker-id JMX port overrides (e.g. {@code jmx.broker-ports.1=9991}).
   */
  private Map<Integer, Integer> brokerPorts = new HashMap<>();

  /**
   * Optional per-broker-id JMX host overrides if JMX binds to a different address than advertised host.
   */
  private Map<Integer, String> brokerHosts = new HashMap<>();

  /**
   * Background polling interval in milliseconds (default: 15000ms).
   */
  private long pollIntervalMs = 15_000L;

  /**
   * Socket connect timeout in milliseconds when connecting to a broker JMX endpoint.
   */
  private int connectTimeoutMs = 5_000;

  /**
   * RMI read/request timeout in milliseconds when querying JMX attributes.
   */
  private int readTimeoutMs = 5_000;

  /**
   * Maximum total duration in milliseconds allowed for scraping one broker per poll cycle.
   */
  private long scrapeTimeoutMs = 20_000L;

  /**
   * Redirect secondary JMX RMI stub connections back to the reachable broker host discovered via
   * Kafka metadata (prevents timeouts when broker {@code -Djava.rmi.server.hostname} is a public EIP
   * or non-VPC address unreachable from Kafdrop).
   */
  private boolean overrideRmiHost = true;

  /**
   * Maximum number of brokers queried concurrently during each poll cycle.
   */
  private int maxConcurrency = 8;

  /**
   * Optional JMX authentication username (empty/null when auth is disabled).
   */
  private String username;

  /**
   * Optional JMX authentication password (empty/null when auth is disabled).
   */
  private String password;

  /**
   * Enable SSL for JMX RMI connections (default: false).
   */
  private boolean ssl = false;

  /**
   * Default-sort the homepage Topics table by Producer Message/Sec descending when JMX is enabled.
   */
  private boolean defaultSortByMessageRate = true;

  public Boolean getEnabled() {
    return enabled;
  }

  public void setEnabled(Boolean enabled) {
    this.enabled = enabled;
  }

  public boolean isEffectiveEnabled() {
    if (enabled != null) {
      return enabled;
    }
    return hasConfiguredPort();
  }

  public boolean hasConfiguredPort() {
    if (port != null && port > 0) {
      return true;
    }
    return brokerPorts != null && brokerPorts.values().stream().anyMatch(p -> p != null && p > 0);
  }

  public Integer getPort() {
    return port;
  }

  public void setPort(Integer port) {
    this.port = port;
  }

  public Map<Integer, Integer> getBrokerPorts() {
    return brokerPorts;
  }

  public void setBrokerPorts(Map<Integer, Integer> brokerPorts) {
    this.brokerPorts = brokerPorts != null ? brokerPorts : new HashMap<>();
  }

  public Map<Integer, String> getBrokerHosts() {
    return brokerHosts;
  }

  public void setBrokerHosts(Map<Integer, String> brokerHosts) {
    this.brokerHosts = brokerHosts != null ? brokerHosts : new HashMap<>();
  }

  public Integer resolvePort(int brokerId) {
    if (brokerPorts != null) {
      final var override = brokerPorts.get(brokerId);
      if (override != null && override > 0) {
        return override;
      }
    }
    return (port != null && port > 0) ? port : null;
  }

  public String resolveHost(int brokerId, String advertisedHost) {
    if (brokerHosts != null) {
      final var override = brokerHosts.get(brokerId);
      if (override != null && !override.isBlank()) {
        return override.trim();
      }
    }
    return advertisedHost;
  }

  public long getPollIntervalMs() {
    return Math.max(MIN_POLL_INTERVAL_MS, pollIntervalMs);
  }

  public void setPollIntervalMs(long pollIntervalMs) {
    this.pollIntervalMs = pollIntervalMs;
  }

  public int getConnectTimeoutMs() {
    return Math.max(MIN_TIMEOUT_MS, connectTimeoutMs);
  }

  public void setConnectTimeoutMs(int connectTimeoutMs) {
    this.connectTimeoutMs = connectTimeoutMs;
  }

  public int getReadTimeoutMs() {
    return Math.max(MIN_TIMEOUT_MS, readTimeoutMs);
  }

  public void setReadTimeoutMs(int readTimeoutMs) {
    this.readTimeoutMs = readTimeoutMs;
  }

  public long getScrapeTimeoutMs() {
    final long minScrapeMs = (long) getConnectTimeoutMs() + getReadTimeoutMs();
    return Math.max(minScrapeMs, scrapeTimeoutMs);
  }

  public void setScrapeTimeoutMs(long scrapeTimeoutMs) {
    this.scrapeTimeoutMs = scrapeTimeoutMs;
  }

  public boolean isOverrideRmiHost() {
    return overrideRmiHost;
  }

  public void setOverrideRmiHost(boolean overrideRmiHost) {
    this.overrideRmiHost = overrideRmiHost;
  }

  public int getMaxConcurrency() {
    return Math.max(MIN_CONCURRENCY, maxConcurrency);
  }

  public void setMaxConcurrency(int maxConcurrency) {
    this.maxConcurrency = maxConcurrency;
  }

  public String getUsername() {
    return username;
  }

  public void setUsername(String username) {
    this.username = username;
  }

  public String getPassword() {
    return password;
  }

  public void setPassword(String password) {
    this.password = password;
  }

  public boolean isSsl() {
    return ssl;
  }

  public void setSsl(boolean ssl) {
    this.ssl = ssl;
  }

  public boolean isDefaultSortByMessageRate() {
    return defaultSortByMessageRate;
  }

  public void setDefaultSortByMessageRate(boolean defaultSortByMessageRate) {
    this.defaultSortByMessageRate = defaultSortByMessageRate;
  }
}
