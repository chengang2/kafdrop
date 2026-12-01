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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.rmi.server.RMISocketFactory;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Custom global {@link RMISocketFactory} used for plain-TCP JMX RMI connections.
 *
 * <p>Solves two classic production JMX issues without requiring Kafka broker restarts:
 * <ol>
 *   <li>Applies explicit TCP connect and socket read timeouts to the secondary RMI stub socket
 *       (JDK's default RMI socket has no connect or read timeout and can hang for 75s+).</li>
 *   <li>When a Kafka broker configures {@code -Djava.rmi.server.hostname} to an unreachable address
 *       from Kafdrop's network (e.g. a cloud public EIP when Kafdrop runs inside the VPC), transparently
 *       redirects the secondary RMI socket back to the reachable broker host discovered via Kafka metadata.</li>
 * </ol>
 */
final class BrokerRmiSocketFactory extends RMISocketFactory {
  private static final Logger LOG = LoggerFactory.getLogger(BrokerRmiSocketFactory.class);
  private static final String AMBIGUOUS_MARKER = "__AMBIGUOUS__";

  private static final BrokerRmiSocketFactory INSTANCE = new BrokerRmiSocketFactory();
  private static final ThreadLocal<String> TARGET_HOST = new ThreadLocal<>();

  private static volatile boolean installAttempted = false;
  private static volatile boolean installed = false;

  private volatile int connectTimeoutMs = 5_000;
  private volatile int readTimeoutMs = 5_000;
  private volatile boolean overrideRmiHost = true;

  private final ConcurrentHashMap<String, String> stubHostFallbackMap = new ConcurrentHashMap<>();
  private final Set<String> loggedRedirects = ConcurrentHashMap.newKeySet();

  private BrokerRmiSocketFactory() {
  }

  static BrokerRmiSocketFactory getInstance() {
    return INSTANCE;
  }

  static void configureAndInstall(JmxMetricsProperties properties) {
    INSTANCE.connectTimeoutMs = properties.getConnectTimeoutMs();
    INSTANCE.readTimeoutMs = properties.getReadTimeoutMs();
    INSTANCE.overrideRmiHost = properties.isOverrideRmiHost();

    if (installAttempted) {
      return;
    }
    synchronized (RMISocketFactory.class) {
      if (installAttempted) {
        return;
      }
      installAttempted = true;
      final RMISocketFactory existing = RMISocketFactory.getSocketFactory();
      if (existing == null) {
        try {
          RMISocketFactory.setSocketFactory(INSTANCE);
          installed = true;
          LOG.info("Installed Kafdrop JMX RMISocketFactory (overrideRmiHost={}, connectTimeout={}ms, readTimeout={}ms)",
            INSTANCE.overrideRmiHost, INSTANCE.connectTimeoutMs, INSTANCE.readTimeoutMs);
        } catch (IOException ex) {
          LOG.warn("Could not install custom RMISocketFactory ({}); JMX stub host redirection may be unavailable",
            ex.getMessage());
        }
      } else if (existing == INSTANCE) {
        installed = true;
      } else {
        LOG.warn("A custom RMISocketFactory ({}) is already installed; JMX stub host redirection is skipped",
          existing.getClass().getName());
      }
    }
  }

  static boolean isInstalled() {
    return installed;
  }

  static void setTargetHost(String host) {
    if (host != null && !host.isBlank()) {
      TARGET_HOST.set(host.trim());
    } else {
      TARGET_HOST.remove();
    }
  }

  static void clearTargetHost() {
    TARGET_HOST.remove();
  }

  void configureForTest(int connectTimeoutMs, int readTimeoutMs, boolean overrideRmiHost) {
    this.connectTimeoutMs = connectTimeoutMs;
    this.readTimeoutMs = readTimeoutMs;
    this.overrideRmiHost = overrideRmiHost;
    this.stubHostFallbackMap.clear();
    this.loggedRedirects.clear();
  }

  String resolveTargetHost(String stubHost, int port) {
    if (!overrideRmiHost || stubHost == null) {
      return stubHost;
    }

    final String threadTarget = TARGET_HOST.get();
    if (threadTarget != null && !threadTarget.isBlank()) {
      if (!threadTarget.equals(stubHost)) {
        recordFallbackMapping(stubHost, threadTarget);
        logRedirectOnce(stubHost, threadTarget, port);
        return threadTarget;
      }
      return stubHost;
    }

    final String mapped = stubHostFallbackMap.get(stubHost);
    if (mapped != null && !AMBIGUOUS_MARKER.equals(mapped)) {
      return mapped;
    }
    return stubHost;
  }

  private void recordFallbackMapping(String stubHost, String targetHost) {
    if (isLoopback(stubHost)) {
      return;
    }
    stubHostFallbackMap.compute(stubHost, (k, existing) -> {
      if (existing == null || existing.equals(targetHost)) {
        return targetHost;
      }
      return AMBIGUOUS_MARKER;
    });
  }

  private void logRedirectOnce(String stubHost, String targetHost, int port) {
    final String key = stubHost + "->" + targetHost + ":" + port;
    if (loggedRedirects.add(key)) {
      LOG.info("Redirecting JMX RMI stub host {} -> {} (port {})", stubHost, targetHost, port);
    }
  }

  private static boolean isLoopback(String host) {
    return "127.0.0.1".equals(host)
      || "localhost".equalsIgnoreCase(host)
      || "::1".equals(host)
      || "0:0:0:0:0:0:0:1".equals(host);
  }

  @Override
  public Socket createSocket(String host, int port) throws IOException {
    final String effectiveHost = resolveTargetHost(host, port);
    final var socket = new Socket();
    socket.setSoTimeout(readTimeoutMs);
    socket.connect(new InetSocketAddress(effectiveHost, port), connectTimeoutMs);
    return socket;
  }

  @Override
  public ServerSocket createServerSocket(int port) throws IOException {
    return RMISocketFactory.getDefaultSocketFactory().createServerSocket(port);
  }
}
