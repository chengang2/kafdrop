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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import javax.management.Attribute;
import javax.management.InstanceNotFoundException;
import javax.management.MBeanServerConnection;
import javax.management.MalformedObjectNameException;
import javax.management.ObjectName;
import javax.management.ReflectionException;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;
import javax.rmi.ssl.SslRMIClientSocketFactory;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * JMX RMI implementation of {@link BrokerJmxClient} that queries Kafka's
 * {@code kafka.server:type=BrokerTopicMetrics,*} MBeans with connection reuse,
 * bounded timeouts, and automatic reconnection on stale sockets.
 */
@Component
public class RmiBrokerJmxClient implements BrokerJmxClient {
  private static final Logger LOG = LoggerFactory.getLogger(RmiBrokerJmxClient.class);

  static final String BROKER_TOPIC_METRICS_QUERY = "kafka.server:type=BrokerTopicMetrics,*";
  static final String APP_INFO_QUERY = "kafka.server:type=app-info,*";
  static final String REQUEST_HANDLER_IDLE_MBEAN = "kafka.server:type=KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent";
  static final String NETWORK_PROCESSOR_IDLE_MBEAN = "kafka.network:type=SocketServer,name=NetworkProcessorAvgIdlePercent";
  static final String UNDER_REPLICATED_MBEAN = "kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions";
  static final String UNDER_MIN_ISR_MBEAN = "kafka.server:type=ReplicaManager,name=UnderMinIsrPartitionCount";
  static final String OFFLINE_PARTITIONS_MBEAN = "kafka.controller:type=KafkaController,name=OfflinePartitionsCount";

  static final Set<String> TRACKED_METRICS = Set.of(
    "MessagesInPerSec",
    "BytesInPerSec",
    "BytesOutPerSec",
    "BytesRejectedPerSec",
    "FailedFetchRequestsPerSec",
    "FailedProduceRequestsPerSec"
  );

  private static final String[] RATE_ATTRIBUTES = {
    "MeanRate",
    "OneMinuteRate",
    "FiveMinuteRate",
    "FifteenMinuteRate"
  };

  private static final ObjectName QUERY_OBJECT_NAME = createObjectName(BROKER_TOPIC_METRICS_QUERY);
  private static final ObjectName APP_INFO_OBJECT_NAME = createObjectName(APP_INFO_QUERY);
  private static final ObjectName REQUEST_HANDLER_IDLE_OBJECT_NAME = createObjectName(REQUEST_HANDLER_IDLE_MBEAN);
  private static final ObjectName NETWORK_PROCESSOR_IDLE_OBJECT_NAME = createObjectName(NETWORK_PROCESSOR_IDLE_MBEAN);
  private static final ObjectName UNDER_REPLICATED_OBJECT_NAME = createObjectName(UNDER_REPLICATED_MBEAN);
  private static final ObjectName UNDER_MIN_ISR_OBJECT_NAME = createObjectName(UNDER_MIN_ISR_MBEAN);
  private static final ObjectName OFFLINE_PARTITIONS_OBJECT_NAME = createObjectName(OFFLINE_PARTITIONS_MBEAN);

  private final JmxMetricsProperties properties;
  private final ConcurrentHashMap<String, JMXConnector> connectorCache = new ConcurrentHashMap<>();

  public RmiBrokerJmxClient(JmxMetricsProperties properties) {
    this.properties = properties;
  }

  private static ObjectName createObjectName(String pattern) {
    try {
      return new ObjectName(pattern);
    } catch (MalformedObjectNameException e) {
      throw new IllegalStateException("Invalid JMX ObjectName pattern: " + pattern, e);
    }
  }

  @Override
  public BrokerMetricsResult collect(String host, int port) throws IOException {
    if (!properties.isSsl()) {
      BrokerRmiSocketFactory.configureAndInstall(properties);
    }

    final String key = endpointKey(host, port);
    BrokerRmiSocketFactory.setTargetHost(host);
    try {
      JMXConnector connector = connectorCache.get(key);
      boolean reused = connector != null;

      if (connector == null) {
        connector = connect(host, port);
        connectorCache.put(key, connector);
      }

      try {
        return collectFromConnection(connector.getMBeanServerConnection());
      } catch (IOException | RuntimeException ex) {
        evictAndClose(key, connector);
        if (reused) {
          // One immediate reconnect attempt when a cached RMI connection goes stale (e.g. after broker restart)
          LOG.debug("Cached JMX connection to {} failed ({}), retrying once with a fresh connection",
            key, ex.getMessage());
          final JMXConnector fresh = connect(host, port);
          connectorCache.put(key, fresh);
          try {
            return collectFromConnection(fresh.getMBeanServerConnection());
          } catch (IOException | RuntimeException retryEx) {
            evictAndClose(key, fresh);
            throw retryEx;
          }
        }
        throw ex;
      }
    } finally {
      BrokerRmiSocketFactory.clearTargetHost();
    }
  }

  BrokerMetricsResult collectFromConnection(MBeanServerConnection connection) throws IOException {
    final Set<ObjectName> names = connection.queryNames(QUERY_OBJECT_NAME, null);
    final var brokerTotalBuilder = TopicJmxMetrics.builder();
    boolean hasBrokerTotal = false;
    final var perTopicBuilders = new HashMap<String, TopicJmxMetrics.Builder>();

    for (var objectName : names) {
      final String metricName = unquoteIfNeeded(objectName.getKeyProperty("name"));
      if (metricName == null || !TRACKED_METRICS.contains(metricName)) {
        continue;
      }

      final MeterRates rates;
      try {
        rates = readMeterRates(connection, objectName);
      } catch (InstanceNotFoundException e) {
        // Topic MBean may be unregistered concurrently if topic was deleted mid-poll
        LOG.debug("Skipping vanished MBean {}", objectName);
        continue;
      } catch (ReflectionException e) {
        LOG.debug("Skipping unreadable MBean {}: {}", objectName, e.getMessage());
        continue;
      }

      final String rawTopic = objectName.getKeyProperty("topic");
      if (rawTopic == null) {
        brokerTotalBuilder.addMetric(metricName, rates);
        hasBrokerTotal = true;
      } else {
        final String topic = unquoteIfNeeded(rawTopic);
        perTopicBuilders.computeIfAbsent(topic, ignored -> TopicJmxMetrics.builder())
          .addMetric(metricName, rates);
      }
    }

    final var perTopicMetrics = new HashMap<String, TopicJmxMetrics>(perTopicBuilders.size());
    TopicJmxMetrics summedTopics = TopicJmxMetrics.ZERO;
    for (var entry : perTopicBuilders.entrySet()) {
      final var metrics = entry.getValue().build();
      perTopicMetrics.put(entry.getKey(), metrics);
      if (!hasBrokerTotal) {
        summedTopics = summedTopics.plus(metrics);
      }
    }

    final var brokerTotal = hasBrokerTotal ? brokerTotalBuilder.build() : summedTopics;
    final String kafkaVersion = readKafkaVersion(connection);
    final BrokerHealthMetrics healthMetrics = readBrokerHealthMetrics(connection);
    return new BrokerMetricsResult(brokerTotal, perTopicMetrics, kafkaVersion, healthMetrics);
  }

  private static BrokerHealthMetrics readBrokerHealthMetrics(MBeanServerConnection connection) {
    final Double requestHandlerIdle = readDoubleAttribute(connection, REQUEST_HANDLER_IDLE_OBJECT_NAME, "OneMinuteRate", "Value");
    final Double networkProcessorIdle = readDoubleAttribute(connection, NETWORK_PROCESSOR_IDLE_OBJECT_NAME, "Value", "OneMinuteRate");
    final Long underReplicated = readLongAttribute(connection, UNDER_REPLICATED_OBJECT_NAME, "Value");
    final Long underMinIsr = readLongAttribute(connection, UNDER_MIN_ISR_OBJECT_NAME, "Value");
    final Long offlinePartitions = readLongAttribute(connection, OFFLINE_PARTITIONS_OBJECT_NAME, "Value");
    return new BrokerHealthMetrics(
      requestHandlerIdle,
      networkProcessorIdle,
      underReplicated,
      underMinIsr,
      offlinePartitions
    );
  }

  private static Double readDoubleAttribute(MBeanServerConnection connection, ObjectName objectName, String... attributeNames) {
    for (String attrName : attributeNames) {
      try {
        final Object raw = connection.getAttribute(objectName, attrName);
        if (raw instanceof Number number) {
          final double val = number.doubleValue();
          if (Double.isFinite(val)) {
            return val;
          }
        }
      } catch (InstanceNotFoundException e) {
        return null;
      } catch (Exception ex) {
        LOG.debug("Unable to read attribute {} from {}: {}", attrName, objectName, ex.getMessage());
      }
    }
    return null;
  }

  private static Long readLongAttribute(MBeanServerConnection connection, ObjectName objectName, String attributeName) {
    try {
      final Object raw = connection.getAttribute(objectName, attributeName);
      if (raw instanceof Number number) {
        return number.longValue();
      }
    } catch (InstanceNotFoundException e) {
      return null;
    } catch (Exception ex) {
      LOG.debug("Unable to read attribute {} from {}: {}", attributeName, objectName, ex.getMessage());
    }
    return null;
  }

  private static String readKafkaVersion(MBeanServerConnection connection) {
    try {
      final Set<ObjectName> appInfoNames = connection.queryNames(APP_INFO_OBJECT_NAME, null);
      if (appInfoNames == null || appInfoNames.isEmpty()) {
        return null;
      }
      for (var objectName : appInfoNames) {
        try {
          final Object raw = connection.getAttribute(objectName, "Version");
          if (raw != null) {
            final String version = raw.toString().trim();
            if (!version.isEmpty() && !"unknown".equalsIgnoreCase(version)) {
              return version;
            }
          }
        } catch (Exception ex) {
          LOG.debug("Unable to read Version attribute from {}: {}", objectName, ex.getMessage());
        }
      }
    } catch (Exception ex) {
      LOG.debug("Unable to query Kafka app-info MBean for broker version: {}", ex.getMessage());
    }
    return null;
  }

  private static MeterRates readMeterRates(MBeanServerConnection connection, ObjectName objectName)
    throws IOException, InstanceNotFoundException, ReflectionException {
    final var attributes = connection.getAttributes(objectName, RATE_ATTRIBUTES);
    double mean = 0.0;
    double oneMin = 0.0;
    double fiveMin = 0.0;
    double fifteenMin = 0.0;

    for (var attr : attributes.asList()) {
      if (attr == null) {
        continue;
      }
      final double val = toDouble(attr);
      switch (attr.getName()) {
        case "MeanRate" -> mean = val;
        case "OneMinuteRate" -> oneMin = val;
        case "FiveMinuteRate" -> fiveMin = val;
        case "FifteenMinuteRate" -> fifteenMin = val;
        default -> {
          // ignore
        }
      }
    }
    return new MeterRates(mean, oneMin, fiveMin, fifteenMin);
  }

  private static double toDouble(Attribute attr) {
    final Object value = attr.getValue();
    if (value instanceof Number number) {
      return MetricRateFormatter.sanitize(number.doubleValue());
    }
    return 0.0;
  }

  static String unquoteIfNeeded(String value) {
    if (value == null) {
      return null;
    }
    if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
      try {
        return ObjectName.unquote(value);
      } catch (IllegalArgumentException ignored) {
        return value.substring(1, value.length() - 1);
      }
    }
    return value;
  }

  private JMXConnector connect(String host, int port) throws IOException {
    final String formattedHost = formatHostForUrl(host);
    final var serviceUrl = new JMXServiceURL(
      "service:jmx:rmi:///jndi/rmi://" + formattedHost + ":" + port + "/jmxrmi"
    );
    return JMXConnectorFactory.connect(serviceUrl, buildEnvironment());
  }

  private Map<String, Object> buildEnvironment() {
    final var env = new HashMap<String, Object>();
    final int connectTimeoutMs = properties.getConnectTimeoutMs();
    final int readTimeoutMs = properties.getReadTimeoutMs();

    env.put("jmx.remote.x.request.waiting.timeout", String.valueOf(readTimeoutMs));
    env.put("jmx.remote.x.client.connection.check.period", "0");

    if (properties.isSsl()) {
      env.put("com.sun.jndi.rmi.factory.socket", new SslRMIClientSocketFactory());
    } else {
      env.put("com.sun.jndi.rmi.factory.socket", new TimeoutRmiClientSocketFactory(connectTimeoutMs, readTimeoutMs));
    }

    if (properties.getUsername() != null && !properties.getUsername().isBlank()) {
      env.put(JMXConnector.CREDENTIALS, new String[]{
        properties.getUsername(),
        properties.getPassword() != null ? properties.getPassword() : ""
      });
    }
    return env;
  }

  static String formatHostForUrl(String host) {
    if (host == null) {
      return "";
    }
    final String trimmed = host.trim();
    if (trimmed.contains(":") && !trimmed.startsWith("[")) {
      return "[" + trimmed + "]";
    }
    return trimmed;
  }

  static String endpointKey(String host, int port) {
    return formatHostForUrl(host) + ":" + port;
  }

  @Override
  public void closeEndpoint(String host, int port) {
    final String key = endpointKey(host, port);
    final JMXConnector connector = connectorCache.remove(key);
    closeQuietly(connector);
  }

  @Override
  public void evictUnusedEndpoints(Set<String> activeEndpoints) {
    for (var entry : connectorCache.entrySet()) {
      if (!activeEndpoints.contains(entry.getKey())) {
        if (connectorCache.remove(entry.getKey(), entry.getValue())) {
          closeQuietly(entry.getValue());
        }
      }
    }
  }

  private void evictAndClose(String key, JMXConnector connector) {
    connectorCache.remove(key, connector);
    closeQuietly(connector);
  }

  private static void closeQuietly(JMXConnector connector) {
    if (connector != null) {
      try {
        connector.close();
      } catch (IOException ignored) {
        // ignore close errors on already-broken sockets
      }
    }
  }

  @PreDestroy
  public void shutdown() {
    for (var entry : connectorCache.entrySet()) {
      if (connectorCache.remove(entry.getKey(), entry.getValue())) {
        closeQuietly(entry.getValue());
      }
    }
  }
}
