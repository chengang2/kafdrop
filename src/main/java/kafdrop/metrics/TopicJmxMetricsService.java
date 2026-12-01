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

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import kafdrop.model.BrokerVO;
import kafdrop.service.KafkaMonitor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Background scheduler that discovers Kafka brokers via {@link KafkaMonitor#getBrokers()},
 * concurrently scrapes {@code BrokerTopicMetrics} over JMX, aggregates per-topic rates across
 * all reachable brokers, and publishes immutable snapshots for zero-latency UI reads.
 */
@Service
public class TopicJmxMetricsService {
  private static final Logger LOG = LoggerFactory.getLogger(TopicJmxMetricsService.class);
  private static final long INITIAL_POLL_DELAY_MS = 1_000L;

  private final KafkaMonitor kafkaMonitor;
  private final BrokerJmxClient brokerJmxClient;
  private final BrokerDiskSizeSource diskSizeSource;
  private final JmxMetricsProperties properties;
  private final Clock clock;

  private final AtomicReference<ClusterJmxMetricsSnapshot> snapshotRef;
  private final Set<String> failedEndpoints = ConcurrentHashMap.newKeySet();

  private ScheduledExecutorService scheduler;
  private ExecutorService workerPool;

  @Autowired
  public TopicJmxMetricsService(KafkaMonitor kafkaMonitor,
                                BrokerJmxClient brokerJmxClient,
                                BrokerDiskSizeSource diskSizeSource,
                                JmxMetricsProperties properties) {
    this(kafkaMonitor, brokerJmxClient, diskSizeSource, properties, Clock.systemDefaultZone());
  }

  TopicJmxMetricsService(KafkaMonitor kafkaMonitor,
                         BrokerJmxClient brokerJmxClient,
                         JmxMetricsProperties properties,
                         Clock clock) {
    this(kafkaMonitor, brokerJmxClient, ignored -> Map.of(), properties, clock);
  }

  TopicJmxMetricsService(KafkaMonitor kafkaMonitor,
                         BrokerJmxClient brokerJmxClient,
                         BrokerDiskSizeSource diskSizeSource,
                         JmxMetricsProperties properties,
                         Clock clock) {
    this.kafkaMonitor = kafkaMonitor;
    this.brokerJmxClient = brokerJmxClient;
    this.diskSizeSource = diskSizeSource;
    this.properties = properties;
    this.clock = clock;
    this.snapshotRef = new AtomicReference<>(
      properties.isEffectiveEnabled() ? ClusterJmxMetricsSnapshot.pending() : ClusterJmxMetricsSnapshot.disabled()
    );
  }

  @PostConstruct
  public void start() {
    if (!properties.isEffectiveEnabled()) {
      LOG.info("Broker JMX metrics collection is disabled (configure --jmx.port=<port> or JMX_PORT to enable)");
      return;
    }

    final int concurrency = properties.getMaxConcurrency();
    final var workerCounter = new AtomicInteger(1);
    this.workerPool = Executors.newFixedThreadPool(concurrency, r -> {
      final var thread = new Thread(r, "kafdrop-jmx-worker-" + workerCounter.getAndIncrement());
      thread.setDaemon(true);
      return thread;
    });

    this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
      final var thread = new Thread(r, "kafdrop-jmx-poller");
      thread.setDaemon(true);
      return thread;
    });

    LOG.info("Starting broker JMX metrics poller (port={}, interval={}ms, connectTimeout={}ms, readTimeout={}ms, scrapeTimeout={}ms, overrideRmiHost={})",
      properties.getPort(),
      properties.getPollIntervalMs(),
      properties.getConnectTimeoutMs(),
      properties.getReadTimeoutMs(),
      properties.getScrapeTimeoutMs(),
      properties.isOverrideRmiHost());

    scheduler.scheduleWithFixedDelay(
      this::safePollOnce,
      INITIAL_POLL_DELAY_MS,
      properties.getPollIntervalMs(),
      TimeUnit.MILLISECONDS
    );
  }

  public boolean isEnabled() {
    return properties.isEffectiveEnabled();
  }

  public ClusterJmxMetricsSnapshot getSnapshot() {
    return snapshotRef.get();
  }

  private void safePollOnce() {
    try {
      pollOnce();
    } catch (Throwable t) {
      LOG.warn("Unexpected error during JMX metrics poll cycle: {}", t.getMessage());
      LOG.debug("Unexpected JMX poll cycle stack trace", t);
    }
  }

  /**
   * Executes one full cluster JMX scrape cycle and atomically publishes the new snapshot.
   */
  public ClusterJmxMetricsSnapshot pollOnce() {
    if (!properties.isEffectiveEnabled()) {
      final var disabled = ClusterJmxMetricsSnapshot.disabled();
      snapshotRef.set(disabled);
      return disabled;
    }

    final List<BrokerVO> brokers;
    try {
      brokers = new ArrayList<>(kafkaMonitor.getBrokers());
      brokers.sort(Comparator.comparingInt(BrokerVO::getId));
    } catch (Exception ex) {
      LOG.warn("Unable to discover Kafka brokers for JMX metrics collection: {}", ex.getMessage());
      final var errorSnapshot = new ClusterJmxMetricsSnapshot(
        true,
        Instant.now(clock),
        TopicJmxMetrics.ZERO,
        Map.of(),
        List.of(),
        "Failed to discover brokers: " + conciseMessage(ex)
      );
      snapshotRef.set(errorSnapshot);
      return errorSnapshot;
    }

    if (brokers.isEmpty()) {
      brokerJmxClient.evictUnusedEndpoints(Set.of());
      final var emptySnapshot = new ClusterJmxMetricsSnapshot(
        true,
        Instant.now(clock),
        TopicJmxMetrics.ZERO,
        Map.of(),
        List.of(),
        "No Kafka brokers discovered"
      );
      snapshotRef.set(emptySnapshot);
      return emptySnapshot;
    }

    final var activeEndpoints = new HashSet<String>();
    final var brokerTargets = new ArrayList<BrokerTarget>(brokers.size());
    for (var broker : brokers) {
      final String host = properties.resolveHost(broker.getId(), broker.getHost());
      final Integer jmxPort = properties.resolvePort(broker.getId());
      brokerTargets.add(new BrokerTarget(broker.getId(), host, jmxPort));
      if (host != null && !host.isBlank() && jmxPort != null && jmxPort > 0) {
        activeEndpoints.add(RmiBrokerJmxClient.endpointKey(host, jmxPort));
      }
    }
    brokerJmxClient.evictUnusedEndpoints(activeEndpoints);

    final List<BrokerScrapeOutcome> outcomes = scrapeBrokers(brokerTargets);
    final List<Integer> brokerIds = brokers.stream().map(BrokerVO::getId).toList();
    final BrokerDiskSizeSource.LogDirSizes logDirSizes = diskSizeSource.collectLogSizes(brokerIds);

    TopicJmxMetrics clusterTotal = TopicJmxMetrics.ZERO;
    final var aggregatedTopics = new HashMap<String, TopicJmxMetrics>();
    final var perBrokerMetrics = new HashMap<Integer, TopicJmxMetrics>(outcomes.size());
    final var perBrokerHealth = new HashMap<Integer, BrokerHealthMetrics>(outcomes.size());
    final var perBrokerVersions = new HashMap<Integer, String>(outcomes.size());
    final var statuses = new ArrayList<BrokerJmxStatus>(outcomes.size());

    for (var outcome : outcomes) {
      statuses.add(outcome.status);
      if (outcome.result != null) {
        final var brokerTotal = outcome.result.getBrokerTotalMetrics();
        perBrokerMetrics.put(outcome.status.getBrokerId(), brokerTotal);
        if (outcome.result.getHealthMetrics() != null && outcome.result.getHealthMetrics().isAvailable()) {
          perBrokerHealth.put(outcome.status.getBrokerId(), outcome.result.getHealthMetrics());
        }
        if (outcome.result.getKafkaVersion() != null) {
          perBrokerVersions.put(outcome.status.getBrokerId(), outcome.result.getKafkaVersion());
        }
        clusterTotal = clusterTotal.plus(brokerTotal);
        for (var entry : outcome.result.getPerTopicMetrics().entrySet()) {
          aggregatedTopics.merge(entry.getKey(), entry.getValue(), TopicJmxMetrics::plus);
        }
      }
    }

    final var snapshot = new ClusterJmxMetricsSnapshot(
      true,
      Instant.now(clock),
      clusterTotal,
      aggregatedTopics,
      perBrokerMetrics,
      perBrokerHealth,
      logDirSizes.getBrokerLogSizes(),
      logDirSizes.getTopicLogSizes(),
      logDirSizes.getTopicPartitionLogSizes(),
      perBrokerVersions,
      statuses,
      null
    );
    snapshotRef.set(snapshot);
    return snapshot;
  }

  private List<BrokerScrapeOutcome> scrapeBrokers(List<BrokerTarget> targets) {
    final ExecutorService executor = workerPool;
    if (executor == null || targets.size() <= 1) {
      final var results = new ArrayList<BrokerScrapeOutcome>(targets.size());
      for (var target : targets) {
        results.add(scrapeSingleBroker(target));
      }
      return results;
    }

    final long perBrokerTimeoutMs = properties.getScrapeTimeoutMs();

    final var futures = new ArrayList<Future<BrokerScrapeOutcome>>(targets.size());
    for (var target : targets) {
      final Callable<BrokerScrapeOutcome> task = () -> scrapeSingleBroker(target);
      futures.add(executor.submit(task));
    }

    final var outcomes = new ArrayList<BrokerScrapeOutcome>(targets.size());
    final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(perBrokerTimeoutMs);

    for (int i = 0; i < targets.size(); i++) {
      final var target = targets.get(i);
      final var future = futures.get(i);
      final long remainingMs = Math.max(100L, TimeUnit.NANOSECONDS.toMillis(deadlineNanos - System.nanoTime()));
      try {
        outcomes.add(future.get(remainingMs, TimeUnit.MILLISECONDS));
      } catch (TimeoutException e) {
        future.cancel(true);
        if (target.host != null && target.jmxPort != null) {
          brokerJmxClient.closeEndpoint(target.host, target.jmxPort);
        }
        final String msg = "JMX scrape timed out after " + perBrokerTimeoutMs + "ms";
        logFailure(target, msg, e);
        outcomes.add(new BrokerScrapeOutcome(
          BrokerJmxStatus.unreachable(target.brokerId, target.host, target.jmxPort, msg),
          null
        ));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        future.cancel(true);
        outcomes.add(new BrokerScrapeOutcome(
          BrokerJmxStatus.unreachable(target.brokerId, target.host, target.jmxPort, "Interrupted"),
          null
        ));
      } catch (ExecutionException e) {
        final Throwable cause = e.getCause() != null ? e.getCause() : e;
        final String msg = conciseMessage(cause);
        logFailure(target, msg, cause);
        outcomes.add(new BrokerScrapeOutcome(
          BrokerJmxStatus.unreachable(target.brokerId, target.host, target.jmxPort, msg),
          null
        ));
      }
    }
    return outcomes;
  }

  private BrokerScrapeOutcome scrapeSingleBroker(BrokerTarget target) {
    if (target.host == null || target.host.isBlank()) {
      final String msg = "Broker host is empty";
      logFailure(target, msg, null);
      return new BrokerScrapeOutcome(
        BrokerJmxStatus.unreachable(target.brokerId, target.host, target.jmxPort, msg),
        null
      );
    }
    if (target.jmxPort == null || target.jmxPort <= 0) {
      final String msg = "No JMX port configured (set --jmx.port or jmx.broker-ports." + target.brokerId + ")";
      logFailure(target, msg, null);
      return new BrokerScrapeOutcome(
        BrokerJmxStatus.unreachable(target.brokerId, target.host, target.jmxPort, msg),
        null
      );
    }

    try {
      final var result = brokerJmxClient.collect(target.host, target.jmxPort);
      final String endpoint = RmiBrokerJmxClient.endpointKey(target.host, target.jmxPort);
      if (failedEndpoints.remove(endpoint)) {
        LOG.info("Recovered JMX connection to broker {} ({})", target.brokerId, endpoint);
      }
      return new BrokerScrapeOutcome(
        BrokerJmxStatus.reachable(target.brokerId, target.host, target.jmxPort),
        result
      );
    } catch (Exception ex) {
      final String msg = conciseMessage(ex);
      logFailure(target, msg, ex);
      return new BrokerScrapeOutcome(
        BrokerJmxStatus.unreachable(target.brokerId, target.host, target.jmxPort, msg),
        null
      );
    }
  }

  private void logFailure(BrokerTarget target, String msg, Throwable cause) {
    final String endpoint = target.brokerId + "@" + target.host + ":" + target.jmxPort;
    final String key = (target.host != null && target.jmxPort != null)
      ? RmiBrokerJmxClient.endpointKey(target.host, target.jmxPort)
      : endpoint;
    if (failedEndpoints.add(key)) {
      LOG.warn("Failed to scrape JMX metrics from broker {} ({}): {}", target.brokerId, endpoint, msg);
    } else {
      LOG.debug("Broker {} ({}) JMX still unreachable: {}", target.brokerId, endpoint, msg);
    }
    if (cause != null) {
      LOG.debug("JMX scrape failure detail for broker {}", target.brokerId, cause);
    }
  }

  private static String conciseMessage(Throwable throwable) {
    Throwable root = throwable;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    final String msg = root.getMessage();
    if (msg != null && !msg.isBlank()) {
      return root.getClass().getSimpleName() + ": " + msg;
    }
    return root.getClass().getSimpleName();
  }

  @PreDestroy
  public void shutdown() {
    if (scheduler != null) {
      scheduler.shutdownNow();
    }
    if (workerPool != null) {
      workerPool.shutdownNow();
    }
  }

  private record BrokerTarget(int brokerId, String host, Integer jmxPort) {
  }

  private record BrokerScrapeOutcome(BrokerJmxStatus status, BrokerJmxClient.BrokerMetricsResult result) {
  }
}
