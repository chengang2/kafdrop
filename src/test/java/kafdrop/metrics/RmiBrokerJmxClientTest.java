package kafdrop.metrics;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import javax.management.MBeanServer;
import javax.management.MBeanServerFactory;
import javax.management.ObjectName;
import javax.management.remote.JMXConnectorServer;
import javax.management.remote.JMXConnectorServerFactory;
import javax.management.remote.JMXServiceURL;
import javax.management.remote.rmi.RMIConnectorServer;
import javax.management.remote.rmi.RMIJRMPServerImpl;
import java.net.ServerSocket;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

final class RmiBrokerJmxClientTest {
  private JMXConnectorServer connectorServer;
  private Registry rmiRegistry;
  private MBeanServer mBeanServer;
  private RmiBrokerJmxClient client;

  @AfterEach
  void tearDown() throws Exception {
    if (client != null) {
      client.shutdown();
    }
    if (connectorServer != null) {
      connectorServer.stop();
    }
    if (rmiRegistry != null) {
      UnicastRemoteObject.unexportObject(rmiRegistry, true);
    }
    if (mBeanServer != null) {
      MBeanServerFactory.releaseMBeanServer(mBeanServer);
    }
  }

  @Test
  void collectsBrokerAndPerTopicMetricsOverRealJmxRmi() throws Exception {
    final int port = findFreePort();
    mBeanServer = MBeanServerFactory.createMBeanServer("kafka-test");

    // Broker app-info MBean exposing exact Kafka broker version
    mBeanServer.registerMBean(new TestAppInfo("3.7.0"), new ObjectName("kafka.server:type=app-info,id=1"));

    // Broker health & thread-pool saturation MBeans
    registerMeter(mBeanServer, RmiBrokerJmxClient.REQUEST_HANDLER_IDLE_MBEAN, 0.98, 0.964, 0.97, 0.975);
    mBeanServer.registerMBean(new TestDoubleGauge(0.992), new ObjectName(RmiBrokerJmxClient.NETWORK_PROCESSOR_IDLE_MBEAN));
    mBeanServer.registerMBean(new TestLongGauge(0L), new ObjectName(RmiBrokerJmxClient.UNDER_REPLICATED_MBEAN));
    mBeanServer.registerMBean(new TestLongGauge(0L), new ObjectName(RmiBrokerJmxClient.UNDER_MIN_ISR_MBEAN));
    mBeanServer.registerMBean(new TestLongGauge(0L), new ObjectName(RmiBrokerJmxClient.OFFLINE_PARTITIONS_MBEAN));

    // Broker-wide total MBeans (no topic key)
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec", 5000, 3200, 3100, 3000);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec", 2_000_000, 1_500_000, 1_400_000, 1_300_000);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec", 3_000_000, 1_600_000, 1_500_000, 1_400_000);

    // Per-topic MBeans matching all 6 tracked metrics
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=sample_orders_topic", 3000, 1600, 1600, 1700);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec,topic=sample_orders_topic", 1_400_000, 799_000, 821_000, 858_000);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=BytesOutPerSec,topic=sample_orders_topic", 2_300_000, 811_000, 1_200_000, 1_700_000);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=BytesRejectedPerSec,topic=sample_orders_topic", 1.5, 0.5, 0.25, 0.1);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=FailedFetchRequestsPerSec,topic=sample_orders_topic", 2.0, 1.0, 0.5, 0.2);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=FailedProduceRequestsPerSec,topic=sample_orders_topic", 3.0, 2.0, 1.0, 0.5);

    // Quoted topic name with special characters
    final String quotedName = ObjectName.quote("special:topic=1");
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=" + quotedName, 100, 50, 40, 30);

    // Untracked BrokerTopicMetrics MBean should be ignored
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=TotalProduceRequestsPerSec,topic=ignored_only", 999, 888, 777, 666);

    startJmxServer(port);

    final var props = new JmxMetricsProperties();
    props.setConnectTimeoutMs(3000);
    props.setReadTimeoutMs(3000);
    client = new RmiBrokerJmxClient(props);

    final var result = client.collect("127.0.0.1", port);

    assertEquals("3.7.0", result.getKafkaVersion());
    assertEquals("96.4%", result.getHealthMetrics().getFormattedRequestHandlerIdle());
    assertEquals("99.2%", result.getHealthMetrics().getFormattedNetworkProcessorIdle());
    assertEquals(0L, result.getHealthMetrics().getUnderReplicatedPartitions());
    assertEquals(0L, result.getHealthMetrics().getUnderMinIsrPartitions());
    assertEquals(0L, result.getHealthMetrics().getOfflinePartitionsCount());
    assertEquals(3200.0, result.getBrokerTotalMetrics().getMessagesInPerSec().getOneMinuteRate());
    assertEquals(1_500_000.0, result.getBrokerTotalMetrics().getBytesInPerSec().getOneMinuteRate());

    final var sampleMetrics = result.getPerTopicMetrics().get("sample_orders_topic");
    assertNotNull(sampleMetrics);
    assertEquals("3k", sampleMetrics.getMessagesInPerSec().getFormattedMeanRate());
    assertEquals("1.6k", sampleMetrics.getMessagesInPerSec().getFormattedOneMinuteRate());
    assertEquals("1.6k", sampleMetrics.getMessagesInPerSec().getFormattedFiveMinuteRate());
    assertEquals("1.7k", sampleMetrics.getMessagesInPerSec().getFormattedFifteenMinuteRate());
    assertEquals("1.4m", sampleMetrics.getBytesInPerSec().getFormattedMeanRate());
    assertEquals("799k", sampleMetrics.getBytesInPerSec().getFormattedOneMinuteRate());
    assertEquals("821k", sampleMetrics.getBytesInPerSec().getFormattedFiveMinuteRate());
    assertEquals("858k", sampleMetrics.getBytesInPerSec().getFormattedFifteenMinuteRate());
    assertEquals("2.3m", sampleMetrics.getBytesOutPerSec().getFormattedMeanRate());
    assertEquals("811k", sampleMetrics.getBytesOutPerSec().getFormattedOneMinuteRate());
    assertEquals("1.2m", sampleMetrics.getBytesOutPerSec().getFormattedFiveMinuteRate());
    assertEquals("1.7m", sampleMetrics.getBytesOutPerSec().getFormattedFifteenMinuteRate());
    assertEquals(0.5, sampleMetrics.getBytesRejectedPerSec().getOneMinuteRate());
    assertEquals(1.0, sampleMetrics.getFailedFetchRequestsPerSec().getOneMinuteRate());
    assertEquals(2.0, sampleMetrics.getFailedProduceRequestsPerSec().getOneMinuteRate());

    final var specialMetrics = result.getPerTopicMetrics().get("special:topic=1");
    assertNotNull(specialMetrics);
    assertEquals(50.0, specialMetrics.getMessagesInPerSec().getOneMinuteRate());

    assertFalse(result.getPerTopicMetrics().containsKey("ignored_only"));

    // Verify connection reuse on second collect, and automatic reconnect after server restart
    final var secondResult = client.collect("127.0.0.1", port);
    assertEquals(1600.0, secondResult.getPerTopicMetrics().get("sample_orders_topic").getMessagesInPerSec().getOneMinuteRate());

    connectorServer.stop();
    connectorServer = null;
    startJmxConnectorOnly(port);

    final var afterRestart = client.collect("127.0.0.1", port);
    assertEquals(1600.0, afterRestart.getPerTopicMetrics().get("sample_orders_topic").getMessagesInPerSec().getOneMinuteRate());
  }

  @Test
  void fallsBackToSummingTopicMetricsWhenBrokerTotalsMissing() throws Exception {
    mBeanServer = MBeanServerFactory.createMBeanServer("kafka-fallback-test");
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=topic-a", 10, 20, 30, 40);
    registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=topic-b", 5, 15, 25, 35);

    client = new RmiBrokerJmxClient(new JmxMetricsProperties());
    final var result = client.collectFromConnection(mBeanServer);

    assertEquals(15.0, result.getBrokerTotalMetrics().getMessagesInPerSec().getMeanRate());
    assertEquals(35.0, result.getBrokerTotalMetrics().getMessagesInPerSec().getOneMinuteRate());
    assertEquals(55.0, result.getBrokerTotalMetrics().getMessagesInPerSec().getFiveMinuteRate());
    assertEquals(75.0, result.getBrokerTotalMetrics().getMessagesInPerSec().getFifteenMinuteRate());
  }

  @Test
  void redirectsUnreachableRmiStubHostBackToBrokerHost() throws Exception {
    final var factory = BrokerRmiSocketFactory.getInstance();
    factory.configureForTest(2000, 2000, true);

    try {
      BrokerRmiSocketFactory.setTargetHost("10.0.0.10");
      assertEquals("10.0.0.10", factory.resolveTargetHost("203.0.113.10", 9999));
      assertEquals("10.0.0.10", factory.resolveTargetHost("10.0.0.10", 9999));

      // Loopback stub host is redirected on caller thread, but not cached cross-thread
      assertEquals("10.0.0.10", factory.resolveTargetHost("127.0.0.1", 9999));
    } finally {
      BrokerRmiSocketFactory.clearTargetHost();
    }

    // Background RMI DGC thread (no ThreadLocal) still resolves unique EIP -> VPC IP
    assertEquals("10.0.0.10", factory.resolveTargetHost("203.0.113.10", 9999));
    assertEquals("127.0.0.1", factory.resolveTargetHost("127.0.0.1", 9999));

    // When override is disabled, stub host is preserved as-is
    factory.configureForTest(2000, 2000, false);
    try {
      BrokerRmiSocketFactory.setTargetHost("10.0.0.10");
      assertEquals("203.0.113.10", factory.resolveTargetHost("203.0.113.10", 9999));
    } finally {
      BrokerRmiSocketFactory.clearTargetHost();
    }
  }

  @Test
  void scrapesSuccessfullyWhenBrokerAdvertisesUnreachableRmiServerHostname() throws Exception {
    final String previousHostname = System.getProperty("java.rmi.server.hostname");
    System.setProperty("java.rmi.server.hostname", "198.51.100.1");
    try {
      final int port = findFreePort();
      mBeanServer = MBeanServerFactory.createMBeanServer("kafka-eip-redirect-test");
      registerMeter(mBeanServer, "kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=vpc_topic", 500, 250, 200, 150);

      rmiRegistry = LocateRegistry.createRegistry(port);
      final var rmiServer = new RMIJRMPServerImpl(port, null, null, null);
      connectorServer = new RMIConnectorServer(
        new JMXServiceURL("service:jmx:rmi://127.0.0.1:" + port),
        null,
        rmiServer,
        mBeanServer
      );
      connectorServer.start();
      rmiRegistry.rebind("jmxrmi", rmiServer.toStub());

      final var props = new JmxMetricsProperties();
      props.setConnectTimeoutMs(2000);
      props.setReadTimeoutMs(2000);
      props.setOverrideRmiHost(true);
      client = new RmiBrokerJmxClient(props);

      final var result = client.collect("127.0.0.1", port);
      final var topicMetrics = result.getPerTopicMetrics().get("vpc_topic");
      assertNotNull(topicMetrics);
      assertEquals(250.0, topicMetrics.getMessagesInPerSec().getOneMinuteRate());
    } finally {
      if (previousHostname == null) {
        System.clearProperty("java.rmi.server.hostname");
      } else {
        System.setProperty("java.rmi.server.hostname", previousHostname);
      }
    }
  }

  private void startJmxServer(int port) throws Exception {
    rmiRegistry = LocateRegistry.createRegistry(port);
    startJmxConnectorOnly(port);
  }

  private void startJmxConnectorOnly(int port) throws Exception {
    final var url = new JMXServiceURL("service:jmx:rmi:///jndi/rmi://127.0.0.1:" + port + "/jmxrmi");
    connectorServer = JMXConnectorServerFactory.newJMXConnectorServer(url, null, mBeanServer);
    connectorServer.start();
  }

  private static int findFreePort() throws Exception {
    try (var socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private static void registerMeter(MBeanServer server, String objectName,
                                    double mean, double oneMin, double fiveMin, double fifteenMin) throws Exception {
    server.registerMBean(new TestMeter(mean, oneMin, fiveMin, fifteenMin), new ObjectName(objectName));
  }

  public interface TestMeterMBean {
    double getMeanRate();

    double getOneMinuteRate();

    double getFiveMinuteRate();

    double getFifteenMinuteRate();
  }

  public static final class TestMeter implements TestMeterMBean {
    private final double meanRate;
    private final double oneMinuteRate;
    private final double fiveMinuteRate;
    private final double fifteenMinuteRate;

    TestMeter(double meanRate, double oneMinuteRate, double fiveMinuteRate, double fifteenMinuteRate) {
      this.meanRate = meanRate;
      this.oneMinuteRate = oneMinuteRate;
      this.fiveMinuteRate = fiveMinuteRate;
      this.fifteenMinuteRate = fifteenMinuteRate;
    }

    @Override
    public double getMeanRate() {
      return meanRate;
    }

    @Override
    public double getOneMinuteRate() {
      return oneMinuteRate;
    }

    @Override
    public double getFiveMinuteRate() {
      return fiveMinuteRate;
    }

    @Override
    public double getFifteenMinuteRate() {
      return fifteenMinuteRate;
    }
  }

  public interface TestAppInfoMBean {
    String getVersion();
  }

  public static final class TestAppInfo implements TestAppInfoMBean {
    private final String version;

    TestAppInfo(String version) {
      this.version = version;
    }

    @Override
    public String getVersion() {
      return version;
    }
  }

  public interface TestDoubleGaugeMBean {
    double getValue();
  }

  public static final class TestDoubleGauge implements TestDoubleGaugeMBean {
    private final double value;

    TestDoubleGauge(double value) {
      this.value = value;
    }

    @Override
    public double getValue() {
      return value;
    }
  }

  public interface TestLongGaugeMBean {
    long getValue();
  }

  public static final class TestLongGauge implements TestLongGaugeMBean {
    private final long value;

    TestLongGauge(long value) {
      this.value = value;
    }

    @Override
    public long getValue() {
      return value;
    }
  }
}
