package kafdrop.metrics;

import freemarker.template.TemplateExceptionHandler;
import kafdrop.config.KafkaConfiguration;
import kafdrop.config.MessageFormatConfiguration;
import kafdrop.controller.BrokerController;
import kafdrop.controller.ClusterController;
import kafdrop.controller.TopicController;
import kafdrop.model.BrokerVO;
import kafdrop.model.ClusterSummaryVO;
import kafdrop.model.TopicPartitionVO;
import kafdrop.model.TopicVO;
import kafdrop.service.BuildInfo;
import kafdrop.service.KafkaMonitor;
import kafdrop.util.MessageFormat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.servlet.view.AbstractUrlBasedView;
import org.springframework.web.servlet.view.freemarker.FreeMarkerConfigurer;
import org.springframework.web.servlet.view.freemarker.FreeMarkerView;
import org.springframework.web.servlet.view.freemarker.FreeMarkerViewResolver;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

final class JmxMetricsViewRenderingTest {
  private TopicJmxMetricsService metricsService;
  private MockMvc mockMvc;

  @BeforeEach
  void setUp() throws Exception {
    final var kafkaMonitor = mock(KafkaMonitor.class);
    metricsService = mock(TopicJmxMetricsService.class);
    final var properties = new JmxMetricsProperties();
    properties.setDefaultSortByMessageRate(true);

    final var kafkaConfig = new KafkaConfiguration();
    kafkaConfig.setBrokerConnect("broker1:9092,broker2:9092");

    @SuppressWarnings("unchecked")
    final ObjectProvider<BuildInfo> buildInfoProvider = mock(ObjectProvider.class);
    when(buildInfoProvider.stream()).thenReturn(Stream.empty());

    final var clusterController = new ClusterController(kafkaConfig, kafkaMonitor, buildInfoProvider, true);
    final var brokerController = new BrokerController(kafkaMonitor);
    final var formatProps = new MessageFormatConfiguration.MessageFormatProperties();
    formatProps.setFormat(MessageFormat.DEFAULT);
    formatProps.setKeyFormat(MessageFormat.DEFAULT);
    final var topicController = new TopicController(kafkaMonitor, true, true, formatProps);
    final var metricsRestController = new TopicJmxMetricsController(metricsService);
    final var advice = new JmxMetricsControllerAdvice(metricsService, properties);

    final var topic = buildSampleTopic("sample_orders_topic", 2);
    final var idleTopic = buildSampleTopic("idle_topic", 1);
    final var summary = new ClusterSummaryVO();
    summary.setTopicCount(2);
    summary.setPartitionCount(2);
    summary.setPreferredReplicaPercent(1.0);
    summary.setUnderReplicatedCount(0);

    final var broker1 = new BrokerVO(1, "10.0.0.1", 9092, null, false);
    when(kafkaMonitor.getBrokers()).thenReturn(List.of(broker1));
    when(kafkaMonitor.getBroker(1)).thenReturn(Optional.of(broker1));
    when(kafkaMonitor.getTopics()).thenReturn(List.of(idleTopic, topic));
    when(kafkaMonitor.getClusterSummary(any())).thenReturn(summary);
    when(kafkaMonitor.getTopic("sample_orders_topic")).thenReturn(Optional.of(topic));
    when(kafkaMonitor.getConsumersByTopics(any())).thenReturn(List.of());

    final var configurer = new FreeMarkerConfigurer();
    configurer.setTemplateLoaderPath("classpath:/templates/");
    configurer.setDefaultEncoding("UTF-8");
    configurer.afterPropertiesSet();
    final var fmConfig = configurer.getConfiguration();
    fmConfig.setTemplateExceptionHandler(TemplateExceptionHandler.RETHROW_HANDLER);

    final var viewResolver = new FreeMarkerViewResolver("", ".ftlh") {
      @Override
      protected AbstractUrlBasedView instantiateView() {
        final var view = new FreeMarkerView();
        view.setConfiguration(fmConfig);
        return view;
      }
    };
    viewResolver.setExposeSpringMacroHelpers(true);

    mockMvc = MockMvcBuilders
      .standaloneSetup(clusterController, brokerController, topicController, metricsRestController)
      .setControllerAdvice(advice)
      .setViewResolvers(viewResolver)
      .build();
  }

  @Test
  void hidesJmxColumnsAndCardWhenDisabled() throws Exception {
    when(metricsService.getSnapshot()).thenReturn(ClusterJmxMetricsSnapshot.disabled());

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(overviewHtml)
      .contains("sample_orders_topic")
      .contains("Replicas")
      .contains("text-warning font-weight-bold\" data-sort-value=\"1\"")
      .contains("topic-numeric\" data-sort-value=\"2\">2</td>")
      .doesNotContain("Producer Message/Sec")
      .doesNotContain("data-default-sort-col");

    final String detailHtml = mockMvc.perform(get("/topic/sample_orders_topic"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(detailHtml)
      .contains("Topic: sample_orders_topic")
      .doesNotContain("id=\"topic-metrics\"");

    final String brokerHtml = mockMvc.perform(get("/broker/1"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(brokerHtml)
      .contains("Broker ID: 1")
      .doesNotContain("id=\"broker-metrics\"")
      .doesNotContain("JMX Port");
  }

  @Test
  void rendersOverviewRatesTopicMetricsCardAndJsonWhenEnabled() throws Exception {
    final var sampleMetrics = TopicJmxMetrics.builder()
      .addMetric("MessagesInPerSec", new MeterRates(3000, 1683.19, 1600, 1700))
      .addMetric("BytesInPerSec", new MeterRates(1_400_000, 799_000, 821_000, 858_000))
      .addMetric("BytesOutPerSec", new MeterRates(2_300_000, 811_000, 1_200_000, 1_700_000))
      .addMetric("BytesRejectedPerSec", MeterRates.ZERO)
      .addMetric("FailedFetchRequestsPerSec", MeterRates.ZERO)
      .addMetric("FailedProduceRequestsPerSec", MeterRates.ZERO)
      .build();

    final var brokerHealth = new BrokerHealthMetrics(0.964, 0.245, 0L, 0L, 0L);
    final var snapshot = new ClusterJmxMetricsSnapshot(
      true,
      Instant.parse("2026-11-30T12:00:00Z"),
      sampleMetrics,
      Map.of("sample_orders_topic", sampleMetrics),
      Map.of(1, sampleMetrics),
      Map.of(1, brokerHealth),
      Map.of(1, 1536L * 1024L * 1024L),
      Map.of("sample_orders_topic", 512L * 1024L * 1024L, "idle_topic", 0L),
      Map.of("sample_orders_topic", Map.of(0, 512L * 1024L * 1024L)),
      Map.of(1, "3.7.0"),
      List.of(BrokerJmxStatus.reachable(1, "10.0.0.1", 9999)),
      null
    );
    when(metricsService.getSnapshot()).thenReturn(snapshot);

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(overviewHtml)
      .contains("/css/cluster-overview.css")
      .contains("id=\"brokers-table\"")
      .contains("Partitions (%)")
      .contains("JMX Port")
      .contains("Messages In/Sec")
      .contains("Size")
      .contains("9999")
      .contains("1.5 GB")
      .contains("512 MB")
      .contains("0 B")
      .contains("topic-size-cell\" data-sort-value=\"536870912\"")
      .contains("Producer Message/Sec")
      .contains("Bytes In/Sec")
      .contains("Bytes Out/Sec")
      .contains("Replicas")
      .contains("text-warning font-weight-bold\" data-sort-value=\"1\"")
      .contains("data-default-sort-col=\"7\"")
      .contains("1683.19")
      .contains("799k")
      .contains("811k")
      .contains("1/1 brokers reachable");

    final int topicsTableStart = overviewHtml.indexOf("id=\"topics-table\"");
    assertThat(topicsTableStart).isGreaterThan(0);
    final String topicsSection = overviewHtml.substring(topicsTableStart);
    assertThat(topicsSection.indexOf("Size")).isLessThan(topicsSection.indexOf("Producer Message/Sec"));

    final String brokerHtml = mockMvc.perform(get("/broker/1"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(brokerHtml)
      .contains("id=\"broker-metrics\"")
      .contains("id=\"broker-health-table\"")
      .contains("Request handler idle (1 min)")
      .contains("96.4%")
      .contains("Network processor idle")
      .contains("text-warning\">24.5%</td>")
      .contains("Under-replicated partitions")
      .contains("Under min-ISR partitions")
      .contains("Offline partitions")
      .contains("JMX Port")
      .contains("9999")
      .contains("Log size")
      .contains("1.5 GB")
      .contains("Messages in /sec")
      .contains("Bytes in /sec")
      .contains("Bytes out /sec")
      .contains("Bytes rejected /sec")
      .contains("Failed fetch request /sec")
      .contains("Failed produce request /sec")
      .contains("3k")
      .contains("1.4m")
      .contains("2.3m");

    final String detailHtml = mockMvc.perform(get("/topic/sample_orders_topic"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(detailHtml)
      .contains("id=\"topic-metrics\"")
      .contains("id=\"topic-broker-distribution-table\"")
      .contains("Partitions by Broker")
      .contains("Broker 1")
      .contains("Broker 2")
      .contains("Log<br>Size")
      .contains("Log size")
      .contains("512 MB")
      .contains("Messages in /sec")
      .contains("Bytes in /sec")
      .contains("Bytes out /sec")
      .contains("Bytes rejected /sec")
      .contains("Failed fetch request /sec")
      .contains("Failed produce request /sec")
      .contains("3k")
      .contains("1.7k")
      .contains("1.4m")
      .contains("2.3m");

    mockMvc.perform(get("/metrics/topics"))
      .andExpect(status().isOk())
      .andExpect(jsonPath("$.enabled").value(true))
      .andExpect(jsonPath("$.reachableBrokerCount").value(1))
      .andExpect(jsonPath("$.topicMetrics.sample_orders_topic.messagesInPerSec.oneMinuteRate").value(1683.19))
      .andExpect(jsonPath("$.brokerLogSizes.1").value(1536L * 1024L * 1024L))
      .andExpect(jsonPath("$.topicLogSizes.sample_orders_topic").value(512L * 1024L * 1024L));

    mockMvc.perform(get("/metrics/topics/sample_orders_topic"))
      .andExpect(status().isOk())
      .andExpect(jsonPath("$.bytesInPerSec.formattedOneMinuteRate").value("799k"));

    mockMvc.perform(get("/metrics/brokers/1"))
      .andExpect(status().isOk())
      .andExpect(jsonPath("$.bytesOutPerSec.formattedOneMinuteRate").value("811k"));
  }

  @Test
  void rendersGracefulWarningWhenJmxBrokersUnreachable() throws Exception {
    final var snapshot = new ClusterJmxMetricsSnapshot(
      true,
      Instant.parse("2026-11-30T12:00:00Z"),
      TopicJmxMetrics.ZERO,
      Map.of(),
      List.of(BrokerJmxStatus.unreachable(1, "10.0.0.1", 9999, "ConnectException: Connection refused")),
      null
    );
    when(metricsService.getSnapshot()).thenReturn(snapshot);

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(overviewHtml).contains("0/1 brokers reachable");

    final String detailHtml = mockMvc.perform(get("/topic/sample_orders_topic"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(detailHtml)
      .contains("Unable to collect JMX metrics from any broker")
      .contains("10.0.0.1:9999");

    final String brokerHtml = mockMvc.perform(get("/broker/1"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(brokerHtml)
      .contains("Unable to collect JMX metrics from broker 1")
      .contains("10.0.0.1:9999");
  }

  @Test
  void topicCreatePageWorksWithoutTopicPathVariable() throws Exception {
    when(metricsService.getSnapshot()).thenReturn(ClusterJmxMetricsSnapshot.disabled());

    mockMvc.perform(get("/topic/create"))
      .andExpect(status().isOk());
  }

  private static TopicVO buildSampleTopic(String name, int replicationFactor) {
    final var topic = new TopicVO(name);
    final var partition = new TopicPartitionVO(0);
    for (int i = 1; i <= replicationFactor; i++) {
      partition.addReplica(new TopicPartitionVO.PartitionReplica(i, true, i == 1, false));
    }
    partition.setFirstOffset(0);
    partition.setSize(100);
    topic.setPartitions(Map.of(0, partition));
    return topic;
  }
}
