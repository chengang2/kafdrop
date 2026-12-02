package kafdrop.kraft;

import freemarker.template.TemplateExceptionHandler;
import kafdrop.config.KafkaConfiguration;
import kafdrop.controller.BrokerController;
import kafdrop.controller.ClusterController;
import kafdrop.model.BrokerVO;
import kafdrop.model.ClusterSummaryVO;
import kafdrop.service.BuildInfo;
import kafdrop.service.KafkaMonitor;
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
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

final class KRaftQuorumViewRenderingTest {
  private KRaftQuorumService quorumService;
  private MockMvc mockMvc;

  @BeforeEach
  void setUp() throws Exception {
    final var kafkaMonitor = mock(KafkaMonitor.class);
    quorumService = mock(KRaftQuorumService.class);

    final var kafkaConfig = new KafkaConfiguration();
    kafkaConfig.setBrokerConnect("broker1:9092,broker2:9092");

    @SuppressWarnings("unchecked")
    final ObjectProvider<BuildInfo> buildInfoProvider = mock(ObjectProvider.class);
    when(buildInfoProvider.stream()).thenReturn(Stream.empty());

    // Simulate DescribeCluster randomly marking broker 2 as controller
    final var broker1 = new BrokerVO(1, "10.0.0.1", 9092, null, false);
    final var broker2 = new BrokerVO(2, "10.0.0.2", 9092, null, true);

    final var summary = new ClusterSummaryVO();
    summary.setTopicCount(0);
    summary.setPartitionCount(0);
    summary.setPreferredReplicaPercent(1.0);

    when(kafkaMonitor.getBrokers()).thenReturn(List.of(broker1, broker2));
    when(kafkaMonitor.getBroker(1)).thenReturn(Optional.of(broker1));
    when(kafkaMonitor.getBroker(2)).thenReturn(Optional.of(broker2));
    when(kafkaMonitor.getTopics()).thenReturn(List.of());
    when(kafkaMonitor.getClusterSummary(any())).thenReturn(summary);

    final var clusterController = new ClusterController(kafkaConfig, kafkaMonitor, buildInfoProvider, true);
    final var brokerController = new BrokerController(kafkaMonitor);
    final var advice = new KRaftQuorumControllerAdvice(quorumService);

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
      .standaloneSetup(clusterController, brokerController)
      .setControllerAdvice(advice)
      .setViewResolvers(viewResolver)
      .build();
  }

  @Test
  void kraftCombinedModeOverridesRandomControllerFlagAndShowsQuorumRow() throws Exception {
    when(quorumService.getQuorumSnapshot()).thenReturn(
      new KRaftQuorumSnapshot(true, 1, 7L, 500L, List.of(1, 2), List.of(), Instant.parse("2026-12-01T06:00:00Z"))
    );

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();

    assertThat(overviewHtml)
      .contains("KRaft quorum")
      .contains("Active controller: <strong>Node 1</strong>")
      .contains("Leader epoch: <strong>7</strong>")
      .contains("Voters: <strong>1, 2</strong>")
      .contains("broker-controller-badge\">Yes</span>");

    // Broker 1 is the real KRaft leader (Yes), Broker 2 is overridden from Yes to No
    final String broker1Html = mockMvc.perform(get("/broker/1"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(broker1Html).containsPattern("Controller</td>\\s*<td>\\s*Yes\\s*</td>");

    final String broker2Html = mockMvc.perform(get("/broker/2"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(broker2Html).containsPattern("Controller</td>\\s*<td>\\s*No\\s*</td>");
  }

  @Test
  void kraftSeparatedModeShowsDedicatedControllerInOverviewAndNoOnAllBrokers() throws Exception {
    when(quorumService.getQuorumSnapshot()).thenReturn(
      new KRaftQuorumSnapshot(
        true,
        101,
        12L,
        800L,
        List.of(101, 102, 103),
        List.of(1, 2),
        java.util.Map.of(101, "10.0.0.1:9093", 102, "10.0.0.2:9093", 103, "10.0.0.3:9093"),
        Instant.parse("2026-12-01T06:00:00Z")
      )
    );

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();

    assertThat(overviewHtml)
      .contains("Active controller: <strong title=\"10.0.0.1:9093\">Node 101</strong>")
      .doesNotContain("Node 101</strong> <span class=\"text-muted\">(10.0.0.1:9093)</span>")
      .contains("<strong>101</strong> <span class=\"text-muted\">(10.0.0.1:9093)</span>")
      .contains("<strong>102</strong> <span class=\"text-muted\">(10.0.0.2:9093)</span>")
      .contains("<strong>103</strong> <span class=\"text-muted\">(10.0.0.3:9093)</span>")
      .contains("Observers: 1, 2");

    final String broker2Html = mockMvc.perform(get("/broker/2"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(broker2Html).containsPattern("Controller</td>\\s*<td>\\s*No\\s*</td>");
  }

  @Test
  void zooKeeperClusterHidesKRaftRowAndPreservesLegacyControllerFlag() throws Exception {
    when(quorumService.getQuorumSnapshot()).thenReturn(KRaftQuorumSnapshot.unavailable());

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();

    assertThat(overviewHtml).doesNotContain("KRaft quorum");

    final String broker1Html = mockMvc.perform(get("/broker/1"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(broker1Html).containsPattern("Controller</td>\\s*<td>\\s*No\\s*</td>");

    final String broker2Html = mockMvc.perform(get("/broker/2"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(broker2Html).containsPattern("Controller</td>\\s*<td>\\s*Yes\\s*</td>");
  }
}
