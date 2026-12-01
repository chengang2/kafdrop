package kafdrop.version;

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

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

final class ClusterVersionViewRenderingTest {
  private ClusterVersionService versionService;
  private MockMvc mockMvc;

  @BeforeEach
  void setUp() throws Exception {
    final var kafkaMonitor = mock(KafkaMonitor.class);
    versionService = mock(ClusterVersionService.class);

    final var kafkaConfig = new KafkaConfiguration();
    kafkaConfig.setBrokerConnect("broker1:9092,broker2:9092");

    @SuppressWarnings("unchecked")
    final ObjectProvider<BuildInfo> buildInfoProvider = mock(ObjectProvider.class);
    when(buildInfoProvider.stream()).thenReturn(Stream.empty());

    final var broker1 = new BrokerVO(1, "10.0.0.1", 9092, null, true);
    final var summary = new ClusterSummaryVO();
    summary.setTopicCount(0);
    summary.setPartitionCount(0);
    summary.setPreferredReplicaPercent(1.0);

    when(kafkaMonitor.getBrokers()).thenReturn(List.of(broker1));
    when(kafkaMonitor.getBroker(1)).thenReturn(Optional.of(broker1));
    when(kafkaMonitor.getTopics()).thenReturn(List.of());
    when(kafkaMonitor.getClusterSummary(any())).thenReturn(summary);

    final var clusterController = new ClusterController(kafkaConfig, kafkaMonitor, buildInfoProvider, true);
    final var brokerController = new BrokerController(kafkaMonitor);
    final var advice = new ClusterVersionControllerAdvice(versionService);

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
  void rendersExactJmxVersionWithKRaftMetadataVersionOnOverviewAndBrokerDetail() throws Exception {
    when(versionService.getClusterVersion()).thenReturn(new ClusterVersionSnapshot(
      Map.of(1, "3.7.0", 2, "3.7.0"),
      (short) 19,
      "3.7-IV4",
      null
    ));

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(overviewHtml)
      .contains("Kafka version")
      .contains("<strong>3.7.0</strong>")
      .contains("(metadata.version: 3.7-IV4)")
      .doesNotContain(">mixed<");

    final String brokerHtml = mockMvc.perform(get("/broker/1"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(brokerHtml)
      .contains("Kafka version")
      .contains("<td>3.7.0</td>");
  }

  @Test
  void rendersMixedVersionWarningBadgeDuringRollingUpgrade() throws Exception {
    when(versionService.getClusterVersion()).thenReturn(new ClusterVersionSnapshot(
      Map.of(1, "3.7.0", 2, "3.8.0"),
      (short) 19,
      "3.7-IV4",
      null
    ));

    final String overviewHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(overviewHtml)
      .contains("<strong>3.7.0, 3.8.0</strong>")
      .contains("class=\"warning\"")
      .contains(">mixed</span>");
  }

  @Test
  void rendersMetadataVersionFallbackWithoutJmxAndHidesRowWhenUnavailable() throws Exception {
    when(versionService.getClusterVersion()).thenReturn(new ClusterVersionSnapshot(
      Map.of(),
      (short) 21,
      "3.9-IV0",
      null
    ));

    final String kraftOnlyHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(kraftOnlyHtml)
      .contains("Kafka version")
      .contains("<strong>3.9-IV0</strong>")
      .contains("(metadata.version)");

    when(versionService.getClusterVersion()).thenReturn(ClusterVersionSnapshot.ofUnavailable());

    final String unavailableHtml = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(unavailableHtml).doesNotContain("Kafka version");

    final String brokerHtml = mockMvc.perform(get("/broker/1"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();
    assertThat(brokerHtml).doesNotContain("Kafka version");
  }
}
