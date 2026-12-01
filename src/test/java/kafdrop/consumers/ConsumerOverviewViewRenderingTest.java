package kafdrop.consumers;

import freemarker.template.TemplateExceptionHandler;
import kafdrop.config.KafkaConfiguration;
import kafdrop.controller.ClusterController;
import kafdrop.model.BrokerVO;
import kafdrop.model.ClusterSummaryVO;
import kafdrop.service.BuildInfo;
import kafdrop.service.KafkaMonitor;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.servlet.view.AbstractUrlBasedView;
import org.springframework.web.servlet.view.freemarker.FreeMarkerConfigurer;
import org.springframework.web.servlet.view.freemarker.FreeMarkerView;
import org.springframework.web.servlet.view.freemarker.FreeMarkerViewResolver;

import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

final class ConsumerOverviewViewRenderingTest {
  private ConsumerOverviewService overviewService;
  private MockMvc mockMvc;

  @BeforeEach
  void setUp() throws Exception {
    final var kafkaMonitor = mock(KafkaMonitor.class);
    overviewService = mock(ConsumerOverviewService.class);

    final var kafkaConfig = new KafkaConfiguration();
    kafkaConfig.setBrokerConnect("broker1:9092");

    @SuppressWarnings("unchecked")
    final ObjectProvider<BuildInfo> buildInfoProvider = mock(ObjectProvider.class);
    when(buildInfoProvider.stream()).thenReturn(Stream.empty());

    final var summary = new ClusterSummaryVO();
    summary.setTopicCount(0);
    summary.setPartitionCount(0);
    summary.setPreferredReplicaPercent(1.0);
    when(kafkaMonitor.getBrokers()).thenReturn(List.of(new BrokerVO(1, "10.0.0.1", 9092, null, false)));
    when(kafkaMonitor.getTopics()).thenReturn(List.of());
    when(kafkaMonitor.getClusterSummary(any())).thenReturn(summary);

    final var clusterController = new ClusterController(kafkaConfig, kafkaMonitor, buildInfoProvider, true);
    final var consumerOverviewController = new ConsumerOverviewController(overviewService);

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
      .standaloneSetup(clusterController, consumerOverviewController)
      .setViewResolvers(viewResolver)
      .build();
  }

  @Test
  void homepageShowsConsumersLinkNextToAcls() throws Exception {
    final String html = mockMvc.perform(get("/"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();

    assertThat(html)
      .contains("href=\"/consumers\"")
      .contains("Consumers")
      .contains("href=\"/acl\"");
  }

  @Test
  void rendersConsumersOverviewTableSortedByTotalLagDescAndJsonEndpoint() throws Exception {
    final var snapshot = new ConsumerOverviewSnapshot(
      Instant.parse("2026-12-01T06:00:00Z"),
      List.of(
        new ConsumerOverviewVO(
          "orders-consumer-group",
          "Stable",
          "Classic",
          3,
          1250L,
          true,
          true,
          List.of(
            new ConsumerOverviewTopicVO("orders-topic", 8, 8, 1250L, true),
            new ConsumerOverviewTopicVO("audit-topic", 4, 8, 0L, true)
          )
        ),
        new ConsumerOverviewVO(
          "empty-consumer-group",
          "Empty",
          "Classic",
          0,
          0L,
          true,
          false,
          List.of()
        )
      )
    );
    when(overviewService.getSnapshot(anyBoolean())).thenReturn(snapshot);

    final String html = mockMvc.perform(get("/consumers").param("filter", "orders").param("refresh", "true"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();

    verify(overviewService).getSnapshot(true);

    assertThat(html)
      .contains("id=\"consumers-table\"")
      .contains("data-default-sort-col=\"4\"")
      .contains("data-default-sort-dir=\"desc\"")
      .contains("href=\"/consumer/orders-consumer-group\"")
      .contains("href=\"/topic/orders-topic\"")
      .contains("(100% coverage, 1,250 lag)")
      .contains("(50% coverage, 0 lag)")
      .contains("1,250")
      .contains("empty-consumer-group")
      .contains("No committed offsets")
      .contains("value=\"orders\"");

    mockMvc.perform(get("/consumers").accept(MediaType.APPLICATION_JSON))
      .andExpect(status().isOk())
      .andExpect(jsonPath("$.totalConsumerCount").value(2))
      .andExpect(jsonPath("$.laggingConsumerCount").value(1))
      .andExpect(jsonPath("$.clusterTotalLag").value(1250))
      .andExpect(jsonPath("$.consumers[0].groupId").value("orders-consumer-group"));
  }

  @Test
  void rendersEmptyStateWhenNoConsumersExist() throws Exception {
    when(overviewService.getSnapshot(false))
      .thenReturn(new ConsumerOverviewSnapshot(Instant.parse("2026-12-01T06:00:00Z"), List.of()));

    final String html = mockMvc.perform(get("/consumers"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();

    assertThat(html).contains("No consumer groups available");
  }
}
