package kafdrop.consumers;

import freemarker.template.TemplateExceptionHandler;
import kafdrop.config.KafkaConfiguration;
import kafdrop.controller.ClusterController;
import kafdrop.controller.ConsumerController;
import kafdrop.model.BrokerVO;
import kafdrop.model.ClusterSummaryVO;
import kafdrop.model.ConsumerPartitionVO;
import kafdrop.model.ConsumerTopicVO;
import kafdrop.model.ConsumerVO;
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
  private KafkaMonitor kafkaMonitor;
  private ConsumerOverviewService overviewService;
  private ConsumerGroupAdminSource adminSource;
  private MockMvc mockMvc;

  @BeforeEach
  void setUp() throws Exception {
    kafkaMonitor = mock(KafkaMonitor.class);
    overviewService = mock(ConsumerOverviewService.class);
    adminSource = mock(ConsumerGroupAdminSource.class);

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
    final var consumerController = new ConsumerController(kafkaMonitor);
    final var consumerOverviewController = new ConsumerOverviewController(overviewService);
    final var consumerDetailAdvice = new ConsumerDetailControllerAdvice(adminSource);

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
      .standaloneSetup(clusterController, consumerController, consumerOverviewController)
      .setControllerAdvice(consumerDetailAdvice)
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
          "expired-consumer-group",
          "Stable",
          "Classic",
          2,
          5000L,
          true,
          true,
          List.of(
            new ConsumerOverviewTopicVO("stale-topic", 4, 4, 5000L, true, 1)
          )
        ),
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
      .contains("data-sort-expired-first=\"true\"")
      .contains("data-has-expired=\"true\"")
      .contains("data-has-expired=\"false\"")
      .contains("(1 behind retention)")
      .contains("text-danger font-weight-bold")
      .contains("Committed offset is behind First Offset (log retention) on 1 partition")
      .contains("text-warning font-weight-bold")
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
      .andExpect(jsonPath("$.totalConsumerCount").value(3))
      .andExpect(jsonPath("$.laggingConsumerCount").value(2))
      .andExpect(jsonPath("$.expiredOffsetConsumerCount").value(1))
      .andExpect(jsonPath("$.clusterTotalLag").value(6250))
      .andExpect(jsonPath("$.consumers[0].groupId").value("expired-consumer-group"))
      .andExpect(jsonPath("$.consumers[0].hasExpiredOffset").value(true))
      .andExpect(jsonPath("$.consumers[1].groupId").value("orders-consumer-group"))
      .andExpect(jsonPath("$.consumers[1].hasExpiredOffset").value(false));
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

  @Test
  void rendersConsumerDetailWithStateCoordinatorMembersAndPartitionOwners() throws Exception {
    final var consumerVo = new ConsumerVO("orders-consumer-group");
    final var topicVo = new ConsumerTopicVO("orders-topic");
    final var p0 = new ConsumerPartitionVO("orders-consumer-group", "orders-topic", 0);
    p0.setFirstOffset(0);
    p0.setSize(100);
    p0.setOffset(95);
    final var p1 = new ConsumerPartitionVO("orders-consumer-group", "orders-topic", 1);
    p1.setFirstOffset(0);
    p1.setSize(50);
    p1.setOffset(50);
    final var p2 = new ConsumerPartitionVO("orders-consumer-group", "orders-topic", 2);
    p2.setFirstOffset(1000);
    p2.setSize(1200);
    p2.setOffset(500);
    topicVo.addOffset(p0);
    topicVo.addOffset(p1);
    topicVo.addOffset(p2);
    consumerVo.addTopic(topicVo);
    when(kafkaMonitor.getConsumersByGroup("orders-consumer-group")).thenReturn(List.of(consumerVo));

    final var member = new ConsumerGroupDetailVO.ConsumerMemberVO(
      "order-svc-1-abc",
      "order-svc-1",
      "/10.0.0.21",
      null,
      1,
      "orders-topic [0]"
    );
    when(adminSource.describeGroup("orders-consumer-group")).thenReturn(new ConsumerGroupDetailVO(
      "orders-consumer-group",
      "Stable",
      "Classic",
      "cooperative-sticky",
      1,
      "10.0.0.1:9092",
      List.of(member),
      java.util.Map.of(ConsumerGroupDetailVO.ownerKey("orders-topic", 0), member)
    ));

    final String detailHtml = mockMvc.perform(get("/consumer/orders-consumer-group"))
      .andExpect(status().isOk())
      .andReturn().getResponse().getContentAsString();

    assertThat(detailHtml)
      .contains("badge-success\">Stable</span>")
      .contains("Broker 1")
      .contains("10.0.0.1:9092")
      .contains("cooperative-sticky")
      .contains("Active Members (1)")
      .contains("Consumer Instance Owner")
      .contains("order-svc-1 (10.0.0.21)")
      .contains("text-warning font-weight-bold\">5</td>")
      .contains("text-danger font-weight-bold\" title=\"Committed offset is behind First Offset (expired past log retention)\">200</td>")
      .contains("text-danger font-weight-bold\" title=\"One or more partitions have committed offset behind First Offset (log retention)\"><b>205</b></td>");
  }
}
