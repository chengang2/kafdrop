package kafdrop.service;

import kafdrop.config.KafkaConfiguration;
import kafdrop.model.TopicPartitionVO;
import kafdrop.model.TopicVO;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class TopicConsumerGroupIndexTest {

  @Test
  void topicDetailUsesIndexedCandidateGroupsAndSkipsUnrelatedGroups() {
    final var adminClient = mock(AdminClient.class);
    final var highLevelAdmin = new KafkaHighLevelAdminClient(new KafkaConfiguration());
    ReflectionTestUtils.setField(highLevelAdmin, "adminClient", adminClient);

    final var nowRef = new AtomicReference<>(Instant.parse("2026-12-02T07:00:00Z"));
    final var index = new TopicConsumerGroupIndex(() -> Map.of(), 60_000L, mutableClock(nowRef), false);

    final var ordersTp0 = new TopicPartition("orders", 0);
    final var paymentsTp0 = new TopicPartition("payments", 0);
    final var listResult = mock(ListGroupsResult.class);
    when(listResult.valid()).thenReturn(KafkaFuture.<Collection<GroupListing>>completedFuture(List.of(
      new GroupListing("orders-group", Optional.empty(), "consumer", Optional.empty()),
      new GroupListing("payments-group", Optional.empty(), "consumer", Optional.empty())
    )));
    when(listResult.errors()).thenReturn(KafkaFuture.completedFuture(List.of()));
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(listResult);

    final var initialOffsets = mock(ListConsumerGroupOffsetsResult.class);
    when(initialOffsets.partitionsToOffsetAndMetadata("orders-group"))
      .thenReturn(KafkaFuture.completedFuture(Map.of(ordersTp0, new OffsetAndMetadata(80L))));
    when(initialOffsets.partitionsToOffsetAndMetadata("payments-group"))
      .thenReturn(KafkaFuture.completedFuture(Map.of(paymentsTp0, new OffsetAndMetadata(10L))));

    final var targetedOffsets = mock(ListConsumerGroupOffsetsResult.class);
    when(targetedOffsets.partitionsToOffsetAndMetadata("orders-group"))
      .thenReturn(KafkaFuture.completedFuture(Map.of(ordersTp0, new OffsetAndMetadata(95L))));

    @SuppressWarnings("unchecked")
    final ArgumentCaptor<Map<String, ListConsumerGroupOffsetsSpec>> specsCaptor = ArgumentCaptor.forClass(Map.class);
    when(adminClient.listConsumerGroupOffsets(specsCaptor.capture(), any(ListConsumerGroupOffsetsOptions.class)))
      .thenReturn(initialOffsets)
      .thenReturn(targetedOffsets);

    final var monitor = new KafkaMonitorImpl(
      mock(KafkaHighLevelConsumer.class),
      highLevelAdmin,
      mock(KafkaHighLevelProducer.class),
      index
    );

    final var ordersTopic = buildTopic("orders", 100L);
    final var unusedTopic = buildTopic("unused", 50L);

    // 1. Cold call populates the index from full scan
    final var firstResult = monitor.getConsumersByTopics(List.of(ordersTopic));
    assertEquals(1, firstResult.size());
    assertEquals("orders-group", firstResult.get(0).getGroupId());
    assertEquals(20L, firstResult.get(0).getTopic("orders").getLag());

    // 2. Warm call queries ONLY orders-group for ONLY orders:0 and returns fresh live lag (5, not 20)
    final var secondResult = monitor.getConsumersByTopics(List.of(ordersTopic));
    assertEquals(1, secondResult.size());
    assertEquals("orders-group", secondResult.get(0).getGroupId());
    assertEquals(5L, secondResult.get(0).getTopic("orders").getLag());

    final var secondCallSpecs = specsCaptor.getAllValues().get(1);
    assertEquals(Set.of("orders-group"), secondCallSpecs.keySet());
    assertEquals(List.of(ordersTp0), List.copyOf(secondCallSpecs.get("orders-group").topicPartitions()));
    verify(adminClient, times(1)).listGroups(any(ListGroupsOptions.class));

    // 3. Unused topic with zero indexed groups returns empty immediately with zero additional RPCs
    final var unusedResult = monitor.getConsumersByTopics(List.of(unusedTopic));
    assertTrue(unusedResult.isEmpty());
    verify(adminClient, times(2)).listConsumerGroupOffsets(anyMap(), any(ListConsumerGroupOffsetsOptions.class));
  }

  @Test
  void staleWhileRevalidateRefreshesAsynchronouslyAfterTtl() throws Exception {
    final var nowRef = new AtomicReference<>(Instant.parse("2026-12-02T07:00:00Z"));
    final var refreshCount = new AtomicInteger(0);
    final var tp = new TopicPartition("orders", 0);

    final var index = new TopicConsumerGroupIndex(
      () -> {
        refreshCount.incrementAndGet();
        return Map.of(
          "orders-group-1", Map.of(tp, new OffsetAndMetadata(10L)),
          "orders-group-2", Map.of(tp, new OffsetAndMetadata(20L))
        );
      },
      60_000L,
      mutableClock(nowRef),
      true
    );
    index.start();
    try {
      // Seed initial snapshot with 1 group
      index.recordFullScan(Map.of("orders-group-1", Map.of(tp, new OffsetAndMetadata(10L))));
      assertEquals(Optional.of(Set.of("orders-group-1")), index.findCandidateGroups(Set.of("orders")));
      assertEquals(0, refreshCount.get());

      // Advance past TTL -> immediately returns current snapshot (non-blocking) and refreshes in background
      nowRef.set(nowRef.get().plusSeconds(61));
      assertEquals(Optional.of(Set.of("orders-group-1")), index.findCandidateGroups(Set.of("orders")));

      final long deadline = System.currentTimeMillis() + 3_000L;
      while (System.currentTimeMillis() < deadline) {
        if (Set.of("orders-group-1", "orders-group-2").equals(index.findCandidateGroups(Set.of("orders")).orElse(Set.of()))) {
          break;
        }
        Thread.sleep(20L);
      }

      assertEquals(Optional.of(Set.of("orders-group-1", "orders-group-2")), index.findCandidateGroups(Set.of("orders")));
      assertTrue(refreshCount.get() >= 1);
    } finally {
      index.shutdown();
    }
  }

  @Test
  void disabledIndexAlwaysReturnsEmptyOptional() {
    final var index = new TopicConsumerGroupIndex(() -> Map.of(), 0L, Clock.systemUTC(), false);
    index.recordFullScan(Map.of("g1", Map.of(new TopicPartition("orders", 0), new OffsetAndMetadata(1L))));
    assertTrue(index.findCandidateGroups(Set.of("orders")).isEmpty());
  }

  @Test
  void springComponentScanInstantiatesTopicConsumerGroupIndexAndMonitor() {
    try (var context = new AnnotationConfigApplicationContext()) {
      final var adminMock = mock(KafkaHighLevelAdminClient.class);
      context.getBeanFactory().registerSingleton("kafkaConfiguration", new KafkaConfiguration());
      context.getBeanFactory().registerSingleton("kafkaHighLevelConsumer", mock(KafkaHighLevelConsumer.class));
      context.getBeanFactory().registerSingleton("kafkaHighLevelAdminClient", adminMock);
      context.getBeanFactory().registerSingleton("kafkaHighLevelProducer", mock(KafkaHighLevelProducer.class));
      context.register(TopicConsumerGroupIndex.class, KafkaMonitorImpl.class);
      context.refresh();

      assertNotNull(context.getBean(TopicConsumerGroupIndex.class));
      assertNotNull(context.getBean(KafkaMonitorImpl.class));
      verify(adminMock, never()).listConsumerGroups();
    }
  }

  private static TopicVO buildTopic(String name, long endOffset) {
    final var topic = new TopicVO(name);
    final var p0 = new TopicPartitionVO(0);
    p0.addReplica(new TopicPartitionVO.PartitionReplica(1, true, true, false));
    p0.setFirstOffset(0L);
    p0.setSize(endOffset);
    topic.setPartitions(Map.of(0, p0));
    return topic;
  }

  private static Clock mutableClock(AtomicReference<Instant> nowRef) {
    return new Clock() {
      @Override
      public ZoneId getZone() {
        return ZoneOffset.UTC;
      }

      @Override
      public Clock withZone(ZoneId zone) {
        return this;
      }

      @Override
      public Instant instant() {
        return nowRef.get();
      }
    };
  }
}
