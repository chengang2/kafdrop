package kafdrop.service;

import kafdrop.config.KafkaConfiguration;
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
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class KafkaHighLevelAdminClientTest {
  private AdminClient adminClient;
  private KafkaHighLevelAdminClient client;

  @BeforeEach
  void setUp() {
    adminClient = mock(AdminClient.class);
    client = new KafkaHighLevelAdminClient(new KafkaConfiguration());
    ReflectionTestUtils.setField(client, "adminClient", adminClient);
  }

  @Test
  void listsGroupsByType() {
    final var byType = result(List.of(group("by-type")), List.of());
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byType);

    assertEquals(Set.of("by-type"), client.listConsumerGroups());
    verify(adminClient, never()).listGroups();
  }

  @Test
  void listsAllGroupsWhenBrokerCannotListByType() {
    final var byType = result(List.of(), List.of(new UnsupportedVersionException("ListGroups v4")));
    final var all = result(List.of(group("a"), group("b")), List.of());
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byType);
    when(adminClient.listGroups()).thenReturn(all);

    assertEquals(Set.of("a", "b"), client.listConsumerGroups());
  }

  @Test
  void keepsValidGroupsWhenOtherErrorsOccur() {
    final var byType = result(List.of(group("ok")), List.of(new RuntimeException("broker down")));
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byType);

    assertEquals(Set.of("ok"), client.listConsumerGroups());
    verify(adminClient, never()).listGroups();
  }

  @Test
  void keepsGroupsFromBrokersThatListByTypeWhenFallingBack() {
    final var byType = result(List.of(group("on-new-broker")),
      List.of(new UnsupportedVersionException("ListGroups v4")));
    final var all = result(List.of(group("on-old-broker")), List.of(new RuntimeException("broker down")));
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byType);
    when(adminClient.listGroups()).thenReturn(all);

    assertEquals(Set.of("on-new-broker", "on-old-broker"), client.listConsumerGroups());
  }

  @Test
  void logsOtherErrorsFromTheFirstAttemptBeforeFallingBack() {
    final var byType = result(List.of(),
      List.of(new UnsupportedVersionException("ListGroups v4"), new RuntimeException("broker timeout")));
    final var all = result(List.of(group("a")), List.of());
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byType);
    when(adminClient.listGroups()).thenReturn(all);

    final var warnings = captureWarnings(() -> assertEquals(Set.of("a"), client.listConsumerGroups()));

    assertTrue(warnings.stream().anyMatch(e -> "broker timeout".equals(e.getThrown().getMessage())),
      "Expected the first attempt's unrelated error to be logged");
    assertTrue(warnings.stream().noneMatch(e -> e.getThrown() instanceof UnsupportedVersionException),
      "Expected the UnsupportedVersionException that triggers the fallback not to be logged as a warning");
  }

  @Test
  void remembersLegacyBrokerWithoutListGroupsV5AndFiltersOffsetsByTopicPartitions() {
    final var byType = result(List.of(), List.of(new UnsupportedVersionException("ListGroups v4")));
    final var all = result(List.of(group("g1")), List.of());
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byType);
    when(adminClient.listGroups()).thenReturn(all);

    assertEquals(Set.of("g1"), client.listConsumerGroups());
    assertEquals(Set.of("g1"), client.listConsumerGroups());
    // Second call skips listGroups(options) completely
    verify(adminClient, org.mockito.Mockito.times(1)).listGroups(any(ListGroupsOptions.class));
    verify(adminClient, org.mockito.Mockito.times(2)).listGroups();

    final var tp0 = new TopicPartition("orders", 0);
    final var offsetsResult = mock(ListConsumerGroupOffsetsResult.class);
    when(offsetsResult.partitionsToOffsetAndMetadata("g1"))
      .thenReturn(KafkaFuture.completedFuture(java.util.Map.of(tp0, new OffsetAndMetadata(42L))));
    final var notFound = new KafkaFutureImpl<java.util.Map<TopicPartition, OffsetAndMetadata>>();
    notFound.completeExceptionally(new GroupIdNotFoundException("gone"));
    when(offsetsResult.partitionsToOffsetAndMetadata("deleted-group")).thenReturn(notFound);
    final var timedOut = new KafkaFutureImpl<java.util.Map<TopicPartition, OffsetAndMetadata>>();
    timedOut.completeExceptionally(new TimeoutException("slow coordinator"));
    when(offsetsResult.partitionsToOffsetAndMetadata("slow-group")).thenReturn(timedOut);

    @SuppressWarnings("unchecked")
    final org.mockito.ArgumentCaptor<java.util.Map<String, ListConsumerGroupOffsetsSpec>> specsCaptor =
      org.mockito.ArgumentCaptor.forClass(java.util.Map.class);
    when(adminClient.listConsumerGroupOffsets(specsCaptor.capture(), any(ListConsumerGroupOffsetsOptions.class)))
      .thenReturn(offsetsResult);

    final var offsets = client.listConsumerGroupOffsetsBatch(Set.of("g1", "deleted-group", "slow-group"), List.of(tp0));
    assertEquals(42L, offsets.get("g1").get(tp0).offset());
    assertTrue(offsets.get("deleted-group").isEmpty());
    assertTrue(offsets.get("slow-group").isEmpty());

    // Legacy broker issues 1-group concurrent calls instead of a multi-group batch to avoid AdminApiDriver backoff
    assertEquals(3, specsCaptor.getAllValues().size());
    assertTrue(specsCaptor.getAllValues().stream().allMatch(m -> m.size() == 1));
    final var g1Spec = specsCaptor.getAllValues().stream()
      .filter(m -> m.containsKey("g1"))
      .findFirst()
      .orElseThrow()
      .get("g1");
    assertEquals(List.of(tp0), List.copyOf(g1Spec.topicPartitions()));
  }

  @Test
  void usesBatchedOffsetFetchWhenBrokerSupportsModernGroupApis() {
    final var byType = result(List.of(group("g1"), group("g2")), List.of());
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byType);
    assertEquals(Set.of("g1", "g2"), client.listConsumerGroups());

    final var tp0 = new TopicPartition("orders", 0);
    final var offsetsResult = mock(ListConsumerGroupOffsetsResult.class);
    when(offsetsResult.partitionsToOffsetAndMetadata("g1"))
      .thenReturn(KafkaFuture.completedFuture(java.util.Map.of(tp0, new OffsetAndMetadata(10L))));
    when(offsetsResult.partitionsToOffsetAndMetadata("g2"))
      .thenReturn(KafkaFuture.completedFuture(java.util.Map.of(tp0, new OffsetAndMetadata(20L))));

    @SuppressWarnings("unchecked")
    final org.mockito.ArgumentCaptor<java.util.Map<String, ListConsumerGroupOffsetsSpec>> specsCaptor =
      org.mockito.ArgumentCaptor.forClass(java.util.Map.class);
    when(adminClient.listConsumerGroupOffsets(specsCaptor.capture(), any(ListConsumerGroupOffsetsOptions.class)))
      .thenReturn(offsetsResult);

    final var offsets = client.listConsumerGroupOffsetsBatch(Set.of("g1", "g2"), List.of(tp0));
    assertEquals(10L, offsets.get("g1").get(tp0).offset());
    assertEquals(20L, offsets.get("g2").get(tp0).offset());
    assertEquals(1, specsCaptor.getAllValues().size());
    assertEquals(Set.of("g1", "g2"), specsCaptor.getValue().keySet());
  }

  private static List<LogEvent> captureWarnings(Runnable action) {
    final var logger = (Logger) LogManager.getLogger(KafkaHighLevelAdminClient.class);
    final var events = new ArrayList<LogEvent>();
    final var appender = new AbstractAppender("capture", null, null, true, Property.EMPTY_ARRAY) {
      @Override
      public void append(LogEvent event) {
        if (event.getLevel() == Level.WARN) {
          events.add(event.toImmutable());
        }
      }
    };
    appender.start();
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.removeAppender(appender);
      appender.stop();
    }
    return events;
  }

  private static GroupListing group(String groupId) {
    return new GroupListing(groupId, Optional.empty(), "consumer", Optional.empty());
  }

  private static ListGroupsResult result(List<GroupListing> valid, List<Throwable> errors) {
    final var result = mock(ListGroupsResult.class);
    when(result.valid()).thenReturn(KafkaFuture.<Collection<GroupListing>>completedFuture(valid));
    when(result.errors()).thenReturn(KafkaFuture.<Collection<Throwable>>completedFuture(errors));
    return result;
  }
}
