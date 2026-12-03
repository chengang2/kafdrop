package kafdrop.consumers;

import kafdrop.config.KafkaConfiguration;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsOptions;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.MemberAssignment;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.GroupType;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

final class KafkaConsumerGroupAdminSourceTest {
  @Test
  @SuppressWarnings("unchecked")
  void fallsBackWhenBrokerLacksListGroupsV5AndSkipsUnauthorizedOrDeletedResources() {
    final var adminClient = mock(AdminClient.class);

    // ListGroups v5 unsupported -> fallback to listGroups()
    final var byTypeResult = mock(ListGroupsResult.class);
    when(byTypeResult.valid()).thenReturn(KafkaFuture.completedFuture(List.of()));
    when(byTypeResult.errors()).thenReturn(KafkaFuture.completedFuture(List.of(new UnsupportedVersionException("ListGroups v5"))));
    when(adminClient.listGroups(any(ListGroupsOptions.class))).thenReturn(byTypeResult);

    final var fallbackResult = mock(ListGroupsResult.class);
    when(fallbackResult.valid()).thenReturn(KafkaFuture.<Collection<GroupListing>>completedFuture(List.of(
      new GroupListing("orders-group", Optional.of(GroupType.CLASSIC), "consumer", Optional.of(GroupState.STABLE)),
      new GroupListing("restricted-group", Optional.of(GroupType.CLASSIC), "consumer", Optional.of(GroupState.EMPTY))
    )));
    when(fallbackResult.errors()).thenReturn(KafkaFuture.completedFuture(List.of()));
    when(adminClient.listGroups()).thenReturn(fallbackResult);

    // DescribeConsumerGroups: orders-group succeeds (assigned tp0 + uncommitted tp1), restricted-group throws GroupAuthorizationException
    final var tp0 = new TopicPartition("orders-topic", 0);
    final var tp1Uncommitted = new TopicPartition("orders-topic", 1);
    final var deletedTp = new TopicPartition("deleted-topic", 0);
    final var member = new MemberDescription("m-1", Optional.empty(), "client-1", "10.0.0.1", new MemberAssignment(Set.of(tp0, tp1Uncommitted)));
    final var ordersDesc = new ConsumerGroupDescription(
      "orders-group",
      false,
      List.of(member),
      "range",
      GroupType.CLASSIC,
      GroupState.STABLE,
      new Node(1, "10.0.0.1", 9092),
      Set.of(),
      Optional.empty(),
      Optional.empty()
    );
    final var describeGroupsResult = mock(DescribeConsumerGroupsResult.class);
    when(describeGroupsResult.describedGroups()).thenReturn(Map.of(
      "orders-group", KafkaFuture.completedFuture(ordersDesc),
      "restricted-group", failedFuture(new GroupAuthorizationException("Not authorized"))
    ));
    when(adminClient.describeConsumerGroups(anyCollection(), any(DescribeConsumerGroupsOptions.class)))
      .thenReturn(describeGroupsResult);

    // Batch committed offsets (tp0 + deletedTp only; tp1Uncommitted has no committed offset)
    final var offsetsResult = mock(ListConsumerGroupOffsetsResult.class);
    when(offsetsResult.partitionsToOffsetAndMetadata("orders-group")).thenReturn(KafkaFuture.completedFuture(Map.of(
      tp0, new OffsetAndMetadata(40L),
      deletedTp, new OffsetAndMetadata(5L)
    )));
    when(offsetsResult.partitionsToOffsetAndMetadata("restricted-group"))
      .thenReturn(failedFuture(new GroupAuthorizationException("Not authorized")));
    when(adminClient.listConsumerGroupOffsets(anyMap(), any(ListConsumerGroupOffsetsOptions.class)))
      .thenReturn(offsetsResult);

    // DescribeTopics: orders-topic exists (2 partitions), deleted-topic missing
    final var topicDesc = new TopicDescription(
      "orders-topic",
      false,
      List.of(
        new TopicPartitionInfo(0, new Node(1, "10.0.0.1", 9092), List.of(), List.of()),
        new TopicPartitionInfo(1, new Node(1, "10.0.0.1", 9092), List.of(), List.of())
      )
    );
    final var describeTopicsResult = mock(DescribeTopicsResult.class);
    when(describeTopicsResult.topicNameValues()).thenReturn(Map.of(
      "orders-topic", KafkaFuture.completedFuture(topicDesc),
      "deleted-topic", failedFuture(new UnknownTopicOrPartitionException("Unknown topic"))
    ));
    when(adminClient.describeTopics(anyCollection(), any(DescribeTopicsOptions.class)))
      .thenReturn(describeTopicsResult);

    // ListOffsets(latest + earliest) for existing committed partitions only (not deleted topics or uncommitted assigned partitions)
    final var latestOffsetsResult = mock(ListOffsetsResult.class);
    when(latestOffsetsResult.partitionResult(tp0))
      .thenReturn(KafkaFuture.completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(120L, 0L, Optional.empty())));
    final var earliestOffsetsResult = mock(ListOffsetsResult.class);
    when(earliestOffsetsResult.partitionResult(tp0))
      .thenReturn(KafkaFuture.completedFuture(new ListOffsetsResult.ListOffsetsResultInfo(15L, 0L, Optional.empty())));
    when(adminClient.listOffsets(anyMap(), any(ListOffsetsOptions.class))).thenAnswer(invocation -> {
      final Map<TopicPartition, OffsetSpec> specs = invocation.getArgument(0);
      final boolean isEarliest = specs.values().stream().anyMatch(OffsetSpec.EarliestSpec.class::isInstance);
      return isEarliest ? earliestOffsetsResult : latestOffsetsResult;
    });

    final var source = new KafkaConsumerGroupAdminSource(new KafkaConfiguration(), adminClient);
    final var raw = source.loadAll();

    assertEquals(2, raw.groups().size());
    assertEquals(Map.of("orders-topic", 2), raw.topicPartitionCounts());
    assertEquals(Map.of(tp0, 120L), raw.latestOffsets());
    assertEquals(Map.of(tp0, 15L), raw.earliestOffsets());
    assertFalse(raw.topicPartitionCounts().containsKey("deleted-topic"));

    final ArgumentCaptor<Map<TopicPartition, OffsetSpec>> offsetSpecsCaptor = ArgumentCaptor.forClass(Map.class);
    verify(adminClient, times(2)).listOffsets(offsetSpecsCaptor.capture(), any(ListOffsetsOptions.class));
    assertEquals(List.of(Set.of(tp0), Set.of(tp0)),
      offsetSpecsCaptor.getAllValues().stream().map(Map::keySet).toList());

    // Legacy broker without ListGroups v5 uses concurrent 1-group OffsetFetch calls to avoid AdminApiDriver backoff
    final ArgumentCaptor<Map<String, ListConsumerGroupOffsetsSpec>> groupOffsetSpecsCaptor = ArgumentCaptor.forClass(Map.class);
    verify(adminClient, times(2)).listConsumerGroupOffsets(groupOffsetSpecsCaptor.capture(), any(ListConsumerGroupOffsetsOptions.class));
    assertEquals(List.of(1, 1), groupOffsetSpecsCaptor.getAllValues().stream().map(Map::size).toList());

    final var ordersGroup = raw.groups().stream()
      .filter(g -> "orders-group".equals(g.groupId()))
      .findFirst()
      .orElseThrow();
    assertEquals("Stable", ordersGroup.state());
    assertEquals("Classic", ordersGroup.type());
    assertEquals(1, ordersGroup.memberCount());
    assertEquals(40L, ordersGroup.committedOffsets().get(tp0));
    assertEquals(Set.of(tp0, tp1Uncommitted), ordersGroup.assignedPartitions());

    // Second call skips unsupported ListGroups v5 probe and goes straight to legacy listGroups()
    source.loadAll();
    verify(adminClient, times(1)).listGroups(any(ListGroupsOptions.class));
    verify(adminClient, times(2)).listGroups();
  }

  @Test
  void describeGroupReturnsStateCoordinatorMembersAndPartitionOwners() {
    final var adminClient = mock(AdminClient.class);
    final var tp0 = new TopicPartition("orders-topic", 0);
    final var tp1 = new TopicPartition("orders-topic", 1);
    final var member1 = new MemberDescription("m-1", Optional.of("inst-1"), "order-svc-1", "/10.0.0.21", new MemberAssignment(Set.of(tp0, tp1)));
    final var desc = new ConsumerGroupDescription(
      "orders-group",
      false,
      List.of(member1),
      "cooperative-sticky",
      GroupType.CLASSIC,
      GroupState.STABLE,
      new Node(2, "10.0.0.2", 9092),
      Set.of(),
      Optional.empty(),
      Optional.empty()
    );
    final var describeResult = mock(DescribeConsumerGroupsResult.class);
    when(describeResult.describedGroups()).thenReturn(Map.of("orders-group", KafkaFuture.completedFuture(desc)));
    when(adminClient.describeConsumerGroups(anyCollection(), any(DescribeConsumerGroupsOptions.class))).thenReturn(describeResult);

    final var source = new KafkaConsumerGroupAdminSource(new KafkaConfiguration(), adminClient);
    final var detail = source.describeGroup("orders-group");

    assertEquals("Stable", detail.getState());
    assertEquals("badge-success", detail.getStateBadgeClass());
    assertEquals("cooperative-sticky", detail.getPartitionAssignor());
    assertEquals(2, detail.getCoordinatorId());
    assertEquals("10.0.0.2:9092", detail.getCoordinatorEndpoint());
    assertEquals(1, detail.getMemberCount());
    assertEquals("10.0.0.21", detail.getMembers().get(0).getHost());
    assertEquals("order-svc-1 (10.0.0.21)", detail.getOwner("orders-topic", 0).getDisplayOwner());
    assertEquals("order-svc-1 (10.0.0.21)", detail.getOwner("orders-topic", 1).getDisplayOwner());
    assertEquals("orders-topic [0, 1]", detail.getMembers().get(0).getAssignedPartitionsSummary());
  }

  private static <T> KafkaFuture<T> failedFuture(Throwable throwable) {
    final var future = new org.apache.kafka.common.internals.KafkaFutureImpl<T>();
    future.completeExceptionally(throwable);
    return future;
  }
}
