/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.clusterbehavior.members;

import static io.camunda.zeebe.clusterbehavior.members.MemberRole.BROKER;
import static io.camunda.zeebe.clusterbehavior.members.MemberRole.GATEWAY;
import static io.camunda.zeebe.clusterbehavior.members.MemberRole.UNKNOWN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.entry;

import io.camunda.zeebe.clusterbehavior.ClusterBehavior;
import io.camunda.zeebe.util.SemanticVersion;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Other modules test the coordinator against {@link InMemoryClusterMembers}, so it has to keep the
 * promises of {@link ClusterMembers}.
 */
final class InMemoryClusterMembersTest {

  private static final ClusterBehavior SUPPORTED =
      ClusterBehavior.ofOrdinals(new SemanticVersion(8, 11, 0, null, null), 0, 1);

  private final InMemoryClusterMembers members = new InMemoryClusterMembers();

  @Test
  void shouldListTheMembersThatWerePut() {
    // when
    members.put("0", BROKER, SUPPORTED).put("gateway", GATEWAY);

    // then
    assertThat(members.snapshot())
        .containsOnly(
            entry("0", new ClusterMember("0", BROKER, Optional.of(SUPPORTED))),
            entry("gateway", new ClusterMember("gateway", GATEWAY, Optional.empty())));
  }

  @Test
  void shouldReplaceTheMemberWithTheSameId() {
    // given
    members.put("0", UNKNOWN);

    // when
    members.put("0", BROKER, SUPPORTED);

    // then
    assertThat(members.snapshot())
        .containsOnly(entry("0", new ClusterMember("0", BROKER, Optional.of(SUPPORTED))));
  }

  @Test
  void shouldNotListARemovedMember() {
    // given
    members.put("0", BROKER, SUPPORTED).put("1", BROKER, SUPPORTED);

    // when
    members.remove("0");

    // then
    assertThat(members.snapshot()).containsOnlyKeys("1");
  }

  @Test
  void shouldKeepATakenSnapshotUnchanged() {
    // given
    final var snapshot = members.put("0", BROKER, SUPPORTED).snapshot();

    // when
    members.remove("0").put("1", BROKER, SUPPORTED);

    // then
    assertThat(snapshot).containsOnlyKeys("0");
  }

  @Test
  void shouldCallTheListenerOnItsExecutor() {
    // given
    final List<Runnable> waiting = new ArrayList<>();
    final var calls = new AtomicInteger();
    members.subscribe(waiting::add, calls::incrementAndGet);

    // when
    members.put("0", BROKER, SUPPORTED).remove("0");

    // then
    assertThat(calls).as("the calls wait for the executor").hasValue(0);
    waiting.forEach(Runnable::run);
    assertThat(calls).hasValue(2);
  }

  @Test
  void shouldShowTheChangeToTheListener() {
    // given
    final List<Map<String, ClusterMember>> seen = new ArrayList<>();
    members.subscribe(Runnable::run, () -> seen.add(members.snapshot()));

    // when
    members.put("0", BROKER, SUPPORTED);

    // then
    assertThat(seen).singleElement().satisfies(snapshot -> assertThat(snapshot).containsKey("0"));
  }

  @Test
  void shouldStopCallingTheListenerOnceItsSubscriptionIsClosed() {
    // given
    final var calls = new AtomicInteger();
    final var subscription = members.subscribe(Runnable::run, calls::incrementAndGet);

    // when
    subscription.close();
    members.put("0", BROKER, SUPPORTED);

    // then
    assertThat(calls).hasValue(0);
  }

  @Test
  void shouldKeepTheOtherRegistrationOfTheSameListener() {
    // given
    final var calls = new AtomicInteger();
    final Runnable listener = calls::incrementAndGet;
    final var first = members.subscribe(Runnable::run, listener);
    members.subscribe(Runnable::run, listener);

    // when
    first.close();
    first.close();
    members.put("0", BROKER, SUPPORTED);

    // then
    assertThat(calls).hasValue(1);
  }
}
