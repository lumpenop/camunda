/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.hub;

import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.zeebe.engine.state.immutable.HubEventState.HubEvent;
import io.camunda.zeebe.engine.state.immutable.HubEventState.HubEventStatus;
import io.camunda.zeebe.engine.state.immutable.HubEventState.HubEventType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * A handler answers a Hub event once its status is finished, with the report of that event; a
 * status that is finished without a report would fail every cycle.
 */
final class HubReportsTest {

  @ParameterizedTest
  @EnumSource(HubEventStatus.class)
  void shouldReportExactlyTheFinishedHubEvents(final HubEventStatus status) {
    // given
    final var event = new HubEvent(1L, HubEventType.POLICY_UPDATE, status, "reason");

    // when
    final var report = HubReports.of(event);

    // then
    assertThat(report.isPresent()).isEqualTo(status.isFinished());
  }
}
