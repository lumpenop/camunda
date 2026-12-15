/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.processing.policy.hub;

import io.camunda.fanout.client.PolicyChangeSetEvent;
import io.camunda.zeebe.engine.processing.hub.HubEventHandler;
import io.camunda.zeebe.engine.processing.hub.HubEventHandler.Progress.Answered;
import io.camunda.zeebe.engine.processing.hub.HubEventHandler.Progress.Pending;
import io.camunda.zeebe.engine.processing.hub.HubReports;
import io.camunda.zeebe.engine.state.immutable.HubEventState;
import io.camunda.zeebe.engine.state.immutable.HubEventState.HubEvent;
import io.camunda.zeebe.engine.state.immutable.HubEventState.HubEventStatus;
import io.camunda.zeebe.engine.state.immutable.PolicyUpdateState;
import io.camunda.zeebe.engine.state.immutable.ScheduledTaskState;
import io.camunda.zeebe.protocol.impl.record.value.policyupdate.PolicyUpdateRecord;
import io.camunda.zeebe.protocol.record.intent.PolicyUpdateIntent;
import io.camunda.zeebe.stream.api.FollowUpCommandMetadata;
import io.camunda.zeebe.stream.api.scheduling.TaskResultBuilder;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Handles the policy change sets of Hub: writes each one as a policy update, and reports it once
 * the engine finished it. A task is a state machine: each step runs the current {@link Phase},
 * which gives the next phase and the delay until the next step.
 *
 * <p>The phases of a task, and how its steps end:
 *
 * <pre>{@code
 *              start(event): split the change set into the chunks of one update
 *                         |                                            |
 *                         | split                                      | cannot be split
 *                         v                                            v
 *            +-------------------------+   a chunk does   +-------------------------+
 *            | Received                |---- not fit ---->| Rejecting               |
 *            | waits while another     |   into an empty  | waits while an update   |
 *            | update is open          |       batch      | is open                 |
 *            +-------------------------+                  +-------------------------+
 *                         |                                            |
 *                         | no update is open                          | REJECT written
 *                         v                                            |
 *            +-------------------------+                               |
 *  more  +-->| Writing                 |                               |
 *  chunks|   | writes one full batch   |                               |
 *        +---| of chunks per step      |                               |
 *            +-------------------------+                               |
 *                         |                                            |
 *                         | last chunk appended                        |
 *                         v                                            v
 *            +--------------------------------------------------------------------+
 *            | AwaitingOutcome                                                    |
 *            | polls the Hub event until the engine finished it                   |
 *            +--------------------------------------------------------------------+
 *                         |                                            |
 *                         | APPLIED or REJECTED                        | own update discarded
 *                         v                                            v (ERROR or CANCELED)
 *                 Answered(report)                              starts over: splits again
 *                                                               under a new update ID, back
 *                                                               to Received or Rejecting
 *
 * Received and Rejecting answer at once if the Hub event is already finished.
 * }</pre>
 *
 * <ol>
 *   <li>{@link #start}: splits the change set into the chunks of an update, or rejects it if that
 *       is not possible.
 *   <li>{@link Received}: reports the change set at once if the engine already finished it; waits
 *       while an update is open; rejects it if a chunk does not fit into an empty batch, before any
 *       chunk is written; otherwise starts writing.
 *   <li>{@link Writing}: writes as many chunks as fit into one batch; the rest follow in the next
 *       step, at once.
 *   <li>{@link Rejecting}: writes the {@code REJECT} command for a change set the engine cannot
 *       write as an update, once no update is open.
 *   <li>{@link AwaitingOutcome}: polls the Hub event state until the engine finished the change
 *       set, and reports it; starts over if the engine discarded the update of the task.
 * </ol>
 *
 * <p>Every chunk is written once. The Hub event state holds how far the engine handled each change
 * set, by its Hub sequence. An applied or rejected change set is reported. If the engine discards
 * the update the task wrote, as it failed or was canceled, the task starts over: it splits the
 * change set again under a new update ID, and Hub's sequence does not move. The Hub event does not
 * tell which attempt failed, so the task compares its update ID with the one the policy update
 * state discarded last; a failure of an earlier attempt is not its own.
 *
 * <p>The state may hold records that are not committed yet, so a report can reach Hub before its
 * change set is committed. If the leader changes in between, the new leader starts from the last
 * change set it has finished, receives the change set again, and reports it once more; applying it
 * is deterministic, so the report is the same.
 *
 * <p>A task that is dropped while its update is open but not complete, or while its chunks are not
 * processed yet, leaves the next task of the change set waiting: that task waits for the open
 * update to end, or for the outcome of chunks that never arrive. A task is dropped on a pause and
 * resume, a failed cycle, a leader change, or a write lost under backpressure. Nothing cancels such
 * an update yet.
 */
@NullMarked
public final class PolicyChangeSetHandler implements HubEventHandler<PolicyChangeSetEvent> {

  /** How long until the next step looks at the state again, when nothing changed. */
  static final Duration POLL_INTERVAL = Duration.ofSeconds(1);

  private static final Logger LOG = LoggerFactory.getLogger(PolicyChangeSetHandler.class);

  private final HubEventState hubEventState;
  private final PolicyUpdateState policyUpdateState;
  private final PolicyChangeSetSplitter splitter;
  private final Supplier<String> updateIds;

  PolicyChangeSetHandler(
      final HubEventState hubEventState,
      final PolicyUpdateState policyUpdateState,
      final PolicyChangeSetSplitter splitter,
      final Supplier<String> updateIds) {
    this.hubEventState = hubEventState;
    this.policyUpdateState = policyUpdateState;
    this.splitter = splitter;
    this.updateIds = updateIds;
  }

  /** The handler that partition 1 uses, with chunks of the default size and random update IDs. */
  public static PolicyChangeSetHandler create(final ScheduledTaskState state) {
    return new PolicyChangeSetHandler(
        state.getHubEventState(),
        state.getPolicyUpdateState(),
        new PolicyChangeSetSplitter(PolicyChangeSetSplitter.DEFAULT_CHUNK_BUDGET),
        () -> UUID.randomUUID().toString());
  }

  @Override
  public Task start(final PolicyChangeSetEvent event) {
    return new ChangeSetTask(receive(event));
  }

  /** Splits the change set into the chunks of an update, or rejects it if that is not possible. */
  private Phase receive(final PolicyChangeSetEvent event) {
    final var updateId = updateIds.get();
    final var chunks = splitter.split(event.payload(), event.sequence(), updateId);
    if (chunks.isLeft()) {
      return rejecting(event, updateId, chunks.getLeft());
    }
    return new Received(event, chunks.get());
  }

  private Step startWriting(final TaskResultBuilder resultBuilder, final Received received) {
    final var event = received.event();
    final var finished = finishedEvent(event.sequence());
    if (finished.isPresent()) {
      return report(finished.get());
    }

    if (policyUpdateState.getOpenUpdate().isPresent()) {
      // wait until the open update ends; if it is an earlier attempt at this change set, the change
      // set is then finished, and reported instead of written again
      return Step.pending(received, POLL_INTERVAL);
    }

    // the batch is still empty here; once a chunk is written, the update can no longer be rejected
    // without leaving the engine with an open update that never gets its missing chunks
    final var tooLarge = firstChunkTooLargeForABatch(resultBuilder, received.chunks());
    if (tooLarge.isPresent()) {
      return Step.pending(
          rejecting(
              event,
              received.updateId(),
              "Chunk %d of policy update '%s' is too large to be written"
                  .formatted(tooLarge.get(), received.updateId())),
          Duration.ZERO);
    }

    return write(resultBuilder, new Writing(received, 0, false));
  }

  private static Optional<Integer> firstChunkTooLargeForABatch(
      final TaskResultBuilder emptyBatch, final List<PolicyUpdateRecord> chunks) {
    for (int index = 0; index < chunks.size(); index++) {
      if (!emptyBatch.canAppendRecords(
          List.of(chunks.get(index)), FollowUpCommandMetadata.empty())) {
        return Optional.of(index);
      }
    }
    return Optional.empty();
  }

  private Step write(final TaskResultBuilder resultBuilder, final Writing writing) {
    final var update = writing.update();
    final var chunks = update.chunks();
    int next = writing.nextChunk();
    while (next < chunks.size()) {
      if (!resultBuilder.appendCommandRecord(PolicyUpdateIntent.APPEND_CHUNK, chunks.get(next))) {
        if (next == writing.nextChunk()) {
          // startWriting checked that every chunk fits into an empty batch; rejecting now would
          // leave the chunks written so far open in the engine, so keep trying
          if (!writing.stuckLogged()) {
            LOG.error(
                "Chunk {} of policy update '{}' does not fit into an empty batch; retrying every {}",
                next,
                update.updateId(),
                POLL_INTERVAL);
          }
          return Step.pending(new Writing(update, next, true), POLL_INTERVAL);
        }
        return Step.pending(new Writing(update, next, false), Duration.ZERO);
      }
      next++;
    }
    return Step.pending(new AwaitingOutcome(update.event(), update.updateId()), POLL_INTERVAL);
  }

  private static Rejecting rejecting(
      final PolicyChangeSetEvent event, final String updateId, final String reason) {
    final var changeSet = event.payload();
    final var reject =
        new PolicyUpdateRecord()
            .setPolicyId(changeSet.policyId())
            .setBasePolicyVersion(changeSet.basePolicyVersion())
            .setPolicyVersion(changeSet.policyVersion())
            .setSeqNo(event.sequence())
            .setUpdateId(updateId)
            .setErrorMessage(reason);
    return new Rejecting(event, reject, false);
  }

  /** Writes the command that finishes the change set as rejected, once no update is open. */
  private Step reject(final TaskResultBuilder resultBuilder, final Rejecting rejecting) {
    final var event = rejecting.event();
    final var finished = finishedEvent(event.sequence());
    if (finished.isPresent()) {
      return report(finished.get());
    }
    if (policyUpdateState.getOpenUpdate().isPresent()) {
      // the engine rejects the command while an update is open
      return Step.pending(rejecting, POLL_INTERVAL);
    }

    final var reject = rejecting.reject();
    if (!resultBuilder.appendCommandRecord(PolicyUpdateIntent.REJECT, reject)) {
      if (!rejecting.stuckLogged()) {
        LOG.error(
            "Command to reject Hub sequence {} does not fit into an empty batch; retrying every {}",
            event.sequence(),
            POLL_INTERVAL);
      }
      return Step.pending(new Rejecting(event, reject, true), POLL_INTERVAL);
    }
    LOG.debug("Reject Hub sequence {}: {}", event.sequence(), reject.getErrorMessage());
    return Step.pending(new AwaitingOutcome(event, null), POLL_INTERVAL);
  }

  private Step awaitOutcome(final AwaitingOutcome awaiting) {
    final var seqNo = awaiting.event().sequence();
    final var event = event(seqNo);
    if (event.isPresent() && event.get().status().isFinished()) {
      return report(event.get());
    }

    final var updateId = awaiting.updateId();
    if (updateId != null
        && policyUpdateState.getLastDiscardedUpdateId().filter(updateId::equals).isPresent()) {
      LOG.warn(
          "Policy update '{}' of Hub sequence {} is discarded; handle it again: {}",
          updateId,
          seqNo,
          event.map(HubEvent::reason).orElse(null));
      return Step.pending(receive(awaiting.event()), Duration.ZERO);
    }
    return Step.pending(awaiting, POLL_INTERVAL);
  }

  /** Answers the change set with the report of how the engine finished it. */
  private static Step report(final HubEvent finished) {
    if (finished.status() == HubEventStatus.REJECTED) {
      LOG.warn("Report Hub sequence {} as rejected: {}", finished.seqNo(), finished.reason());
    }
    return new Step(null, new Answered(HubReports.of(finished).orElseThrow()));
  }

  /** The Hub event of the sequence, if the engine received it and still stores it. */
  private Optional<HubEvent> event(final long seqNo) {
    return hubEventState
        .getLast()
        .filter(event -> event.seqNo() == seqNo)
        .or(() -> hubEventState.getLastFinished().filter(event -> event.seqNo() == seqNo));
  }

  private Optional<HubEvent> finishedEvent(final long seqNo) {
    return event(seqNo).filter(event -> event.status().isFinished());
  }

  /** What a task does with its change set; see the class documentation. */
  sealed interface Phase {}

  /**
   * A change set is delivered and split into the chunks of an update; none of them is written yet.
   *
   * @param event the change set, which is reported once the engine finished it
   * @param chunks the chunks of the update in index order
   */
  record Received(PolicyChangeSetEvent event, List<PolicyUpdateRecord> chunks) implements Phase {

    String updateId() {
      return chunks.getFirst().getUpdateId();
    }
  }

  /**
   * Some chunks of the update are written.
   *
   * @param update the update
   * @param nextChunk the index of the next chunk to write
   * @param stuckLogged whether the task logged that the next chunk does not fit into a batch
   */
  record Writing(Received update, int nextChunk, boolean stuckLogged) implements Phase {}

  /**
   * A change set the engine cannot write as an update; the command that rejects it is still to be
   * written.
   *
   * @param event the change set
   * @param reject the command that rejects it, with the reason
   * @param stuckLogged whether the task logged that the command does not fit into a batch
   */
  record Rejecting(PolicyChangeSetEvent event, PolicyUpdateRecord reject, boolean stuckLogged)
      implements Phase {}

  /**
   * Everything for the change set is written; the task waits until the engine finished it.
   *
   * @param event the change set
   * @param updateId the ID of the update the task wrote; {@code null} for a rejection
   */
  record AwaitingOutcome(PolicyChangeSetEvent event, @Nullable String updateId) implements Phase {}

  /**
   * The outcome of a step: the phase of the next step, if the task is not done, and the progress.
   */
  private record Step(@Nullable Phase next, Progress progress) {

    static Step pending(final Phase next, final Duration delay) {
      return new Step(next, new Pending(delay));
    }
  }

  /** Handles one change set, from its first phase until it is answered. */
  private final class ChangeSetTask implements Task {

    private @Nullable Phase phase;

    private ChangeSetTask(final Phase first) {
      phase = first;
    }

    @Override
    public Progress step(final TaskResultBuilder resultBuilder) {
      final var current = Objects.requireNonNull(phase, "the task is done");
      final var step =
          switch (current) {
            case final Received received -> startWriting(resultBuilder, received);
            case final Writing writing -> write(resultBuilder, writing);
            case final Rejecting rejecting -> reject(resultBuilder, rejecting);
            case final AwaitingOutcome awaiting -> awaitOutcome(awaiting);
          };
      phase = step.next();
      return step.progress();
    }
  }
}
