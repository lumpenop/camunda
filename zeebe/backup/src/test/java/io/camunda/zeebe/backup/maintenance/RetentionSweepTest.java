/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.backup.maintenance;

import static io.camunda.zeebe.backup.api.BackupStatusCode.COMPLETED;
import static io.camunda.zeebe.backup.api.BackupStatusCode.IN_PROGRESS;
import static io.camunda.zeebe.backup.log.TestBackupLog.LOG_ID;
import static io.camunda.zeebe.backup.log.TestBackupLog.entry;
import static io.camunda.zeebe.backup.log.TestBackupLog.put;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.camunda.zeebe.backup.api.BackupStatus;
import io.camunda.zeebe.backup.api.BackupStatusCode;
import io.camunda.zeebe.backup.api.BackupStore;
import io.camunda.zeebe.backup.api.ForwardingObjectStore;
import io.camunda.zeebe.backup.api.InMemoryObjectStore;
import io.camunda.zeebe.backup.api.ObjectStore;
import io.camunda.zeebe.backup.api.StoredObject;
import io.camunda.zeebe.backup.common.BackupDescriptorImpl;
import io.camunda.zeebe.backup.common.BackupIdentifierImpl;
import io.camunda.zeebe.backup.common.BackupStatusImpl;
import io.camunda.zeebe.backup.log.BackupLogView;
import io.camunda.zeebe.backup.segment.BackupSegmentKey;
import io.camunda.zeebe.backup.segment.HistoryManifest;
import io.camunda.zeebe.backup.segment.LogId;
import io.camunda.zeebe.backup.segment.SnapshotManifest;
import io.camunda.zeebe.backup.upload.SnapshotArchive;
import io.camunda.zeebe.protocol.record.value.management.CheckpointType;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

final class RetentionSweepTest {
  private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
  private static final UUID ROOT = new UUID(0, 1);
  private static final Duration GRACE = Duration.ofMinutes(5);
  private static final String SST = "000007.sst";

  @Test
  void shouldGateTheEntireSnapshotByBothManifestTimesAndDeleteMarkerFirst() {
    // given
    final var log = new Log();
    final var old = log.snapshot(ROOT, 1, 2);
    final var oldKeys = SnapshotArchive.objectKeys(LOG_ID, old);
    final var segment = log.segment(ROOT, 1);
    log.now = START.plus(GRACE);
    final var newer = log.snapshot(ROOT, 2, 4);
    log.segment(ROOT, 3);
    log.snapshot(ROOT, 0, 0);
    final var deletes = new ArrayList<String>();
    log.wrap(
        new ForwardingObjectStore(log.store) {
          @Override
          public void delete(final String key) {
            deletes.add(key);
            super.delete(key);
          }
        });

    // when
    log.sweep();
    assertThat(deletes).isEmpty();
    log.now = log.now.plusSeconds(30);
    log.snapshot(ROOT, 0, 0);
    final var result = log.sweep(GRACE, START.plus(GRACE.multipliedBy(2)));

    // then
    assertThat(result.snapshots()).isOne();
    assertThat(deletes).containsExactly(oldKeys.getLast(), oldKeys.getFirst(), segment);
    assertThat(log.keys()).containsAll(SnapshotArchive.objectKeys(LOG_ID, newer));
  }

  @Test
  void shouldProtectLaggingExportersAndPendingSnapshots() {
    // given
    final var log = new Log();
    final var pending = log.snapshot(ROOT, 1, 2);
    final var backup = log.snapshot(ROOT, 4, 2);
    final var segments = new ArrayList<String>();
    for (int i = 1; i <= 5; i++) {
      segments.add(log.segment(ROOT, i));
    }
    log.backup(Optional.of(ROOT), Optional.of(backup.snapshotId()), 10, 9, COMPLETED);
    log.backup(Optional.of(ROOT), Optional.of(pending.snapshotId()), 12, 3, IN_PROGRESS);

    // when
    log.sweep();
    assertThat(log.keys())
        .containsAll(SnapshotArchive.objectKeys(LOG_ID, pending))
        .containsAll(segments);
    log.statuses.removeLast();
    log.sweep();

    // then
    assertThat(log.keys()).doesNotContain(segments.getFirst()).containsAll(segments.subList(1, 5));
  }

  @Test
  void shouldLeaveUnknownFilesAndOtherTenantsUntouchedAcrossPages() {
    // given
    final var log = new Log();
    final var old = log.snapshot(ROOT, 1, 2);
    log.snapshot(ROOT, 3, 6);
    final var incomplete = LOG_ID.snapshotPrefix(id(2));
    final var foreign =
        List.of(
            "contents/1/2/0/000007.sst",
            LOG_ID.snapshotsPrefix() + "hint",
            LOG_ID.snapshotPrefix("future") + SST,
            LOG_ID.snapshotPrefix(old.snapshotId()) + "unknown.bin",
            incomplete + "000001.future",
            incomplete + "nested/" + SST,
            LOG_ID.segmentsPrefix(ROOT) + "unknown.seg",
            LOG_ID.historyManifestKey(ROOT) + ".hint",
            "cluster/tenant/histories/not-a-uuid/1.json");
    foreign.forEach(k -> log.store.put(k, new byte[0]));
    for (final var other :
        List.of(
            new LogId("cluster", "tenant-child", 1),
            new LogId("cluster", "tenant/nested", 1),
            new LogId("cluster", "tenant", 10))) {
      log.store.put(other.historyManifestKey(ROOT), new byte[0]);
      log.store.put(BackupSegmentKey.random(other, ROOT, 1).key(), new byte[0]);
      log.store.put(other.snapshotPrefix(id(2)) + SST, new byte[0]);
    }
    final var expected = new HashSet<>(log.keys());
    expected.removeAll(SnapshotArchive.objectKeys(LOG_ID, old));
    for (int i = 0; i < 1001; i++) {
      log.store.put(incomplete + i + ".sst", new byte[0]);
    }
    log.now = START.plus(GRACE);
    log.store.put(incomplete + "zeebe.metadata", new byte[0]);

    // when
    assertThat(log.sweep().incompleteUploads()).isZero();
    assertThat(log.keys()).hasSize(expected.size() + 1002);
    final var result = log.sweep(GRACE, log.now.plus(GRACE));

    // then
    assertThat(result.incompleteUploads()).isOne();
    assertThat(log.keys()).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void shouldChooseLatestLeafEvenWithNewerAncestorAndFreshDeadSegments() {
    // given
    final var log = new Log();
    final var active = new UUID(-1, 0);
    final var dead = new UUID(1, 0);
    log.history(HistoryManifest.root(ROOT, 1, START.plusSeconds(10)));
    log.history(HistoryManifest.fork(active, 1, ROOT, 1, 2, START));
    log.history(HistoryManifest.fork(dead, 1, ROOT, 1, 2, START));
    log.snapshot(ROOT, 1, 2);
    log.snapshot(dead, 3, 6);
    final var live = log.segment(active, 2);
    log.now = START.plus(GRACE);
    final var recent = log.segment(dead, 3);

    // when
    log.sweep();
    assertThat(log.keys()).contains(recent, LOG_ID.historyManifestKey(dead));
    log.sweep(GRACE, log.now.plus(GRACE));

    // then
    assertThat(log.keys())
        .contains(
            live,
            LOG_ID.historyManifestKey(active),
            LOG_ID.historyManifestKey(ROOT),
            LOG_ID.snapshotManifestKey(id(1)))
        .doesNotContain(recent, LOG_ID.historyManifestKey(dead), LOG_ID.snapshotManifestKey(id(3)));
  }

  @Test
  void shouldAbortBeforeAnyDeletesOnFailedListingOrManifestRead() {
    // given
    final var log = new Log();
    log.snapshot(ROOT, 1, 2);
    log.snapshot(ROOT, 2, 4);
    final var before = log.keys();
    log.wrap(
        new ForwardingObjectStore(log.store) {
          @Override
          public List<StoredObject> list(
              final String prefix, final String cursor, final int limit) {
            if (cursor == null && prefix.equals(LOG_ID.segmentsPrefix(ROOT))) {
              throw new IllegalStateException("list failed");
            }
            return super.list(prefix, cursor, limit);
          }
        });

    // when / then
    assertThatThrownBy(log::sweep).hasMessage("list failed");
    assertThat(log.keys()).isEqualTo(before);
    log.wrap(log.store);
    when(log.backups.list(any()))
        .thenReturn(
            CompletableFuture.failedFuture(new IllegalStateException("backup list failed")));
    assertThatThrownBy(log::sweep).hasRootCauseMessage("backup list failed");
    assertThat(log.keys()).isEqualTo(before);
    log.store.put(LOG_ID.snapshotManifestKey(id(3)), new byte[0]);
    assertThatThrownBy(log::sweep).hasMessageContaining("Failed to parse snapshot manifest");
    assertThat(log.keys()).containsAll(before);
  }

  @Test
  void shouldNotCountTheAbandonedTailOfAParentAsCoverageOnAReferencedFork() {
    // given: the parent object straddles the fork and holds the same positions as the missing child
    final var log = new Log();
    final var fork = new UUID(1, 1);
    final var active = new UUID(1, 2);
    log.history(HistoryManifest.fork(fork, 1, ROOT, 2, 4, START));
    log.history(HistoryManifest.root(active, 1, START.plusSeconds(1)));
    final var snapshot = log.snapshot(ROOT, 1, 2);
    log.snapshot(active, 5, 10);
    put(log.store, ROOT, List.of(entry(2, 3, 2, 1, 8), entry(3, 5, 2, 1, 8)));
    log.backup(Optional.of(fork), Optional.of(snapshot.snapshotId()), 6, 3, COMPLETED);

    // when / then
    assertThat(log.sweep().brokenBackups()).containsExactly(log.statuses.getFirst().id());
    final var child = log.segment(fork, 3);
    assertThat(log.sweep().brokenBackups()).isEmpty();
    assertThat(log.keys())
        .contains(
            child,
            LOG_ID.historyManifestKey(ROOT),
            LOG_ID.historyManifestKey(fork),
            LOG_ID.snapshotManifestKey(snapshot.snapshotId()));
    log.statuses.clear();
    assertThat(log.sweep().histories()).isEqualTo(2);
    assertThat(log.keys())
        .doesNotContain(child, LOG_ID.historyManifestKey(ROOT), LOG_ID.historyManifestKey(fork));
  }

  @Test
  void shouldKeepRecordlessEntriesAfterTheLegacyCheckpointInTheSameSegment() {
    // given: the legacy journal ends at index 2, position 4. Position 5 is at index 4.
    final var log = new Log();
    final var obsolete = log.segment(ROOT, 1);
    put(log.store, ROOT, List.of(entry(2, 3, 2, 1, 8), entry(3, -1, 0, 1, 8)));
    put(log.store, ROOT, List.of(entry(4, 5, 4, 1, 8)));
    log.segment(ROOT, 5);
    final var snapshot = log.snapshot(ROOT, 4, 8);
    log.backup(Optional.empty(), Optional.empty(), 4, 1, COMPLETED);
    log.backup(Optional.of(ROOT), Optional.of(snapshot.snapshotId()), 10, 9, COMPLETED);

    // when
    final var result = log.sweep();

    // then
    assertThat(result.brokenBackups()).isEmpty();
    assertThat(log.keys()).doesNotContain(obsolete);
    final var restored = new ArrayList<Long>();
    new BackupLogView(log.store)
        .streamUntilPosition(LOG_ID, ROOT, 3, 10, e -> restored.add(e.index()));
    assertThat(restored).containsExactly(3L, 4L, 5L);
  }

  @Test
  void shouldKeepFreshSegmentsAndStopAtTheFirstNeededIndex() {
    // given
    final var log = new Log();
    log.snapshot(ROOT, 3, 6);
    final var stale = log.segment(ROOT, 1);
    final var required = log.segment(ROOT, 4);
    log.now = START.plusSeconds(1);
    final var recent = log.segment(ROOT, 2);

    // when
    log.sweep();

    // then
    assertThat(log.keys()).contains(recent, required).doesNotContain(stale);
    log.sweep(GRACE, log.now.plus(GRACE));
    assertThat(log.keys()).contains(required).doesNotContain(recent);
  }

  @Test
  void shouldRejectUnsafeGrace() {
    final var log = new Log();
    assertThatThrownBy(() -> log.sweep(GRACE.minusMillis(1), START))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static String id(final long index) {
    return index + "-1-" + (2 * index) + "-" + (2 * index) + "-0";
  }

  private static final class Log {
    private Instant now = START;
    private final Clock clock = mock(Clock.class);
    private final InMemoryObjectStore store = new InMemoryObjectStore(clock);
    private final BackupStore backups = mock(BackupStore.class);
    private final List<BackupStatus> statuses = new ArrayList<>();

    Log() {
      when(clock.instant()).thenAnswer(ignored -> now);
      wrap(store);
      when(backups.list(any())).thenReturn(CompletableFuture.completedFuture(statuses));
      history(HistoryManifest.root(ROOT, 1, START));
    }

    void wrap(final ObjectStore objects) {
      when(backups.objectStore()).thenReturn(objects);
    }

    void history(final HistoryManifest history) {
      store.put(LOG_ID.historyManifestKey(history.historyId()), history.toJson());
    }

    String segment(final UUID history, final long index) {
      return put(store, history, List.of(entry(index, index * 2 - 1, 2, 1, 8)));
    }

    SnapshotManifest snapshot(final UUID history, final long index, final long exported) {
      final var s =
          new SnapshotManifest(
              id(index),
              index,
              1,
              2 * index,
              exported,
              2 * index,
              2 * index,
              Optional.of(history),
              now,
              List.of(new SnapshotManifest.FileEntry(SST, 0)));
      store.put(LOG_ID.snapshotPrefix(s.snapshotId()) + SST, new byte[0]);
      store.put(LOG_ID.snapshotManifestKey(s.snapshotId()), s.toJson());
      return s;
    }

    void backup(
        final Optional<UUID> history,
        final Optional<String> snapshot,
        final long checkpoint,
        final long first,
        final BackupStatusCode code) {
      final var descriptor =
          new BackupDescriptorImpl(
              snapshot,
              OptionalLong.of(first),
              checkpoint,
              1,
              "8.11",
              START,
              CheckpointType.MANUAL_BACKUP,
              history,
              history.map(h -> LOG_ID.clusterId()),
              history.map(h -> LOG_ID.tenantId()));
      statuses.add(
          new BackupStatusImpl(
              new BackupIdentifierImpl(0, 1, checkpoint),
              Optional.of(descriptor),
              code,
              Optional.empty(),
              Optional.of(now),
              Optional.of(now)));
    }

    List<String> keys() {
      return store.list("", null, 10000).stream().map(StoredObject::key).toList();
    }

    RetentionSweep.Result sweep() {
      return sweep(GRACE, START.plus(GRACE));
    }

    RetentionSweep.Result sweep(final Duration grace, final Instant at) {
      return new RetentionSweep(backups, grace, InstantSource.fixed(at)).sweep(LOG_ID);
    }
  }
}
