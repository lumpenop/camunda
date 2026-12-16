/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.backup.maintenance;

import static io.camunda.zeebe.backup.api.BackupStatusCode.COMPLETED;
import static io.camunda.zeebe.backup.api.BackupStatusCode.DELETED;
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
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.constraints.IntRange;
import net.jqwik.api.constraints.Size;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

final class RetentionSweepTest {
  private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
  private static final UUID ROOT = new UUID(0, 1);
  private static final Duration GRACE = Duration.ofMinutes(5);
  private static final String SST = "000007.sst";

  // Each minute, archive a snapshot, stream three more entries, then take or delete a backup.
  // Two records per index make position/index mix-ups observable, including across forks.
  @Property(tries = 80)
  void shouldKeepExactlyTheRestorableSuffix(
      @ForAll @Size(min = 2, max = 7) final List<@IntRange(min = 0, max = 7) Integer> steps,
      @ForAll final boolean legacy,
      @ForAll @IntRange(min = 5, max = 12) final int graceMinutes) {
    // given
    final var log = new Log();
    final var expected = new HashSet<String>();
    expected.add(LOG_ID.historyManifestKey(ROOT));
    final var segments = new ArrayList<String>();
    final var dead = new UUID(2, 0);
    log.history(HistoryManifest.root(dead, 1, START.minusSeconds(1)));
    log.segment(dead, 1);
    final int sweepMinute = 12;
    final int lastAged = Math.min(steps.size() - 1, sweepMinute - graceMinutes);
    // A fork after the cutoff has no aged snapshot of its own yet.
    final boolean freshFork =
        steps.subList(lastAged + 1, steps.size()).stream().anyMatch(a -> (a & 1) != 0);
    final int anchor = freshFork ? 0 : lastAged;
    UUID history = ROOT;
    int first = legacy || freshFork ? 0 : Integer.MAX_VALUE;
    if (legacy) {
      log.backup(Optional.empty(), Optional.empty(), 2, 1, COMPLETED);
    }
    for (int i = 0; i < steps.size(); i++) {
      log.now = START.plus(Duration.ofMinutes(i));
      final int action = steps.get(i);
      final int index = i * 3 + 1;
      if ((action & 1) != 0) {
        final var child = new UUID(1, index);
        log.history(
            HistoryManifest.fork(
                child, 1, history, index - 1, 2L * (index - 1), START.plusSeconds(index)));
        expected.add(LOG_ID.historyManifestKey(child));
        history = child;
      }
      final var snapshot = log.snapshot(history, index, index * 2L);
      final boolean deleted = (action & 2) != 0;
      if (!deleted || i >= anchor) {
        expected.addAll(SnapshotArchive.objectKeys(LOG_ID, snapshot));
        first = Math.min(first, index);
      }
      for (int n = index; n <= index + 2; n++) {
        segments.add(log.segment(history, n));
      }
      if ((action & 4) != 0) {
        final var incomplete = LOG_ID.snapshotPrefix(id(index + 1)) + SST;
        log.store.put(incomplete, new byte[0]);
        if (i > lastAged) {
          expected.add(incomplete);
        }
      }
      log.backup(
          Optional.of(history),
          Optional.of(snapshot.snapshotId()),
          2L * (index + 2),
          2L * index + 1,
          deleted ? DELETED : COMPLETED);
    }
    expected.addAll(segments.subList(first, segments.size()));

    // when
    final var result =
        log.sweep(Duration.ofMinutes(graceMinutes), START.plus(Duration.ofMinutes(sweepMinute)));

    // then
    assertThat(result.brokenBackups()).isEmpty();
    assertThat(log.keys()).containsExactlyInAnyOrderElementsOf(expected);
    final var reader = new BackupLogView(log.store);
    for (final var status : log.statuses) {
      final var descriptor = status.descriptor().orElseThrow();
      if (status.statusCode() == COMPLETED && descriptor.historyId().isPresent()) {
        final var manifest =
            new SnapshotArchive(log.store)
                .getManifest(LOG_ID, descriptor.snapshotId().orElseThrow())
                .orElseThrow();
        final var restored = new ArrayList<Long>();
        reader.streamUntilPosition(
            LOG_ID,
            descriptor.historyId().orElseThrow(),
            legacy ? 2 : manifest.index() + 1,
            descriptor.checkpointPosition(),
            e -> restored.add(e.index()));
        assertThat(restored.getLast() * 2).isEqualTo(descriptor.checkpointPosition());
      }
    }
  }

  @Property(tries = 20)
  void shouldReportEachBrokenBackupWithoutDeleting(
      @ForAll @IntRange(min = 2, max = 6) final int missing, @ForAll final boolean removeManifest) {
    // given
    final var log = new Log();
    final var snapshot = log.snapshot(ROOT, 1, 2);
    for (int i = 1; i <= 6; i++) {
      if (removeManifest || i != missing) {
        log.segment(ROOT, i);
      }
    }
    if (removeManifest) {
      log.store.delete(LOG_ID.snapshotManifestKey(snapshot.snapshotId()));
    }
    for (int i = 2; i <= 6; i++) {
      log.backup(Optional.of(ROOT), Optional.of(snapshot.snapshotId()), i * 2L, 3, COMPLETED);
    }
    log.store.put(LOG_ID.snapshotPrefix(id(9)) + SST, new byte[0]);
    final var before = log.keys();

    // when
    final var result = log.sweep();

    // then
    assertThat(result.brokenBackups())
        .containsExactlyElementsOf(
            log.statuses.stream()
                .filter(s -> removeManifest || s.id().checkpointId() >= missing * 2L)
                .map(BackupStatus::id)
                .toList());
    assertThat(log.keys()).isEqualTo(before);
  }

  @Test
  void shouldReclaimSupersededSnapshotsAndLogWhileUploadsOutpaceGrace() {
    // given: snapshots every five minutes, with a lagging exporter on the newest
    final var log = new Log();
    final var segments = new ArrayList<String>();
    final var expected = new HashSet<String>();
    expected.add(LOG_ID.historyManifestKey(ROOT));
    for (int i = 1; i <= 5; i++) {
      log.now = START.plus(Duration.ofMinutes(5L * i));
      segments.add(log.segment(ROOT, i));
      final var snapshot = log.snapshot(ROOT, i, i == 5 ? 4 : 2L * i);
      if (i >= 3) {
        expected.addAll(SnapshotArchive.objectKeys(LOG_ID, snapshot));
      }
    }

    // when
    final var result = log.sweep(Duration.ofMinutes(10), log.now);

    // then: snapshot 3 has aged, but snapshot 5 still needs position 5 at index 3
    assertThat(result.snapshots()).isEqualTo(2);
    assertThat(result.segments()).isEqualTo(2);
    expected.addAll(segments.subList(2, 5));
    assertThat(log.keys()).containsExactlyInAnyOrderElementsOf(expected);
  }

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
    final var deletes = log.trackDeletes();

    // when
    log.sweep();
    assertThat(deletes).isEmpty();
    log.now = log.now.plusSeconds(30);
    log.snapshot(ROOT, 0, 0);
    final var result = log.sweep(GRACE, START.plus(GRACE.multipliedBy(2)));

    // then
    assertThat(result.snapshots()).isOne();
    assertThat(deletes).containsExactly(oldKeys.getLast(), oldKeys.getFirst());
    assertThat(log.keys()).contains(segment);
    assertThat(log.keys()).containsAll(SnapshotArchive.objectKeys(LOG_ID, newer));
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void shouldProtectLaggingExportersAndPendingSnapshots(final boolean prepared) {
    // given
    final var log = new Log();
    final var pending = log.snapshot(ROOT, 1, 2);
    final var backup = log.snapshot(ROOT, 4, 2);
    final var segments = new ArrayList<String>();
    for (int i = 1; i <= 5; i++) {
      segments.add(log.segment(ROOT, i));
    }
    log.backup(Optional.of(ROOT), Optional.of(backup.snapshotId()), 10, 9, COMPLETED);
    log.backup(
        prepared ? Optional.of(ROOT) : Optional.empty(),
        prepared ? Optional.of(pending.snapshotId()) : Optional.empty(),
        12,
        3,
        IN_PROGRESS);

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
            LOG_ID.snapshotManifestKey("0-future"),
            incomplete + "other.checksum",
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
    // The fresh key sorts after 0.sst but before the rest, including the next page.
    log.store.put(incomplete + SST, new byte[0]);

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
  void shouldNotReportBackupsCompletedAfterTheSnapshotListingAsBroken() {
    // given
    final var log = new Log();
    log.snapshot(ROOT, 1, 2);
    log.now = START.plus(GRACE);
    log.wrap(
        new ForwardingObjectStore(log.store) {
          @Override
          public List<StoredObject> list(
              final String prefix, final String cursor, final int limit) {
            final var page = super.list(prefix, cursor, limit);
            if (prefix.equals(LOG_ID.snapshotsPrefix())) {
              final var snapshot = log.snapshot(ROOT, 2, 4);
              log.segment(ROOT, 3);
              log.backup(Optional.of(ROOT), Optional.of(snapshot.snapshotId()), 6, 5, COMPLETED);
            }
            return page;
          }
        });

    // when / then
    assertThat(log.sweep().brokenBackups()).isEmpty();
    assertThat(log.keys()).contains(LOG_ID.snapshotManifestKey(id(2)));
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
        .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("backup list failed")))
        .thenReturn(CompletableFuture.completedFuture(List.of()));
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
    final var deletes = log.trackDeletes();
    assertThat(log.sweep().histories()).isEqualTo(2);
    assertThat(deletes)
        .containsSubsequence(LOG_ID.historyManifestKey(fork), LOG_ID.historyManifestKey(ROOT));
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
  void shouldProtectAllHistoriesUntilPreparationIdentifiesTheFork() {
    // given
    final var log = new Log();
    final var fork = new UUID(1, 1);
    log.history(HistoryManifest.fork(fork, 1, ROOT, 1, 2, START));
    log.history(HistoryManifest.root(new UUID(2, 1), 1, START.plusSeconds(1)));
    log.segment(ROOT, 1);
    log.segment(fork, 2);
    log.backup(Optional.empty(), Optional.empty(), 6, 1, IN_PROGRESS);
    final var before = log.keys();

    // when / then
    log.sweep();
    assertThat(log.keys()).isEqualTo(before);
  }

  @Test
  void shouldNotTrimFromAnAncestorSnapshotUnavailableToTheCoordinator() {
    // given
    final var log = new Log();
    final var child = new UUID(1, 1);
    log.history(HistoryManifest.fork(child, 1, ROOT, 1, 2, START));
    log.segment(child, 2);
    log.snapshot(ROOT, 1, 2);
    final var first = log.segment(ROOT, 1);

    // when / then
    log.sweep();
    assertThat(log.keys()).contains(first);
  }

  @Test
  void shouldKeepTheLogFromPositionOneForAnExporterAtZero() {
    // given
    final var log = new Log();
    log.snapshot(ROOT, 4, 0);
    for (int i = 1; i <= 5; i++) {
      log.segment(ROOT, i);
    }

    // when / then
    assertThat(log.sweep().segments()).isZero();
  }

  @Test
  void shouldKeepReplayAndExporterLogForALateLowerIndexUpload() {
    // given
    final var log = new Log();
    log.snapshot(ROOT, 4, 8);
    final var obsolete = log.segment(ROOT, 1);
    final var exporter = log.segment(ROOT, 2);
    final var replay = log.segment(ROOT, 3);
    log.segment(ROOT, 4);
    log.segment(ROOT, 5);
    log.now = START.plus(GRACE);
    log.snapshot(ROOT, 2, 2);

    // when / then
    log.sweep();
    assertThat(log.keys()).contains(exporter, replay).doesNotContain(obsolete);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void shouldSkipAnExpiredUploadRetriedAfterInventory(final boolean completed) {
    // given
    final var log = new Log();
    final var file = LOG_ID.snapshotPrefix(id(1)) + SST;
    log.store.put(file, new byte[0]);
    log.now = START.plus(GRACE);
    log.wrap(
        new ForwardingObjectStore(log.store) {
          @Override
          public List<StoredObject> list(
              final String prefix, final String cursor, final int limit) {
            final var page = super.list(prefix, cursor, limit);
            if (prefix.equals(LOG_ID.snapshotsPrefix())) {
              if (completed) {
                log.snapshot(ROOT, 1, 2);
              } else {
                log.store.put(file, new byte[0]);
              }
            }
            return page;
          }
        });

    // when / then
    assertThat(log.sweep().incompleteUploads()).isZero();
    assertThat(log.keys()).contains(file);
    if (completed) {
      assertThat(log.keys()).contains(LOG_ID.snapshotManifestKey(id(1)));
    }
  }

  @Test
  void shouldSkipAPartialListingOfAnAgedCompleteSnapshot() {
    // given: only the recheck sees the commit marker
    final var log = new Log();
    final var snapshot = log.snapshot(ROOT, 1, 2);
    log.wrap(
        new ForwardingObjectStore(log.store) {
          @Override
          public List<StoredObject> list(
              final String prefix, final String cursor, final int limit) {
            final var page = super.list(prefix, cursor, limit);
            return prefix.equals(LOG_ID.snapshotsPrefix()) ? List.of(page.getFirst()) : page;
          }
        });

    // when / then
    assertThat(log.sweep().incompleteUploads()).isZero();
    assertThat(log.keys()).containsAll(SnapshotArchive.objectKeys(LOG_ID, snapshot));
  }

  @Test
  void shouldReclaimAnOrphanedSnapshotChecksum() {
    // given
    final var log = new Log();
    final var checksum = LOG_ID.snapshotPrefix(id(1)) + id(1) + ".checksum";
    log.store.put(checksum, new byte[0]);

    // when / then
    assertThat(log.sweep().incompleteUploads()).isOne();
    assertThat(log.keys()).doesNotContain(checksum);
  }

  @Test
  void shouldAbortIfAListedCanonicalManifestDisappears() {
    // given
    final var log = new Log();
    log.snapshot(ROOT, 1, 2);
    log.wrap(
        new ForwardingObjectStore(log.store) {
          @Override
          public Optional<byte[]> get(final String key) {
            return key.equals(LOG_ID.snapshotManifestKey(id(1)))
                ? Optional.empty()
                : super.get(key);
          }
        });

    // when / then
    assertThatThrownBy(log::sweep).hasMessageContaining("Snapshot manifest disappeared");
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
      when(backups.list(any()))
          .thenAnswer(ignored -> CompletableFuture.completedFuture(List.copyOf(statuses)));
      history(HistoryManifest.root(ROOT, 1, START));
    }

    void wrap(final ObjectStore objects) {
      when(backups.objectStore()).thenReturn(objects);
    }

    List<String> trackDeletes() {
      final var deletes = new ArrayList<String>();
      wrap(
          new ForwardingObjectStore(store) {
            @Override
            public void delete(final String key) {
              deletes.add(key);
              super.delete(key);
            }
          });
      return deletes;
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
