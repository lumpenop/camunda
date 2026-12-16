/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.backup.maintenance;

import io.camunda.zeebe.backup.api.BackupDescriptor;
import io.camunda.zeebe.backup.api.BackupIdentifier;
import io.camunda.zeebe.backup.api.BackupIdentifierWildcard.CheckpointPattern;
import io.camunda.zeebe.backup.api.BackupStatus;
import io.camunda.zeebe.backup.api.BackupStatusCode;
import io.camunda.zeebe.backup.api.BackupStore;
import io.camunda.zeebe.backup.api.ObjectStore;
import io.camunda.zeebe.backup.api.StoredObject;
import io.camunda.zeebe.backup.common.BackupIdentifierWildcardImpl;
import io.camunda.zeebe.backup.log.BackupLogCoverage;
import io.camunda.zeebe.backup.log.BackupLogException;
import io.camunda.zeebe.backup.log.BackupLogView;
import io.camunda.zeebe.backup.segment.BackupSegmentKey;
import io.camunda.zeebe.backup.segment.HistoryLineage;
import io.camunda.zeebe.backup.segment.HistoryManifest;
import io.camunda.zeebe.backup.segment.LogId;
import io.camunda.zeebe.backup.segment.SnapshotManifest;
import io.camunda.zeebe.backup.upload.SnapshotArchive;
import io.camunda.zeebe.backup.upload.SnapshotArchive.ArchivedSnapshot;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Blocking, single-partition maintenance. Run off actor threads, at most once concurrently per log.
 * Grace must exceed listing delay and clock skew plus the longest upload or backup preparation.
 * This is not a writer fence: after grace, writers must not reuse a superseded snapshot or restart
 * an abandoned upload under the same keys during deletion. Every listing and manifest read finishes
 * before the first delete; failed deletes are retried next pass.
 */
public final class RetentionSweep {
  private static final Logger LOG = LoggerFactory.getLogger(RetentionSweep.class);
  private static final int PAGE_SIZE = 1000;
  private static final Duration MIN_GRACE = Duration.ofMinutes(5);
  private final BackupStore backups;
  private final ObjectStore store;
  private final BackupLogView view;
  private final BackupLogCoverage coverage;
  private final InstantSource clock;
  private final Duration grace;

  public RetentionSweep(
      final BackupStore backups, final Duration grace, final InstantSource clock) {
    if (grace.compareTo(MIN_GRACE) < 0) {
      throw new IllegalArgumentException("Retention grace must be at least " + MIN_GRACE);
    }
    this.backups = backups;
    store = backups.objectStore();
    view = new BackupLogView(store);
    coverage = new BackupLogCoverage(store);
    this.grace = grace;
    this.clock = clock;
  }

  public Result sweep(final LogId logId) {
    return new Pass(logId, clock.instant().minus(grace)).run();
  }

  /**
   * A nonempty {@code brokenBackups} means the whole pass skipped deletion. Alert on this result:
   * missing manifests or log gaps must be investigated before discarding potential recovery data.
   */
  public record Result(
      int segments,
      int snapshots,
      int incompleteUploads,
      int histories,
      List<BackupIdentifier> brokenBackups) {}

  private record Replay(UUID history, Optional<String> snapshot, OptionalLong firstPosition) {}

  private final class Pass {
    private final LogId logId;
    private final Instant cutoff;
    private final Map<UUID, HistoryManifest> histories = new HashMap<>();
    private final Set<UUID> live = new HashSet<>();
    private final Set<UUID> recent = new HashSet<>();
    private final Map<String, SnapshotManifest> snapshots = new HashMap<>();
    private final Set<String> retained = new HashSet<>();
    private final List<BackupIdentifier> broken = new ArrayList<>();
    private final List<String> segments = new ArrayList<>();
    private final List<String> snapshotKeys = new ArrayList<>();
    private final Map<Replay, Long> verifiedThrough = new HashMap<>();
    private final Map<UUID, Long> starts = new HashMap<>();
    private final Map<UUID, Predicate<SnapshotManifest>> onLineage = new HashMap<>();
    private long oldestNeededIndex = Long.MAX_VALUE;
    private long legacyStart = Long.MAX_VALUE;

    Pass(final LogId logId, final Instant cutoff) {
      this.logId = logId;
      this.cutoff = cutoff;
    }

    Result run() {
      // A backup published during inventory can reference objects we have already scanned past.
      final var wildcard =
          new BackupIdentifierWildcardImpl(
              Optional.empty(), Optional.of(logId.partitionId()), CheckpointPattern.any());
      final var statuses = backups.list(wildcard).join();
      final var historyPrefix = LogId.historiesPrefix(logId.clusterId(), logId.tenantId());
      scan(historyPrefix, this::loadHistory);
      final var inventory = new SnapshotInventory(store, logId, cutoff);
      final var complete = inventory.load();
      complete.forEach(s -> snapshots.put(s.manifest().snapshotId(), s.manifest()));
      statuses.forEach(this::retain);
      if (!broken.isEmpty()) {
        LOG.error(
            "Skipping retention for {}: missing snapshot or log coverage for {}", logId, broken);
        return new Result(0, 0, 0, 0, List.copyOf(broken));
      }
      final var active = HistoryManifest.latest(histories.values());
      int deletedSnapshots = 0;
      if (active.isPresent()) {
        final UUID current = active.get().historyId();
        resolveLineage(current, live::add);
        deletedSnapshots = planSnapshots(complete, current);
        for (final var id : histories.keySet()) {
          scan(logId.segmentsPrefix(id), object -> planSegment(id, object));
        }
      }
      final var dead = deadHistories();
      final var incomplete = inventory.incomplete();
      incomplete.keySet().removeAll(retained);
      // A retry may have refreshed files or published its manifest since the inventory. Check all
      // candidates before the first delete so a failed listing still aborts the whole pass.
      incomplete.keySet().removeIf(id -> !stillIncomplete(id));
      final var result =
          new Result(segments.size(), deletedSnapshots, incomplete.size(), dead.size(), List.of());
      incomplete.values().forEach(this::delete);
      delete(snapshotKeys);
      delete(segments);
      delete(dead);
      LOG.info("Retention for {}: {}", logId, result);
      return result;
    }

    private boolean stillIncomplete(final String id) {
      final var marker = logId.snapshotManifestKey(id);
      return scan(
          logId.snapshotPrefix(id),
          object -> !object.key().equals(marker) && !object.lastModified().isAfter(cutoff));
    }

    private void retain(final BackupStatus status) {
      if (status.statusCode() != BackupStatusCode.COMPLETED
          && status.statusCode() != BackupStatusCode.IN_PROGRESS) {
        return;
      }
      final var descriptor = status.descriptor().orElseThrow();
      final var history = descriptor.historyId();
      if (history.isPresent()
          && (!descriptor.clusterId().orElseThrow().equals(logId.clusterId())
              || !descriptor.tenantId().orElseThrow().equals(logId.tenantId()))) {
        return;
      }
      if (status.statusCode() == BackupStatusCode.IN_PROGRESS) {
        // Initial streaming manifests may not yet be stamped with their history.
        if (history.isEmpty()) {
          live.addAll(histories.keySet());
        } else {
          resolveLineage(history.get(), live::add);
        }
        protectPending(descriptor);
        return;
      }
      if (history.isEmpty()) {
        // Range metadata is asynchronous. Even before the first streaming backup is published,
        // its bridge from a retained legacy checkpoint may already be in the store.
        // Restore appends at the next index. The object holding the checkpoint may also hold
        // recordless Raft entries before the next record, invisible in the position range.
        legacyStart = Math.min(legacyStart, descriptor.checkpointPosition());
        return;
      }
      final UUID id = history.get();
      if (!histories.containsKey(id)) {
        throw new IllegalStateException(
            "Missing history manifest: " + logId.historyManifestKey(id));
      }
      descriptor.snapshotId().ifPresent(retained::add);
      try {
        if (!resolve(descriptor, id)) {
          broken.add(status.id());
        }
      } catch (final BackupLogException e) {
        if (e.isStoreFailure()) {
          throw e;
        }
        broken.add(status.id());
      }
    }

    private void protectPending(final BackupDescriptor descriptor) {
      // Before preparation finishes the selected snapshot and first position can both be unknown.
      oldestNeededIndex = 1;
      if (descriptor.snapshotId().isPresent()) {
        retained.add(descriptor.snapshotId().get());
      } else {
        snapshots.values().stream()
            .filter(s -> s.isBefore(descriptor.checkpointPosition()))
            .map(SnapshotManifest::snapshotId)
            .forEach(retained::add);
      }
    }

    private boolean resolve(final BackupDescriptor descriptor, final UUID id) {
      // Backups arrive newest first and often reuse the very same snapshot for hours. An
      // already verified chain covers every earlier checkpoint with the same replay start.
      final var replay = new Replay(id, descriptor.snapshotId(), descriptor.firstLogPosition());
      final long checkpoint = descriptor.checkpointPosition();
      final var snapshot =
          descriptor
              .snapshotId()
              .map(snapshots::get)
              .filter(s -> s.isBefore(checkpoint) && onLineage(id).test(s));
      if (descriptor.snapshotId().isPresent() && snapshot.isEmpty()) {
        return false;
      }
      if (verifiedThrough.getOrDefault(replay, -1L) >= checkpoint) {
        return true;
      }
      long from = 1;
      if (snapshot.isPresent()) {
        from = snapshot.get().index() + 1;
        final long position =
            Math.min(
                descriptor.firstLogPosition().orElse(Long.MAX_VALUE), exportStart(snapshot.get()));
        if (from > 1 && position < Long.MAX_VALUE) {
          from = view.streamStartTowardPosition(logId, id, position, from);
        }
      }
      starts.merge(id, from, Math::min);
      if (!coverage.reaches(logId, resolveLineage(id, live::add), histories, from, checkpoint)) {
        return false;
      }
      verifiedThrough.put(replay, checkpoint);
      return true;
    }

    private Predicate<SnapshotManifest> onLineage(final UUID id) {
      return onLineage.computeIfAbsent(id, history -> view.snapshotsOnLineage(logId, history));
    }

    private long exportStart(final SnapshotManifest snapshot) {
      final long exported = snapshot.minExportedPosition();
      return exported >= 0 && exported < Long.MAX_VALUE ? exported + 1 : Long.MAX_VALUE;
    }

    private int planSnapshots(final List<ArchivedSnapshot> complete, final UUID current) {
      final boolean hasAnchor = retainActiveSnapshots(complete, current);
      int count = 0;
      for (final var snapshot : complete) {
        final var manifest = snapshot.manifest();
        if (retained.contains(manifest.snapshotId()) || snapshot.lastModified().isAfter(cutoff)) {
          continue;
        }
        if (hasAnchor
            || manifest
                .historyId()
                .filter(id -> !live.contains(id) && !recent.contains(id))
                .isPresent()) {
          // Archive.delete also deletes unknown siblings. Only the manifest owns these keys;
          // objectKeys puts the commit marker last, so reverse them for deletion.
          snapshotKeys.addAll(SnapshotArchive.objectKeys(logId, manifest).reversed());
          count++;
        }
      }
      return count;
    }

    private boolean retainActiveSnapshots(
        final List<ArchivedSnapshot> complete, final UUID current) {
      final var active = onLineage(current);
      long position = legacyStart;
      boolean hasAnchor = false;
      // Only current-history or untagged snapshots are selectable by the coordinator. A fresh
      // upload can have a lower index than the first aged candidate and still need older log.
      for (final var snapshot : complete) {
        final var manifest = snapshot.manifest();
        if (!active.test(manifest)) {
          continue;
        }
        if (!snapshot.lastModified().isAfter(cutoff)) {
          if (hasAnchor || !manifest.historyId().orElse(current).equals(current)) {
            continue;
          }
          retained.add(manifest.snapshotId());
          hasAnchor = true;
        }
        starts.merge(current, manifest.index() + 1, Math::min);
        position = Math.min(position, exportStart(manifest));
      }
      if (hasAnchor) {
        retainLog(current, position);
      } else {
        oldestNeededIndex = 1;
      }
      return hasAnchor;
    }

    private void retainLog(final UUID current, final long activeStart) {
      for (final var entry : starts.entrySet()) {
        if (oldestNeededIndex == 1) {
          return;
        }
        final UUID history = entry.getKey();
        final long position = history.equals(current) ? activeStart : legacyStart;
        oldestNeededIndex =
            Math.min(oldestNeededIndex, rewind(history, position, entry.getValue()));
      }
    }

    private long rewind(final UUID id, final long position, final long from) {
      if (position == Long.MAX_VALUE || from == 1) {
        return from;
      }
      try {
        return view.streamStartTowardPosition(logId, id, position, from);
      } catch (final BackupLogException e) {
        if (e.isStoreFailure()) {
          throw e;
        }
        // A pending tail or a discontinuous legacy range cannot prove earlier objects obsolete.
        return 1;
      }
    }

    private boolean loadHistory(final StoredObject object) {
      final var key = object.key();
      final int slash = key.lastIndexOf('/');
      if (!key.endsWith("/" + logId.partitionId() + ".json") || slash < 36) {
        return true;
      }
      final UUID id;
      try {
        id = UUID.fromString(key.substring(slash - 36, slash));
      } catch (final IllegalArgumentException ignored) {
        return true;
      }
      if (!logId.historyManifestKey(id).equals(key)) {
        return true;
      }
      try {
        final var manifest = HistoryManifest.fromJson(store.get(key).orElseThrow());
        if (!id.equals(manifest.historyId()) || manifest.partitionId() != logId.partitionId()) {
          throw new IllegalStateException("History manifest does not match " + key);
        }
        histories.put(id, manifest);
        if (object.lastModified().isAfter(cutoff)) {
          recent.add(id);
        }
      } catch (final IOException e) {
        throw new UncheckedIOException("Cannot load " + key, e);
      }
      return true;
    }

    // Visit every ancestor, including forks that contribute no indices to the resolved stretches.
    private HistoryLineage resolveLineage(final UUID id, final Consumer<UUID> visit) {
      try {
        return HistoryLineage.resolve(
            id,
            logId.partitionId(),
            Long.MAX_VALUE,
            (history, partition) -> {
              visit.accept(history);
              return histories.get(history);
            });
      } catch (final IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private boolean planSegment(final UUID id, final StoredObject object) {
      final var key = BackupSegmentKey.tryParse(object.key());
      if (key.isEmpty()) {
        return true;
      }
      if (live.contains(id) && key.get().lastIndex() >= oldestNeededIndex) {
        return false;
      }
      if (object.lastModified().isAfter(cutoff)) {
        recent.add(id);
      } else {
        segments.add(object.key());
      }
      return true;
    }

    private List<String> deadHistories() {
      recent.forEach(id -> resolveLineage(id, live::add));
      // Resolution walks to the root. Move even shared ancestors behind their children
      // so an interrupted delete never leaves a dangling parent reference.
      final var childrenFirst = new LinkedHashSet<UUID>();
      for (final var id : histories.keySet()) {
        if (!live.contains(id) && !childrenFirst.contains(id)) {
          resolveLineage(id, childrenFirst::addLast);
        }
      }
      childrenFirst.removeAll(live);
      return childrenFirst.stream().map(logId::historyManifestKey).toList();
    }

    private boolean scan(final String prefix, final Predicate<StoredObject> visit) {
      String cursor = null;
      while (true) {
        final var page = store.list(prefix, cursor, PAGE_SIZE);
        for (final var object : page) {
          if (!visit.test(object)) {
            return false;
          }
        }
        if (page.size() < PAGE_SIZE) {
          return true;
        }
        cursor = page.getLast().key();
      }
    }

    private void delete(final List<String> keys) {
      keys.forEach(store::delete);
      if (!keys.isEmpty()) {
        LOG.info(
            "Deleted {} objects in [{} .. {}]",
            keys.size(),
            keys.stream().min(ObjectStore::compareKeysUtf8).orElseThrow(),
            keys.stream().max(ObjectStore::compareKeysUtf8).orElseThrow());
      }
    }
  }
}
