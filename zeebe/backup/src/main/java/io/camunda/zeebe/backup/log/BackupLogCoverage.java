/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.backup.log;

import io.camunda.zeebe.backup.api.ObjectStore;
import io.camunda.zeebe.backup.log.SegmentListing.Selection;
import io.camunda.zeebe.backup.segment.HistoryLineage;
import io.camunda.zeebe.backup.segment.HistoryManifest;
import io.camunda.zeebe.backup.segment.LogId;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Tail-only counterpart of BackupLogView.streamUntilPosition for retention planning. */
public final class BackupLogCoverage {
  private final RetryingObjectReader reader;
  private final SegmentProber prober;

  public BackupLogCoverage(final ObjectStore store) {
    reader = new RetryingObjectReader(store, Thread::sleep);
    prober = new SegmentProber(reader, Runnable::run);
  }

  /**
   * Descriptors give a checkpoint position, not an index. Walk the same objects as restore until
   * one reaches that position. This checks index coverage, not record contents or entry boundaries.
   */
  public boolean reaches(
      final LogId logId,
      final HistoryLineage lineage,
      final Map<UUID, HistoryManifest> histories,
      final long fromIndex,
      final long checkpoint) {
    final var stretches = lineage.stretches();
    for (int i = 0; i < stretches.size(); i++) {
      final var stretch = stretches.get(i);
      long next = Math.max(fromIndex, stretch.afterIndex() + 1);
      if (next > stretch.throughIndex()) {
        continue;
      }
      // A parent object may also hold records abandoned by the fork.
      final long throughPosition =
          i + 1 == stretches.size()
              ? Long.MAX_VALUE
              : ((HistoryManifest.Fork)
                      Objects.requireNonNull(histories.get(stretches.get(i + 1).historyId())))
                  .forkPosition();
      try (final var listing =
          new SegmentListing(
              reader,
              prober,
              logId,
              stretch.historyId(),
              next,
              0,
              BackupLogView.DEFAULT_LIST_PAGE_SIZE)) {
        while (next <= stretch.throughIndex()) {
          if (!(listing.select(next) instanceof final Selection.Found found)) {
            return false;
          }
          final var footer = found.segment().footer();
          if (checkpoint <= throughPosition
              && footer.positions().filter(p -> p.last() >= checkpoint).isPresent()) {
            return true;
          }
          next = footer.indices().last() + 1;
        }
      }
    }
    return false;
  }
}
