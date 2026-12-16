/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.backup.maintenance;

import io.camunda.zeebe.backup.api.ForwardingObjectStore;
import io.camunda.zeebe.backup.api.ObjectStore;
import io.camunda.zeebe.backup.api.StoredObject;
import io.camunda.zeebe.backup.segment.LogId;
import io.camunda.zeebe.backup.upload.SnapshotArchive;
import io.camunda.zeebe.backup.upload.SnapshotArchive.ArchivedSnapshot;
import io.camunda.zeebe.snapshots.impl.FileBasedSnapshotId;
import io.camunda.zeebe.snapshots.impl.FileBasedSnapshotId.SnapshotParseResult.Parsed;
import io.camunda.zeebe.snapshots.impl.FileBasedSnapshotStoreImpl;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/** Collects incomplete uploads during the archive's newest-first inventory, across page breaks. */
final class SnapshotInventory extends ForwardingObjectStore {
  private final LogId logId;
  private final Instant cutoff;
  private final Set<String> manifests = new HashSet<>();
  private final Map<String, List<String>> incomplete = new HashMap<>();
  // A snapshot's keys are contiguous, even when they span listing pages.
  private @Nullable String excludedId;

  SnapshotInventory(final ObjectStore store, final LogId logId, final Instant cutoff) {
    super(store);
    this.logId = logId;
    this.cutoff = cutoff;
  }

  List<ArchivedSnapshot> load() {
    final var complete = new SnapshotArchive(this).listComplete(logId);
    for (final var snapshot : complete) {
      final var key = logId.snapshotManifestKey(snapshot.manifest().snapshotId());
      if (!manifests.remove(key)) {
        throw new IllegalStateException("Snapshot manifest does not match its key: " + key);
      }
    }
    if (!manifests.isEmpty()) {
      throw new IllegalStateException(
          "Snapshot manifest disappeared: " + manifests.iterator().next());
    }
    return complete;
  }

  Map<String, List<String>> incomplete() {
    return incomplete;
  }

  // Keep the original list pages and cursors, but only let the archive parse owned manifests.
  @Override
  public Optional<byte[]> get(final String key) {
    return manifests.contains(key) ? delegate.get(key) : Optional.empty();
  }

  @Override
  public List<StoredObject> list(
      final String prefix, final @Nullable String startAfter, final int limit) {
    final var page = delegate.list(prefix, startAfter, limit);
    for (final var object : page) {
      final String key = object.key();
      final int slash = key.indexOf('/', prefix.length());
      if (slash < 0) {
        continue;
      }
      final var id = key.substring(prefix.length(), slash);
      final var name = key.substring(slash + 1);
      final boolean manifest = "manifest.json".equals(name);
      if (manifest && canonicalId(id)) {
        manifests.add(key);
      }
      if (manifest || object.lastModified().isAfter(cutoff)) {
        excludedId = id;
        incomplete.remove(id);
      } else if (!id.equals(excludedId)
          && snapshotFile(id, name)
          && (incomplete.containsKey(id) || canonicalId(id))) {
        incomplete.computeIfAbsent(id, ignored -> new ArrayList<>()).add(key);
      }
    }
    return page;
  }

  private static boolean canonicalId(final String id) {
    // The optional checksum is written using Long.toHexString; the parser accepts arbitrary text.
    return id.chars().allMatch(c -> c == '-' || c >= '0' && c <= '9' || c >= 'a' && c <= 'f')
        && FileBasedSnapshotId.ofFileName(id) instanceof final Parsed parsed
        && parsed.snapshotId().getSnapshotIdAsString().equals(id);
  }

  // Without a manifest only known Zeebe and RocksDB checkpoint files belong to us.
  private static boolean snapshotFile(final String id, final String name) {
    if (name.equals(FileBasedSnapshotStoreImpl.METADATA_FILE_NAME)
        || (id + FileBasedSnapshotStoreImpl.CHECKSUM_SUFFIX).equals(name)
        || "CURRENT".equals(name)
        || "IDENTITY".equals(name)) {
      return true;
    }
    if (name.startsWith("MANIFEST-") || name.startsWith("OPTIONS-")) {
      return digits(name.substring(name.indexOf('-') + 1));
    }
    return (name.endsWith(".sst") || name.endsWith(".log") || name.endsWith(".blob"))
        && digits(name.substring(0, name.lastIndexOf('.')));
  }

  private static boolean digits(final String text) {
    return !text.isEmpty() && text.chars().allMatch(c -> c >= '0' && c <= '9');
  }
}
