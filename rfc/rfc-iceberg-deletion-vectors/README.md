# RFC-[number]: Deletion vectors as a Hudi core abstraction for the Iceberg table format

## Proposers

- TBD

## Approvers

- TBD

## Status

Draft for review. Nothing here is implemented yet.

Code references are to Hudi `55efad7` (master) and to the XTable plugin in
[apache/incubator-xtable#1055](https://github.com/apache/incubator-xtable/pull/1055).

## Abstract

A Hudi merge-on-read (MOR) table using the Iceberg table format (`hoodie.table.format=ICEBERG`) stores
every delete twice today. Hudi writes it to a delete block in a log file, and at commit the XTable
plugin reads the logs back and writes the same positions as an Iceberg V3 deletion vector (DV).

This RFC proposes writing DVs directly, with no delete block, while Hudi keeps reading, writing and
maintaining the table. To do that without putting Iceberg into Hudi core, it adds a small
service provider interface (SPI), `DeletionVectorSupport`, that the table format implements. The
file group reader applies DVs, a new append handle writes them, and table services treat them as
first-class file slice state.

The difficult part is the mapping. A DV belongs to exactly one data file, but DVs do not line up
one to one with Puffin files, snapshots, file groups or write tasks. Hudi assumes the opposite for
log files, so the mapping is designed explicitly (Figure 4).

## Background

### Hudi log files and delete blocks

A Hudi merge-on-read file group is a base file plus log files that hold changes to it. Hudi has two
log layouts, and they store deletes differently (Figure 1):

- **Inline log files** (table version below 10). One log file is a container of blocks that each
  commit appends to. Deletes go in a *delete block*: record keys and ordering values serialized as
  Avro, with row positions in the block header. A delete block is a section of a log file, not a
  file.
- **Native log files** (table version 10 and above, `CommonClientUtils.shouldWriteNativeLogs`).
  There are no blocks. Each flush writes standalone Parquet files: `.log.parquet` for inserts and
  updates, and `.deletes.parquet` for deletes, with the key and ordering values per row and the
  row positions in the file metadata. The reader wraps a `.deletes.parquet` file in
  `HoodieNativeLogDeleteBlock`, so the rest of Hudi treats it as a delete block.

In this RFC, "delete block" means either form. A DV-only table writes neither: no delete block, no
`.deletes.parquet`, and, since updates already go to new base files, no log files at all.

![Log layouts](dv-log-layouts.svg)

*Figure 1: where a file group keeps its deletes, for each log layout and for this RFC.*

### Today: two copies of every delete

With `hoodie.write.updates.as.deletes.and.inserts=true`, which the plugin requires for MOR tables,
Hudi writes an update as a delete of the old row plus an insert into a new base file. So every
Iceberg data file is a Hudi base file, and the log files hold only positional deletes.

At commit, `IcebergTableFormat` (`IcebergTableFormat.java:112`) calls `HudiPositionalDeleteExtractor`
to read those positions back from the logs. `IcebergDataFileUpdatesSync.writeDeletionVectors`
(`:524`) then ORs them into the previous DV of each data file, writes one Puffin file for the
commit, and commits an Iceberg `RowDelta` (`:304`) that replaces the old DVs.

This works, and 39 integration tests cover it, but each delete is written twice and read back
once.

### Iceberg deletion vectors

- A DV is a bitmap of deleted row positions in one data file, stored as a `deletion-vector-v1`
  blob in a Puffin file. The manifest entry records the Puffin path, `content_offset`,
  `content_size_in_bytes` and `referenced_data_file`.
- A data file has at most one DV per snapshot. A writer that deletes more rows replaces the DV
  with the union of the old and new positions.
- A DV holds positions only. It has no record keys and no ordering values.

### How a DV is found

Puffin files are only where the bits live. Iceberg finds a DV through its metadata, and opens a
Puffin file only once it knows the exact byte range to read (Figure 2):

1. **Snapshot.** Hudi maps the instant it reads to an Iceberg snapshot. The snapshot points to one
   manifest list.
2. **Manifest list.** It lists the snapshot's manifests, with partition bounds for each one. Delete
   manifests whose bounds cannot match the partitions being read are skipped.
3. **Delete manifest.** Each entry is one DV, recording `referenced_data_file` (the full path of
   the base file it deletes from), the Puffin path, `content_offset` and `content_size_in_bytes`.
4. **Puffin file.** Reading the DV is one read of `content_size_in_bytes` bytes at
   `content_offset`. Nothing else in the Puffin file is needed.
5. **Positions.** The blob deserializes to the deleted row positions of that base file.

The link from a DV to its base file is `referenced_data_file`. The link from a base file to its
file group is the base file name, `<fileId>_<writeToken>_<instantTime>.parquet`, which Hudi already
parses (`FSUtils.getFileId`). The Puffin file name plays no part, which is why one Puffin file can
hold DVs for any number of file groups. This also relies on Hudi having written and named every
data file, one reason tables that Iceberg engines also write to are a non-goal.

![DV lookup](dv-lookup.svg)

*Figure 2: steps 1 to 3 run on the driver and read only Iceberg metadata; steps 4 and 5 run on an
executor and read one byte range.*

### Where Hudi assumes delete blocks

| Area | Assumption today | If DVs are ignored | Reference |
|---|---|---|---|
| File slice | changes to a base file live in log files | nothing below sees a DV | `FileSlice` |
| File group reader | deletes come from log blocks, by key or by position | returns deleted rows and the old version of updated rows | `HoodieFileGroupReader.java:264` |
| Spark base-file fast path | a slice without log files can be read as a plain Parquet file | returns deleted rows, and counts include them | `HoodieFileGroupReaderFunction.scala:154-164` |
| Read-optimized queries | base files alone are a consistent, if stale, view | returns both the old and the new version of each updated row | `DefaultSource.scala:357` |
| Compaction planning | a slice needs compaction only if it has log files | DVs are never compacted away and keep growing | `BaseHoodieCompactionPlanGenerator.java:149` |
| Clustering plans | a slice is a base file path plus log file paths | clustered files bring deleted rows back, in Iceberg too | `ClusteringOperation`, `ClusteringExecutionStrategy.java:167` |
| Record index | deleted keys are read from the merged logs | deleted keys stay in the index | `HoodieTableMetadataUtil.java:520` |
| Plugin rollback | DVs are rebuilt from the logs that remain | there are no logs to rebuild from, so earlier deletes are lost | `HudiPositionalDeleteExtractor.positionsDeletedAfter` |

On a DV-only table, a Hudi that ignores DVs returns wrong results without raising an error in every
row above except two: file slice, which is the cause of the others, and compaction planning, which
only stops compacting. The Spark fast path and read-optimized queries need their own fix, because
they skip the file group reader.

## Goals

1. Every Hudi read that goes through the file group reader applies DVs, on every engine.
2. With the feature on, Hudi writes **deletes as DVs** and writes **no delete blocks**.
3. Compaction, clustering, clean, rollback and metadata table indexes are correct on DV-only tables.
4. Hudi core gains no Iceberg dependency. The Iceberg code stays in the XTable plugin.

## Non-goals

- DVs on native Hudi tables. The SPI does not prevent it, but it is not designed for here.
- Iceberg v2 position delete files and equality deletes. Only non-Hudi writers would add them, and
  Hudi refuses them with a clear error.
- Tables that Iceberg engines also write to.
- Relaxing the pending-compaction restriction (`BaseCommitActionExecutor.java:132`). DV positions
  are bound to one base file (Figure 4c), so it stays.
- Change data capture (CDC) queries in the first version. They are refused with a clear error rather than answered
  wrongly.

## Design

![Architecture](dv-architecture.svg)

*Figure 3: Hudi core calls a new SPI; the XTable plugin implements it against Iceberg.*

### Mapping model

![Mapping](dv-mapping.svg)

*Figure 4: the four ways DVs fail to line up one to one with Hudi's files.*

The design follows from four rules, one per panel of Figure 4:

- **(a) A DV is a reference, not a file.** `DeletionVectorRef` is (Puffin path, offset, length,
  data file path, cardinality). One Puffin file can hold DVs for many file groups and partitions,
  so Hudi never lists, names or groups Puffin files the way it does log files. File system listing
  ignores them, and only the table format resolves them.
- **(b) A DV is resolved per snapshot.** Refs are looked up for an instant, so time travel and
  incremental reads get the DV of that snapshot, not the latest. A write replaces the DV and never
  appends to it, so two writers replacing the same DV must conflict.
- **(c) A DV binds to a base file path, not to a file group.** After compaction the new base file
  starts with no DV. Positions are never carried across a rewrite.
- **(d) A commit produces at most one DV per data file.** Partial DVs for the same data file from
  one commit are merged before the Iceberg commit.

### SPI

All types live in `hudi-common`. The table format returns the SPI; formats without DVs return
empty and nothing changes.

```java
public interface HoodieTableFormat {
  // existing methods ...
  default Option<DeletionVectorSupport> getDeletionVectorSupport() {
    return Option.empty();
  }
}

public final class DeletionVectorRef implements Serializable {
  StoragePath path;          // Puffin file
  long offset;               // blob offset in the Puffin file
  long length;               // blob length
  String dataFilePath;       // the base file the positions refer to
  long cardinality;          // number of deleted rows
}

public interface DeletedPositions {
  boolean isDeleted(long position);
  void forEach(LongConsumer consumer);  // ascending order
  long cardinality();
}

public interface DeletionVectorSupport extends Serializable {
  // Driver side: the DV of each base file as of the instant.
  Map<String, DeletionVectorRef> resolve(String partition, Collection<HoodieBaseFile> baseFiles, String instant);

  // Executor side: reads one blob; no table metadata access.
  DeletedPositions read(HoodieStorage storage, DeletionVectorRef ref);

  // Executor side: one writer per append handle.
  DeletionVectorWriter newWriter(HoodieStorage storage, String instant, String partition);
}

public interface DeletionVectorWriter extends Closeable {
  // `previous` is the DV the writer saw for this data file, if any; positions are ORed into it.
  void delete(String dataFilePath, long position, Option<DeletionVectorRef> previous);
  List<DeletionVectorWriteResult> result();  // new ref + replaced ref, per data file
}
```

`hudi-common` already depends on RoaringBitmap, and the `deletion-vector-v1` blob is a portable
Roaring64 bitmap. A format-neutral reader could therefore live in Hudi later. This RFC keeps
reading in the plugin so the SPI is the only contract.

### Read path

**Attaching refs to slices.** Two options were considered:

| | A: ref on `HoodieBaseFile`, filled by the file system view | B: the file group reader resolves the ref itself |
|---|---|---|
| Plumbing | flows wherever a `FileSlice` flows | none |
| Cost | one manifest scan per partition on the driver | a metadata lookup per file group, on executors |
| Consistency | the view is built for one instant, so all files see one snapshot | executors may see different snapshots |
| Serialized plans | `ClusteringOperation` and `CompactionOperation` need a ref field | nothing extra |

**Recommendation: A.** It gives one snapshot per query, keeps executors off the Iceberg metadata,
and matches how base and log files already travel. Plans are the one place refs must be added
explicitly. The plugin already lists files through `IcebergBackedTableMetadata`, so it fills the
refs when it builds the view for an instant.

**Resolve cost at scale.** With a million base files and a million DVs, matching is cheap; reading
the manifests is the cost. `resolve` keeps that down in four ways:

- **Prune by partition.** Only delete manifests whose partition bounds match the partition being
  loaded are read, so a query on a few partitions reads a small share of the entries.
- **Reuse Iceberg's matching.** The plugin plans through Iceberg's scan API
  (`newScan().useSnapshot(id).filter(...).planFiles()`). Iceberg's `DeleteFileIndex` builds the
  data-file-path-to-DV map in one pass, and each `FileScanTask` comes back with its DV attached.
  Each base file lookup is then O(1).
- **Resolve once, on the driver.** Refs travel on the `FileSlice`, so executors never read
  manifests, however many tasks a query has.
- **Cache per snapshot.** A snapshot's DVs never change, so the map can be cached by snapshot ID.
  The next snapshot changes only the DVs its commit replaced, and records which delete files it
  added and removed, so the cache can be updated rather than rebuilt.

An unpartitioned table gets no pruning: the first `resolve` reads every DV entry, and the cache
carries later reads. Compaction keeps the DV count down, since it removes a base file's DV, and
Iceberg's manifest rewrite keeps the manifest count down, which pruning depends on. None of this
has been measured yet.

**Applying the DV.** In `HoodieFileGroupReader.makeBaseFileIterator` (`:319`), the base file
iterator drops rows whose position is in the DV, before any log merge. Doing it there, and not in
`PositionBasedFileGroupRecordBuffer`, keeps it independent of position-based merging, which Flink,
Trino, Hive and several Spark paths turn off (`withShouldUseRecordPosition(false)`).

Filtering needs the row's true position in the Parquet file. Spark has it through the row index
column (`supportsParquetRowIndex`). Engines without it may count rows only when no row group is
skipped and the split starts at offset 0. Otherwise the reader must fail rather than guess. Which
engines need row index support is a phase 1 task.

**Paths that bypass the file group reader.** A slice with a DV and no log files must not take the
plain Parquet path:

- Spark `HoodieFileGroupReaderFunction` reads a slice without log files directly (`:154-164`),
  including for counts. Slices with a DV go through the file group reader.
- Read-optimized queries apply DVs as well. Without them they return both versions of updated rows.
- Count and aggregate pushdown from base file metadata subtracts `cardinality`, or is disabled
  for slices with a DV.

### Write path

**Handle selection.** `AppendHandleFactory.create` (`AppendHandleFactory.java:32,45`) returns a new
`DeletionVectorAppendHandle` when the table format supports DVs and the feature is on.

- `writeDelete` takes the record's base file and row position from `HoodieRecordLocation`. These
  are the same positions the plugin already requires in delete blocks today. A delete without a
  valid position, or against a base file that is no longer the latest, fails the write.
- `writeInsertAndUpdate` fails. With updates as deletes and inserts, new rows go to base files
  through create handles and never reach an append handle.
- The handle keeps one bitmap per data file and writes once at close, including across log-style
  rollovers, and creates a Hudi marker for the Puffin file so rollback can find it.

**Write stats.** `HoodieDeltaWriteStat` gains a list of DV results (new ref, replaced ref). Its
`logFiles` stays empty.

**Commit.** On the driver:

1. Group DV results by data file. If one commit produced more than one partial DV for a data file
   (Figure 4d), merge them into one blob.
2. Hudi's existing optimistic concurrency control (OCC) conflict check already fails concurrent writers to the same file group.
3. `HoodieTableFormat.commit` builds the `RowDelta`, removing replaced DVs and adding new ones. It
   validates from the snapshot the writer resolved its refs against. Today the plugin validates
   from the current snapshot at commit, which is enough only because it computes the DVs at commit.

### Table services and metadata table

| Service | Change |
|---|---|
| Compaction | Plan a slice that has log files *or* a DV, triggered by DV cardinality over record count. Compaction writes a base file without the deleted rows, and the new file has no DV. |
| Clustering | Already reads through the file group reader. `ClusteringOperation` carries the ref. |
| Clean | Hudi's cleaner never sees Puffin files. They go when Iceberg expires the last snapshot that references them, which the plugin does from the `archive` hook (`IcebergTimelineArchiver`). Whether its delete callback removes Puffin files today needs checking. |
| Rollback | Delete the Puffin files written by the failed instant, found through markers. Rolling back a completed commit restores the previous snapshot's DVs instead of rebuilding them from logs. |
| Record index | Deleted and moved keys come from the write statuses, since the handle sees every deleted key. It no longer scans logs. |
| Secondary index | Computed from reading the slice before and after the commit, as today. It is correct once both reads carry the right DV. |
| Column stats | Unchanged, as in Iceberg. The stats describe the data file, so deleted rows can only make them looser, never wrong. |

### Compatibility and gating

- **Turning it on.** A table property (name TBD), because every writer must agree. Turning it on
  for an existing two-copy table is safe. The plugin's DVs already include every positional delete
  in the logs, and deletes are idempotent, so the old delete blocks can stay until compaction
  removes them.
- **Older Hudi readers.** Commit metadata ignores unknown fields (`@JsonIgnoreProperties`), so a
  Hudi version without this change would read a DV-only table and silently return deleted rows.
  These versions must be stopped, through the table format check or a table version bump. This is
  open question 2.

## Rollout plan

Each phase is usable on its own and changes no table that is not opted in.

1. **SPI and read path.** Refs on base files, filtering in the file group reader, and the bypass
   paths. Validated against today's two-copy tables, which can be read once through delete blocks
   and once through DVs only, and must return the same rows.
2. **Maintenance.** Compaction planning, refs in plans, rollback, record index from write
   statuses, and the gate for old readers.
3. **Write path.** `DeletionVectorAppendHandle`, write stats, commit-time merge and validation,
   behind the table property. The plugin stops extracting positions from logs for opted-in tables.
4. **Optimizations.** Pack DVs from many file groups into one Puffin file per task, vectorized DV
   filtering for Spark batches, and count pushdown using cardinality.

The write path comes last on purpose. A DV-only table is only safe once Hudi reads and
maintains DVs correctly.

## Test plan

- **Read parity (phase 1):** on two-copy tables from the existing plugin tests, compare
  delete-block reads with DV-only reads. Cover Spark row and batch reads, Flink, Hive and Trino;
  snapshot, read-optimized, time-travel and incremental queries; `count(*)`; and partitioned and
  non-partitioned tables.
- **Mapping cases:** one Puffin file with DVs for several file groups and partitions (a); time
  travel across DV replacement (b); compaction leaves a base file with no DV (c); Flink
  mini-batches deleting from one data file in one commit produce a single DV (d).
- **Failure cases:** a delete without a position fails; a v2 position delete or equality delete
  in the table is refused; a reader without row positions fails rather than guesses; an old Hudi
  reader is refused.
- **Concurrency:** two writers deleting from one data file, so one fails and no delete is lost.
  Rollback of a failed write removes its Puffin files.
- **Cross-reader:** Spark with the Iceberg connector reads the same rows as Hudi after every step.
- **Regression:** the existing 39 XTable DV tests pass unchanged on two-copy tables.

## Open questions

1. Table property or write config for turning it on, and its name.
2. How older Hudi readers are stopped: the table format check alone, or a table version bump. We
   need to know which released versions enforce the table format check.
3. Should DV reading move into `hudi-common` as a format-neutral reader, since the blob is a
   portable Roaring64 bitmap and RoaringBitmap is already a dependency? That would let Hudi refuse
   nothing it can read, at the cost of owning part of the Iceberg spec.
4. Which engines need Parquet row index support added before phase 1 is complete (Flink, Hive,
   Trino).
5. Should Puffin files be packed per task in phase 3 rather than phase 4? One file per handle is
   simpler but produces many small files.
6. Is `resolve` fast enough on large tables, especially unpartitioned ones? If measurements say
   no, a base-file-to-ref index in the Hudi metadata table would avoid reading manifests, but it is
   a second copy that has to stay consistent with Iceberg. Decide only with measurements.
