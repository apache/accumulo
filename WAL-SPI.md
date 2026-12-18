<!--

    Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

      https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

-->
# Write-ahead logs and the WAL storage SPI

Write-ahead logs (WALs) let Accumulo recover mutations that were in a TabletServer's memory when it
failed, before a minor compaction could write them to a tablet file. One WAL can contain records for
many tablets, and a tablet can reference more than one WAL.

The [WAL storage SPI][spi] lets each instance choose where to store raw WALs. A provider stores the
raw byte stream and prepares it for recovery. Accumulo still owns the WAL format, encryption,
tablet bookkeeping, sorting, and replay. Sorted recovery files remain on Accumulo's configured
filesystems, even when raw WALs are stored elsewhere.

## Writing and tracking WALs

[`TabletServerLogger`][tslog] uses the current provider to create a WAL with a new UUID.
Despite its name, [`DfsLogger`][dfs-logger] writes through any provider's `Writer`. It writes the
versioned WAL header and crypto parameters, wraps the stream for encryption, and writes and syncs
an `OPEN` record before using the log.

Before logging mutations for a tablet in a new WAL, Accumulo writes a tablet definition and records
the WAL in tablet metadata. Subsequent records carry mutations (single or batched) and minor
compaction start and finish events. Accumulo logs mutations before applying them to the in-memory
map, unless their durability is `NONE`. `LOG` appends without requesting a sync; a background
thread batches `FLUSH` and `SYNC` requests. As minor compactions persist the in-memory data, the
tablet can drop references to WALs it no longer needs.

Accumulo tracks WALs in two places:

- **Tablet metadata:** A [`LogEntry`][log-entry] stores `providerId`, `uuid`, and `reference` in
  a JSON log-column qualifier with an empty value. This records which WALs a tablet may need.
- **ZooKeeper:** [`WalStateManager`][wal-state] records the same fields plus `state` (`OPEN`,
  `CLOSED`, or `UNREFERENCED`) under `/wals/<tablet-server-instance>/<uuid>` in the instance's
  ZooKeeper namespace. The parent node identifies the TabletServer and its session. When a server
  dies, the Manager uses its in-use WAL markers to add recovery references to affected tablets.

### Sorting and replay

1. **Prepare and queue.** Before assigning a tablet that needs recovery, the Manager waits for
   all of its required WAL sorts to finish. [`RecoveryManager`][rm] finds each destination using
   the WAL UUID. If a `finished` marker is already present, no new sort is needed. Otherwise, the
   Manager calls `prepareForRecovery(reference)` on the provider recorded in the WAL reference.
   A positive result schedules a retry after that many milliseconds; zero lets the Manager
   enqueue the sort in ZooKeeper. The [queue payload][sort-info] contains the WAL UUID, provider
   ID, source reference, and destination, with the last two fields encoded in URL-safe Base64 so
   they can contain the field delimiter.
2. **Sort.** TabletServers and ScanServers with sorting enabled, as well as Compactors between
   compaction jobs, can process the queue. A [`LogSorter`][sorter] worker opens the raw stream
   through `WalProvider.open()`, including for DFS WALs. It decrypts and decodes the records,
   sorts buffered batches by recovery key, and writes each batch as an RFile part. It publishes a
   `finished` marker after writing the parts. On retry, it can reuse finished output or replace
   partial output. An incomplete WAL header is treated as an empty log.
3. **Replay.** When the tablet opens, [`ResolvedSortedLog`][resolved-log] resolves the finished
   directories. [`RecoveryLogsIterator`][rli] reads and merges the relevant key ranges across
   their RFile parts through `VolumeManager`, not the raw WAL provider. [`SortedLogRecovery`][slr]
   uses tablet definitions to find the most recent tablet ID for the extent. It uses minor
   compaction events and the tablet's existing files to find the replay starting point, then
   applies the remaining mutations to the tablet's in-memory map. If nothing is replayed, the
   tablet can remove the WAL references immediately; otherwise it retains them until the
   recovered data is persisted.

The [recovery directory][rpath] is `<volume>/recovery/<uuid>`. The Manager and replay code use
rendezvous hashing over the UUID and the configured recovery directories to choose the same
destination without interpreting the raw reference. Changing the set of recovery directories
can change that destination. The sorted output must be accessible through `VolumeManager`, but
the raw WAL provider need not use a Hadoop-compatible filesystem.

### Garbage collection

[`GarbageCollectWriteAheadLogs`][wal-gc] uses tablet references, WAL markers, and server liveness
to decide what can be removed. It calls `delete(reference)` on the recorded provider for every
raw WAL. The DFS provider uses `VolumeManager` to try Hadoop Trash first and falls back to
recursive deletion if the file isn't moved to Trash. GC removes sorted recovery directories
separately through `VolumeManager`. The [system configuration check][config-check] uses the
corresponding provider's `exists(reference)` when checking raw WAL markers.

## Configuration and provider identity

Two instance-wide properties configure providers in `accumulo.properties`:

| Property                 | Purpose                                                       |
| ------------------------ | ------------------------------------------------------------- |
| `instance.wal.providers` | JSON map of provider classes to their option maps.            |
| `instance.wal.provider`  | Class for **new** WALs; must be a key in the map above.       |

Both properties are required. `instance.wal.providers` defaults to an empty map and
`instance.wal.provider` defaults to an empty string. For the built-in provider, configure
`org.apache.accumulo.server.log.DfsWalProvider` with an empty option map:

```properties
instance.wal.providers={"org.apache.accumulo.server.log.DfsWalProvider":{}}
instance.wal.provider=org.apache.accumulo.server.log.DfsWalProvider
```

For a provider with options, put string-valued options in its map, for example
`{"com.example.MyWalProvider":{"endpoint":"https://wal.example"}}`. The
[distribution configuration][dist-config] shows these settings; their definitions are in
[Property.java][property].

`DfsWalProvider` accepts an optional `logCloser` option naming a public no-argument implementation
of `org.apache.accumulo.server.log.LogCloser`. It defaults to
`org.apache.accumulo.server.log.HadoopLogCloser`. For a filesystem that needs no lease recovery,
configure the existing `NoOpLogCloser`:

```properties
instance.wal.providers={"org.apache.accumulo.server.log.DfsWalProvider":{"logCloser":"org.apache.accumulo.server.log.NoOpLogCloser"}}
```

Closer implementations must support repeated calls and concurrent preparation of different WALs.
Provider options are site configuration; changes require restarting the affected server processes.

Each implementation needs a public no-argument constructor and a stable `getId()` matching
[`WalProvider.PROVIDER_ID_REGEX`][spi]: `[A-Za-z0-9]++(?:\z|\.[A-Za-z0-9]++)`. The ID has one
nonempty ASCII alphanumeric component (for example, `mywal`) or two separated by a single dot
(for example, `example.wal`). The ID `accumulo.dfs` is reserved for `DfsWalProvider` and legacy
filesystem WALs.
The [registry][registry] loads each configured class, passes its options to `init(InitParameters)`
once per server process that uses the registry, rejects duplicate IDs, and selects the current
provider by class name. The [Manager][manager] checks that provider IDs found in tablet metadata
and ZooKeeper markers are configured before advertising its services.

Changing the current provider affects newly created logs only. Keep old providers in
`instance.wal.providers` until their WAL references and markers are gone, so recovery and cleanup
can still use them. Provider IDs and configuration must remain consistent across server processes.

The built-in [`DfsWalProvider`][dfs-provider] chooses an Accumulo volume and creates a WAL at
`<volume>/wal/<uuid>` using `VolumeManager`. Legacy references can still point to
`<volume>/wal/<host+port>/<uuid>`. Its writer uses `hflush()` for `FLUSH` and `hsync()` for `SYNC`.
For replicated HDFS streams it records the observed replication after a successful sync and
reports the writer unhealthy if replication drops below that baseline. Local and striped streams
are exempt from this check.

## Provider contract

[`WalProvider`][spi] exposes:

| Method                              | Use                                                   |
| ----------------------------------- | ----------------------------------------------------- |
| `create(UUID)`                      | Exclusively create a WAL and return its `Writer`.      |
| `prepareForRecovery(reference)`     | Make an abandoned WAL consistently readable for sorting. |
| `open(reference)`                   | Read a raw WAL from byte zero for sorting.            |
| `exists(reference)`                 | Check a WAL, including while it may still be written. |
| `delete(reference)`                 | Remove an unreferenced WAL; should be idempotent.      |
| `getId()` / `init(InitParameters)`  | Supply the persisted ID and initialize the provider.   |
| `getMetrics()`                      | Supply lifetime counters for create, open, prepare, delete, and sync calls. |

Recovery preparation is required for every provider. It performs one storage-level lease recovery,
finalization, or fencing attempt rather than waiting indefinitely. Calls must be safe to repeat
after retries or Manager failover and may run concurrently for different WALs. A provider needing
no preparation returns zero; negative results are invalid. The DFS provider delegates to its
configured log closer.

The nested `Writer` supplies `getReference()`, `getOutputStream()`, `sync(Durability)`,
`getLength()`, `isHealthy()`, `getDiagnostics()`, and `close()`. A provider must retain the exact
bytes in order and return them through `open()`. Providers must be thread-safe for operations on
different logs. A writer must coordinate concurrent appends and syncs so a sync covers all bytes
written before it was requested. `FLUSH` must survive a TabletServer process failure, and `SYNC`
must provide the synchronization guarantee expected of synced WAL writes. Closing a writer must
be idempotent.

Accumulo checks health after slow syncs and fails pending writes if the writer reports it is
unhealthy. A provider without additional health information can return `true` and an empty
diagnostic string. Provider counters are registered with the provider ID as a metric tag.

`Writer.getReference()` returns a nonblank, opaque string that must identify the WAL uniquely
within its provider. It must remain usable by that provider's `prepareForRecovery()`, `open()`,
`exists()`, and `delete()` methods. It does not need to contain the UUID passed to `create()`.

## Upgrading pre-SPI WALs

WAL migration runs during the [data-version 11-to-12 upgrade][upgrader] from Accumulo 3.0 to 4.0.
Stop the old instance before starting the upgrade. The ZooKeeper phase checks that worker
processes are down before changing WAL state or clearing queued sorts.

Before starting the Manager, configure both WAL properties on the new installation. Include
`DfsWalProvider` in `instance.wal.providers` for existing filesystem WALs, even if you select a
different provider for new WALs. Keep it configured until the legacy references and markers are
gone. Remove `manager.wal.closer.implementation` from site configuration and move any custom
setting to the DFS provider's `logCloser` option. The default Hadoop closer needs no explicit
option. If the old property is stored in ZooKeeper, the upgrader removes it only after checking
that a non-default value has an identical replacement configured.

The Manager performs the WAL migration in this order:

1. **Convert ZooKeeper markers.** Replace the legacy `<state>,<reference>` values with JSON
   containing `state`, `providerId` (`accumulo.dfs`), `uuid`, and `reference`. The upgrader checks
   the UUID against the znode name and verifies that the update was persisted.
2. **Move completed sorts and clear the recovery queue.** Previously, sorted output lived on the
   effective WAL volume. The [recovery location upgrader][recovery-upgrader] looks in configured
   recovery directories and on both sides of volume replacements. It relocates completed sorts to
   their UUID-selected destinations. A move can use an atomic HDFS rename; otherwise the upgrader
   verifies a staged copy and publishes the `finished` marker before retiring the source.
   Conflicting completed copies fail the upgrade. After migration, the upgrader removes old
   queue entries but preserves the queue and its `locks` node. The Manager recreates any sort
   work still needed from tablet metadata.
3. **Convert tablet references.** In the ZooKeeper, root-table, and metadata-table phases,
   respectively, convert the root tablet's references, metadata-tablet references, and user-tablet
   references. For each legacy `-/<reference>` qualifier, write a JSON qualifier for
   `accumulo.dfs` with an empty value and remove the old qualifier. An unqualified legacy path
   must resolve to exactly one existing WAL path on the configured volumes. Before converting a
   legacy reference, the upgrader checks for a `finished` marker at the new destination or a
   readable raw WAL (after any volume replacement). It fails if neither is available, rather
   than discarding recovery data. It does not sort raw WALs during the upgrade.

Already-converted markers and qualifiers are validated and left unchanged on retry. Malformed
markers and malformed or leftover legacy qualifiers fail the upgrade. The migration changes
reference metadata and sorted recovery locations; it does not move or rewrite the raw WALs.

### On-disk and ZooKeeper examples

These examples follow the same WAL, `11111111-1111-1111-1111-111111111111`, through the upgrade.
ZooKeeper paths below are relative to the instance root, `/accumulo/<instance-id>`.

**Tablet metadata.** The column family is `log` and the value is empty both before and after.
The column qualifier changes from a path prefixed by `-/` to a JSON object. The new qualifier
has no separate creator address field. For an upgraded WAL, `ts1+9997` remains only as part of
the legacy DFS path in `reference`: removing it would point to a different file.

Before:

```text
-/hdfs://nn/accumulo/wal/ts1+9997/11111111-1111-1111-1111-111111111111
```

After:

```json
{"providerId":"accumulo.dfs","uuid":"11111111-1111-1111-1111-111111111111","reference":"hdfs://nn/accumulo/wal/ts1+9997/11111111-1111-1111-1111-111111111111"}
```

The same qualifiers appear as string keys in the root tablet's `/root_tablet` ZooKeeper JSON.
The examples omit other column families; the outer JSON version does not change.

Before:

```json
{"version":1,"columnValues":{"log":{"-/hdfs://nn/accumulo/wal/ts1+9997/11111111-1111-1111-1111-111111111111":""}}}
```

After (the quotes inside the qualifier are escaped because the qualifier is a key):

```json
{"version":1,"columnValues":{"log":{"{\"providerId\":\"accumulo.dfs\",\"uuid\":\"11111111-1111-1111-1111-111111111111\",\"reference\":\"hdfs://nn/accumulo/wal/ts1+9997/11111111-1111-1111-1111-111111111111\"}":""}}}
```

**ZooKeeper WAL state.** The node path stays the same, for example
`/wals/ts1:9997[1a2b]/11111111-1111-1111-1111-111111111111`. The parent node still identifies
the server session and has no payload. Only the WAL node's UTF-8 payload changes:

Before:

```text
CLOSED,hdfs://nn/accumulo/wal/ts1+9997/11111111-1111-1111-1111-111111111111
```

After:

```json
{"state":"CLOSED","providerId":"accumulo.dfs","uuid":"11111111-1111-1111-1111-111111111111","reference":"hdfs://nn/accumulo/wal/ts1+9997/11111111-1111-1111-1111-111111111111"}
```

**ZooKeeper recovery queue.** Work items use `/recovery/<uuid>` in both versions. The upgrade
deletes old work items rather than rewriting them. If the Manager still needs to sort this WAL
after the upgrade, it queues a new item. For example, if hashing selects the `accumulo-b` volume,
the payloads are:

Before (`uuid|source|destination`):

```text
11111111-1111-1111-1111-111111111111|hdfs://nn/accumulo/wal/ts1+9997/11111111-1111-1111-1111-111111111111|hdfs://nn/accumulo/recovery/11111111-1111-1111-1111-111111111111
```

After (`uuid|providerId|encodedSource|encodedDestination`):

```text
11111111-1111-1111-1111-111111111111|accumulo.dfs|aGRmczovL25uL2FjY3VtdWxvL3dhbC90czErOTk5Ny8xMTExMTExMS0xMTExLTExMTEtMTExMS0xMTExMTExMTExMTE|aGRmczovL25uL2FjY3VtdWxvLWIvcmVjb3ZlcnkvMTExMTExMTEtMTExMS0xMTExLTExMTEtMTExMTExMTExMTEx
```

The last two fields are UTF-8 strings encoded with URL-safe Base64 without padding. In this
example they decode to the same raw WAL URI and the new destination,
`hdfs://nn/accumulo-b/recovery/11111111-1111-1111-1111-111111111111`.

**Filesystem layout.** An existing raw DFS WAL stays at its legacy URI after the upgrade. Newly
created DFS WALs omit the `host+port` directory. A completed recovery sort can move to another
volume, but its RFile parts (for example, `part-r-00000.rf`) and `finished` marker keep the same
names and formats.

| Structure | Before | After |
| --- | --- | --- |
| Raw DFS WAL layout for newly created logs | `<volume>/wal/<host+port>/<uuid>` | `<volume>/wal/<uuid>` |
| Completed sort for the example WAL | `hdfs://nn/accumulo/recovery/11111111-1111-1111-1111-111111111111/` | `hdfs://nn/accumulo-b/recovery/11111111-1111-1111-1111-111111111111/` |

The SPI does not change the binary raw WAL format. Both versions write
`--- Log File Header (v4) ---` followed by crypto parameters and WAL records.

[spi]: core/src/main/java/org/apache/accumulo/core/spi/wal/WalProvider.java
[registry]: server/base/src/main/java/org/apache/accumulo/server/log/WalProviderRegistry.java
[dfs-provider]: server/base/src/main/java/org/apache/accumulo/server/log/DfsWalProvider.java
[dist-config]: assemble/conf/accumulo.properties
[property]: core/src/main/java/org/apache/accumulo/core/conf/Property.java
[manager]: server/manager/src/main/java/org/apache/accumulo/manager/Manager.java
[upgrader]: server/manager/src/main/java/org/apache/accumulo/manager/upgrade/Upgrader11to12.java
[recovery-upgrader]: server/manager/src/main/java/org/apache/accumulo/manager/upgrade/RecoveryLocationUpgrader.java
[rpath]: server/base/src/main/java/org/apache/accumulo/server/manager/recovery/RecoveryPath.java
[tslog]: server/tserver/src/main/java/org/apache/accumulo/tserver/log/TabletServerLogger.java
[dfs-logger]: server/tserver/src/main/java/org/apache/accumulo/tserver/log/DfsLogger.java
[log-entry]: core/src/main/java/org/apache/accumulo/core/tabletserver/log/LogEntry.java
[wal-state]: server/base/src/main/java/org/apache/accumulo/server/log/WalStateManager.java
[rm]: server/manager/src/main/java/org/apache/accumulo/manager/recovery/RecoveryManager.java
[sort-info]: server/base/src/main/java/org/apache/accumulo/server/log/LogSortInformation.java
[sorter]: server/tserver/src/main/java/org/apache/accumulo/tserver/log/LogSorter.java
[resolved-log]: server/tserver/src/main/java/org/apache/accumulo/tserver/log/ResolvedSortedLog.java
[rli]: server/tserver/src/main/java/org/apache/accumulo/tserver/log/RecoveryLogsIterator.java
[slr]: server/tserver/src/main/java/org/apache/accumulo/tserver/log/SortedLogRecovery.java
[wal-gc]: server/gc/src/main/java/org/apache/accumulo/gc/GarbageCollectWriteAheadLogs.java
[config-check]: server/base/src/main/java/org/apache/accumulo/server/util/checkCommand/SystemConfigCheckRunner.java
