# Deterministic ordering candidate

Opt-in `ordered_cdc` adds a string `_planetscale_order` column and discovers it as the source-defined destination cursor. Existing behavior is unchanged when disabled. The column must be selected as the destination cursor for deduplication; extraction remains VStream based.

The version is a fixed-width tuple of MySQL56 GTID set cardinality, snapshot phase, and row ordinal within the committed transaction. A snapshot sorts after CDC at the same position. Snapshot rows use a constant ordinal so resuming at a different primary key or changing packet boundaries does not change their version. CDC row ordinals span response packets and distinguish repeated updates to one primary key within a transaction. Source timestamps are not used for ordering.

Rows and pending positions are held until commit. An interrupted transaction emits no buffered rows and retains the previous committed checkpoint. Memory is capped at 64 MiB of retained rows per transaction: after-images, plus the key-only record of each propagated delete, whose key values are copied so the before-image itself is not kept (see Delete propagation). Other before-images are discarded and do not count. Oversized transactions fail rather than skip data. Source fields are retained with each buffered row. Existing optional metadata remains available.

This candidate is restricted to the unsharded `-` shard. Successive positions must contain the previous GTID set. A new primary UUID is supported when its history extends the previous set; divergent or regressing histories and resharding fail. Deleted rows are dropped unless their table is listed in `delete_propagation_tables` (see Delete propagation below).

## Validation

Tests cover repeated updates, exact replay, several transactions in one response, transactions split across responses, interrupted commits, rollback, snapshot resume, CDC during copy, primary UUID changes, incomparable histories, and memory limits. Existing source tests also pass. `vitess_compat_test.go` pins what the connector relies on from vitess, psdb and grpc: field values, GTID comparison, saved cursor bytes, and an ordered sync over a real gRPC connection. Its expected values came from vitess 0.17.6, so run it on both sides of a dependency upgrade.

Before production use, run an isolated Airbyte trial with a separate destination prefix. Verify discovered schema, the destination's merge ordering, resumed VStream state, snapshot completion, and source/destination row comparisons.

When deploying, retain the current GTID checkpoint, add the column through schema discovery, and select it as the destination cursor. Existing rows initially have a null ordering value; the first newer source event should supersede them. A historical repair requires a separately validated retain-records refresh. Rolling back the image also requires restoring the old configured cursor; never rewind the VStream state.

The preflight cursor lookup now propagates stream errors and rejects empty or invalid targets. Ordered mode checks that the target and committed GTID histories are comparable before the quiet-stream fast path. A lagging replica with an older, comparable target remains a safe no-op; an unrelated history fails without advancing the checkpoint. Regression tests ensure unavailable, empty, invalid and divergent targets fail rather than silently succeeding.

## Delete propagation

VStream reports a hard delete as a row change with a before-image and no after-image. The connector has always dropped those, so a row deleted in PlanetScale stays in the destination forever.

`delete_propagation_tables` is a comma-separated list of tables whose deletes are emitted instead. Each delete becomes a record holding only the row's primary key, `_ab_cdc_deleted_at` (the binlog event's timestamp, to the second, UTC; informational only) and the usual `_planetscale_order`. The other columns are left out so deleted content is not sent again. An append-dedup destination keyed on the primary key with `_planetscale_order` as cursor applies the record as a delete. The delete sorts after every earlier version of its row, including an insert in the same sync. An update that changes a listed row's primary key also emits a delete for the old key, ordered before the new row, so the old row cannot outlive a later erasure. Tables not in the list behave as before.

Guards, each of which fails the sync and keeps the committed checkpoint rather than dropping a delete:

- The option needs `ordered_cdc` and a primary key on each listed table, checked at discovery and at the start of each read.
- Discovery fails when a listed name is not a table, so a typo cannot silently turn deletion off.
- A read fails when a listed stream's configured catalog lacks `_ab_cdc_deleted_at` or `_planetscale_order`. Without the marker, a destination applies a delete as an ordinary upsert and the checkpoint would move past it for good.
- A delete inside a snapshot chunk fails the transaction, because snapshot rows share one version and the delete could tie with the row it deletes. A real copy chunk never contains one.

Known window: a destination that hard-deletes leaves no tombstone. If a sync commits a delete to the destination but fails before its state is saved, the retry replays from the earlier checkpoint. If that retry's stop position falls before the delete, for example on a lagging RDONLY tablet, it re-inserts the older version and the row is back until a later sync replays the delete. A check on the destination for deleted keys that came back catches this.

Rollout:

1. Build an image from this branch and run an isolated trial against a separate destination prefix, as for ordering. Delete a row in a scratch table and check it disappears after one sync. Check that a row inserted and deleted between syncs never appears, and that a sync with the option set but the old catalog fails.
2. Check the destination's version and its CDC deletion mode, and confirm the trial on that exact version. Use hard delete. Soft delete keeps a key-only tombstone with every other column null, which removes the content but adds rows that consumers count unless they filter `_ab_cdc_deleted_at IS NULL`.
3. Pause the production connection and wait for any running job to finish. Set `delete_propagation_tables`. Refresh the source schema, keeping the GTID state and without resetting or refreshing the streams' data. Confirm that each listed stream is append-dedup on its source primary key with `_planetscale_order` as cursor, and has `_ab_cdc_deleted_at` selected. Then resume.
4. After the first successful sync with the option on, remove from the destination any rows deleted at the source before the cutover. The connector only propagates deletes it reads from then on.

Add a table only after checking the destination's consumers. Once it is listed, rows later deleted at the source also disappear from the destination, including any those consumers still read.
