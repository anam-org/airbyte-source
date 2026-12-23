# Trialling a new image on an isolated connection

Use this before pointing production at a new image, for example after a dependency upgrade. It runs the current image and the candidate side by side on their own connections, then compares what each wrote. Nothing here changes the production source, connection or tables.

The comparison is exact because `_planetscale_order` comes from the committed transaction, not from the sync. Two images that read the same transaction must write the same version of the same row.

## 1. Build the candidate

Run the `Build ordering candidate` workflow on the branch. It pushes `ghcr.io/anam-org/airbyte-source:ordering-<commit>`. No Airbyte connection uses a tag until someone sets it.

## 2. Set up two connections

1. Add a **new** custom source definition for the candidate tag. Don't edit the production one: every source that uses a definition moves with its tag. Add a second new definition with the tag production runs today.
2. Create one source on each definition. Copy the production settings, including `ordered_cdc`, `delete_propagation_tables` and the replica choice. Use a separate PlanetScale password so it can be revoked afterwards.
3. Create one connection per source, scheduled manually, writing to BigQuery with the stream prefixes `trial_current_` and `trial_candidate_` in a separate dataset. Set the sync mode to **incremental append**, so every version is kept and can be compared.
4. Select `user`, `organization`, `member` and `turnkey_session_judge_result`. The last one is in `delete_propagation_tables`, so it exercises deletes. Leave `engine_session` for a second round, because it is much larger.

The trial tables hold personal data and Lab's erasure process doesn't reach them. Delete them within a few days (step 5).

## 3. Run

1. Sync `current` once. This is the snapshot. For each table, note `SELECT MAX(_planetscale_order)`: it is `STEP_1_VERSION` in the first query.
2. Copy the connection state from `current` to `candidate` (connection settings, advanced, connection state). The candidate now has to read a checkpoint the current image saved, as it will in production.
3. Wait until each table has new rows and at least one judge result has been deleted. If no real delete is due, run the whole trial against a development database branch and delete a scratch row there. Never delete a production row for this.
4. Sync `candidate`, then `current`. Both start from the same checkpoint. Run the first query below now.
5. To rehearse a rollback, copy the state from `candidate` to `current` and sync `current` again. It must continue without an error and without a new snapshot.
6. To check the copy phase, clear `candidate`, sync it from scratch, then sync `current` once more. Run the second query below.

## 4. Compare

Changes read by both connections, after step 3.4. Run it for each table and replace the dataset, the table, `STEP_1_VERSION`, and the key if it isn't `id`. Every count except `compared` must be 0, and `compared` must not be.

```sql
WITH current_rows AS (
  SELECT DISTINCT id, _planetscale_order AS version,
    TO_JSON_STRING((SELECT AS STRUCT t.* EXCEPT (_airbyte_raw_id, _airbyte_extracted_at, _airbyte_meta, _airbyte_generation_id))) AS body
  FROM `PROJECT.TRIAL_DATASET.trial_current_TABLE` t
),
candidate_rows AS (
  SELECT DISTINCT id, _planetscale_order AS version,
    TO_JSON_STRING((SELECT AS STRUCT t.* EXCEPT (_airbyte_raw_id, _airbyte_extracted_at, _airbyte_meta, _airbyte_generation_id))) AS body
  FROM `PROJECT.TRIAL_DATASET.trial_candidate_TABLE` t
),
-- Up to the last version both connections have read. ':0:' marks a change, ':1:' a snapshot row.
shared AS (
  SELECT LEAST((SELECT MAX(version) FROM current_rows), (SELECT MAX(version) FROM candidate_rows)) AS last_version
)
SELECT
  COUNT(*) AS compared,
  COUNTIF(b.id IS NULL) AS missing_from_candidate,
  COUNTIF(a.id IS NULL) AS only_in_candidate,
  COUNTIF(a.body != b.body) AS different
FROM (SELECT * FROM current_rows, shared WHERE version LIKE '%:0:%' AND version > 'STEP_1_VERSION' AND version <= last_version) a
FULL OUTER JOIN (SELECT * FROM candidate_rows, shared WHERE version LIKE '%:0:%' AND version > 'STEP_1_VERSION' AND version <= last_version) b
  USING (id, version);
```

Snapshot rows, after step 3.6. A snapshot row must equal the newest version `current` holds at or before it. `missing_from_current` and `different` must be 0.

```sql
WITH current_rows AS (
  SELECT id, _planetscale_order AS version,
    TO_JSON_STRING((SELECT AS STRUCT t.* EXCEPT (_airbyte_raw_id, _airbyte_extracted_at, _airbyte_meta, _airbyte_generation_id, _planetscale_order))) AS body
  FROM `PROJECT.TRIAL_DATASET.trial_current_TABLE` t
),
snapshot AS (
  SELECT id, _planetscale_order AS version,
    TO_JSON_STRING((SELECT AS STRUCT t.* EXCEPT (_airbyte_raw_id, _airbyte_extracted_at, _airbyte_meta, _airbyte_generation_id, _planetscale_order))) AS body
  FROM `PROJECT.TRIAL_DATASET.trial_candidate_TABLE` t
  WHERE _planetscale_order LIKE '%:1:%'
),
matched AS (
  SELECT s.id, s.body, ARRAY_AGG(c.body IGNORE NULLS ORDER BY c.version DESC LIMIT 1)[SAFE_OFFSET(0)] AS current_body
  FROM snapshot s
  LEFT JOIN current_rows c ON c.id = s.id AND c.version <= s.version
  GROUP BY s.id, s.version, s.body
)
SELECT COUNT(*) AS compared, COUNTIF(current_body IS NULL) AS missing_from_current, COUNTIF(body != current_body) AS different
FROM matched;
```

Also check that:

- `turnkey_session_judge_result` has at least one row with `_ab_cdc_deleted_at` in both tables, holding only its key.
- no row in the candidate table has an entry in `_airbyte_meta.changes` that the current table lacks. Those are conversion errors.
- each candidate sync succeeded on its first attempt, and its run time and memory are close to the current image's.

## 5. Clean up

Delete both connections, both sources, both definitions and the trial dataset, and revoke the trial PlanetScale password.

## 6. Move production, once approved

Pause the production connection and wait for any running job to finish. Note the current tag, set the new one on the production definition, then resume and watch one sync. The saved state format doesn't change, so rolling back is setting the old tag again. Never clear or rewind the state.
