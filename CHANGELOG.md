# Changelog

Notable changes to `s3gc`, newest first.

This file records **what changed and why**. Preserve the evidence for defects
found on real clusters so later readers can understand the decisions.

Format loosely follows [Keep a Changelog](https://keepachangelog.com/).
Keep customer names, cluster identifiers, and credentials out of this file.
See `CLAUDE.md`, rule 4. Describe findings by the behavior they expose.

## [Unreleased]

## [0.11.0] - 2026-12-22

A read-only `scan` phase and a machine-readable run summary, for programs
that schedule s3gc and read its results. The delete lifecycle is unchanged.

### Added

- `PHASE=scan` in the Kubernetes entrypoint and renderer: collect, then
  dry-run, in one read-only Job. Reporting orphans used to take two Jobs with
  an operator in between, which does not suit scheduled or one-button scans.
  A failed collect stops the Job before the dry-run. A scan refuses to start
  when `S3GC_DELETE_CONFIRMATION` has any value, valid or not, and the
  renderer rejects `PHASE=scan` with a `DELETE_CONFIRMATION`, so a scan
  manifest cannot be one variable away from a delete. Both steps write
  run-log rows under one run id: `S3GC_RUNID` when set, otherwise one the
  entrypoint generates. `S3GC_FRESH_RUN=true` and the 24 hour `USEAGE_HOURS`
  floor apply as in the separate phases. The delete lifecycle is unchanged: a
  delete still needs a reviewed result, approval and the confirmation token.
- A machine-readable run summary. A phase that completes prints one JSON
  object on its own line to stdout and writes the same JSON as the message of
  a `summary` run-log row, before the final `finish` row. A program that
  schedules s3gc had to parse log messages to learn what a run found, and the
  request counts were recorded nowhere. The summary names the run, its scope,
  the s3gc version and image, elapsed seconds, and per-phase counters:
  objects listed and inventoried and list requests for collect; candidates or
  confirmed deletions, delete calls (including resends of failed keys) and an
  order-independent digest of the keys and sizes for use. List requests are
  computed as one per 1000 keys listed, not measured. Both request counters
  count the calls s3gc makes: attempts the HTTP client retries inside one
  call are not visible to it and are not counted. A failed phase writes
  no summary. The run-log table is unchanged, so existing tables need no
  migration. The summary holds no prices: cost depends on the provider.
- The Kubernetes Job template passes the pinned image reference as
  `S3GC_IMAGE`, which the summary reports as `image`.
- `s3gc.py` has a `__version__`. A test keeps it equal to the newest release
  in this file.

## [0.10.0] - 2026-12-22

An operational release driven by a production GCS delete that could not finish
a sample. The delete phase now reads each sample completely, and closes the
ClickHouse stream, before it deletes anything, so slow deletes no longer trip
the server's 30 s `http_send_timeout`. Per-object deletion (GCS) runs on 8
threads by default.

**Upgrade note (all providers, including AWS):** a delete sample may hold at
most `--max-sample-rows` / `MAX_SAMPLE_ROWS` candidates (default 2000000,
about 1 GB of pod memory). A larger sample fails before anything is deleted
from it; earlier samples stay deleted and checkpointed. For very large
cleanups, raise `SAMPLES` and re-collect, set `USETOTAL`, or raise
`MAX_SAMPLE_ROWS` together with `MEMORY_LIMIT`.

### Fixed

- The delete phase now reads each sample's whole anti-join result, and closes
  the ClickHouse stream, before it deletes the first object of that sample.
  A production GCS run deleted between block reads. GCS has no batch delete,
  so one ~65k-row block took many minutes. ClickHouse's HTTP server aborts a
  response when the client stops reading for `http_send_timeout` (30 s by
  default, set on the listener, so a per-query setting does not change it).
  Every sample after its first block then failed on the next block read. Rows
  are held in memory up to the new `--max-sample-rows` /
  `S3GC_MAX_SAMPLE_ROWS` (default 2000000). A larger sample fails before any
  delete from it and tells the operator to raise `--samples` or set
  `--usetotal`. Dry-run still streams. Checkpoints, per-sample preflight and
  tombstone writes are unchanged.

- Review hardening of the above:
  - If starting a delete thread fails mid-batch, the deletes already
    confirmed are still checkpointed, then `S3DeletionError` is raised. Rows
    never started are neither deleted nor tombstoned. Concurrent deletes use
    explicit worker threads with one result slot per row.
  - Every row must start with `--s3path` (when set), on both delete paths,
    or the sample fails before any delete.
  - `--max-sample-rows` is checked per row, so at most that many candidate
    rows are held. The driver also materializes each incoming block (about
    `max_block_size` rows), so it does not cap all memory.
- Operational notes for drained samples:
  - A sample is deleted only after the whole sample has been read, so the
    reference comparison is older for early rows than with streaming. Do not
    run delete during restores or backups.
  - Delete batches are now sliced across the whole sample, not per stream
    block, so a batch can span what used to be two blocks.
  - With `S3AUTH=iam` and a delete concurrency above 1, credential refresh
    can happen concurrently. Prefer modest concurrency.

### Added

- `--delete-concurrency` / `S3GC_DELETE_CONCURRENCY` (default 8, refused below
  1): per-object deletion (GCS, or `--use-remove-objects false`) runs on
  worker threads within each batch. Confirmed deletes are still checkpointed once
  per batch, and any failure still raises `S3DeletionError` afterwards. The
  S3 connection pool is sized to match. The batch
  `remove_objects` retry helper is unchanged, but batches are now sliced
  across the drained sample. Request membership and checkpoint grouping
  therefore differ from v0.9.0: a key from a later stream block can share a
  request with an earlier failing key.
  The default is 8 because one thread needs roughly 14 to 28 hours per million
  GCS objects at 50 to 100 ms per DELETE. Eight threads send about 80 to 160
  requests per second, far below GCS's initial per-bucket write rate. Batch
  `DeleteObjects` (AWS) starts no threads. Set 1 for one delete at a time.
- GCS answers DELETE of a missing key with `NoSuchKey` (AWS: 204). The
  per-object path still treats that as a failure, as in v0.9.0. See `TODO.md`.
- Optional `DELETE_CONCURRENCY` and `MAX_SAMPLE_ROWS` keys in the Kubernetes
  renderer, template and `example.env`. Both validate as positive integers and
  render no variable when empty.

### Documentation

- Explained the difference between the collection age (`--age`,
  `S3GC_AGE`) and the use age (`--useage`, `S3GC_USEAGE`). Operators found
  the two settings hard to tell apart: both are hours of object age and
  their `--help` texts were nearly identical. The CLI help now names the
  phase each applies to, and the CLI reference has a comparison table. Only
  the use age is a safety floor, and the Kubernetes renderer sets only that
  one.

## [0.9.0] - 2026-12-02

An operational release driven by two production delete attempts that stopped
on transient per-key S3 `InternalError` responses. Batch deletion now retries
those keys within a short, bounded budget after checkpointing every confirmed
deletion, and a delete response that cannot be matched to the requested keys
no longer checkpoints a key S3 may not have deleted. The CLI and configuration
reference is now complete.

### Added

- Batch deletion now retries keys that a `DeleteObjects` response reports as
  failed with `InternalError`. Two production delete attempts stopped after
  S3 returned HTTP 200 with `InternalError` for one key, and later three keys,
  in the response body. Neither the HTTP status retries nor the transport
  reconnect see those per-key errors, so each attempt raised
  `S3DeletionError` and needed a replacement Job. Confirmed deletions are now
  checkpointed before any backoff. Only the failed keys are resent, with
  exponential backoff and full jitter, for at most `--s3-delete-retries` /
  `S3GC_S3_DELETE_RETRIES` rounds (default 3, `0` disables). No new round
  starts past a fixed 20 second deadline per batch, because the ClickHouse
  result stream is paused meanwhile. Each round writes a `retry` run-log
  event. Other error codes and a spent budget still fail the Job, and Job
  reruns stay under operator control. The per-object GCS path is unchanged. A retry resends the
  key name only, with no version, size, or modification-time check, exactly
  like the first attempt; object identity protection remains in `TODO.md`.

### Fixed

- A batch delete error that names a key outside the request no longer lets
  the failed key be checkpointed as deleted. Such a response, like one whose
  error carries no key name, now checkpoints nothing and fails the Job, so
  the keys stay in the inventory for a replacement Job.

### Documentation

- Added a complete CLI and configuration reference, including aliases,
  environment variables, defaults, precedence, and phase examples. Explained
  how `--usecollected` reuses an inventory and documented a manually reviewed
  shared-bucket workflow, because a single configured cluster cannot identify
  references held by independent clusters. Clarified that `USETOTAL` applies
  per sample rather than as a global Job limit.
- Simplified current operator and contributor guidance while preserving release
  history. Aligned logging names, listing permissions, inventory recovery,
  preflight limitations, and Job retry wording. Connected the packaged skill
  to the manual shared-bucket workflow and clarified its table-creation examples.

## [0.8.0] - 2026-10-25

An operational release driven by two production incidents. A collect Job
created its auxiliary table in the ClickHouse user's current database because
the database was only expressible inside `COLLECTTABLEPREFIX`; the new
`--collectdatabase` option makes it explicit. And a single dead replica in a
Replicated auxiliary database cost every run about six minutes before it
crashed with a misleading `IncompleteRead`; every phase now checks that
database's replicas before its first DDL and fails at once, naming them.
Credentials are also no longer printed by the connection log, the debug
parameter dump or `--listoptions`.

### Added

- Added `--collectdatabase`/`S3GC_COLLECTDATABASE` to qualify the auxiliary
  and run-log tables' database explicitly, instead of only as an embedded
  `db.prefix_` string in `COLLECTTABLEPREFIX`. A production collect Job once
  created its auxiliary table in the ClickHouse user's current database
  because that embedded qualification was easy to omit. The two settings must
  agree when both are given: a conflicting pair now fails before any S3 or
  ClickHouse call, instead of silently picking one. `COLLECTTABLEPREFIX`
  alone still works unchanged for existing deployments. Also fixed
  `check_samples_match_partitioning()`, which always checked
  `currentDatabase()` and so silently skipped its `--samples`-mismatch
  warning whenever the auxiliary table lived in a different database — a
  second, independent bug the same incident exposed.

### Fixed

- Removed ClickHouse and S3 credentials from diagnostic log records. The
  ClickHouse connection message no longer prints its password, and the debug
  parameter dump redacts passwords, access keys, and session tokens before
  constructing the log record. This protects short credentials and handlers
  that do not use the console formatter's masking.
- Redacted ClickHouse and S3 credentials from the `--listoptions` environment
  output while preserving its non-secret settings, so the configuration helper
  cannot print secrets into terminal history or captured job output.
- The optional Replicated-database liveness re-check now warns and skips the
  preflight when its second replica lookup returns no rows. It no longer reports
  that a zero-replica re-check passed.
- **Every phase now checks, before any DDL, that all replicas of a Replicated
  auxiliary database respond.** Every DDL in a database with
  `ENGINE = Replicated` waits for all replicas registered in it. With one
  registered replica down — its pod gone and its hostname no longer resolving —
  the collect phase's first `CREATE TABLE IF NOT EXISTS` waited
  `distributed_ddl_task_timeout` (180 s) and failed with `TIMEOUT_EXCEEDED`
  (159), even though the tables already existed. The server had already sent
  `200 OK`, so the HTTP client reported only `http.client.IncompleteRead`, and
  the real cause was visible only in `system.query_log`. Each run lost about
  six minutes (the run-log `CREATE`, then the auxiliary-table `CREATE`) before
  crashing with a misleading traceback. `preflight_database_replicas()` now
  runs right after the ClickHouse connection: it confirms in
  `system.databases` that the database engine is `Replicated` (a configured
  cluster that merely shares the database's name does not count), then reads
  each registered replica's `is_active` from `system.clusters`. An inactive
  or unknown replica exits 1 at once, with one message naming the database
  and those replicas. Only rows with a `database_replica_name` count: a
  configured cluster named like the database adds its own rows with
  `is_active` NULL, which would otherwise block every phase. With
  `S3GC_REPLICA_LIVENESS_RECHECK=true` the check also waits the Keeper
  session timeout from `system.zookeeper_connection` plus
  `S3GC_REPLICA_LIVENESS_MARGIN_MS` (default 1000 ms, never negative) and
  reads `is_active` again: a replica that crashed just before the run stays
  active until Keeper expires its session (30 s on the lab after `SIGKILL`).
  The re-check is opt-in because it adds that wait to every run. A database that is not Replicated is skipped without
  waiting; a server that cannot report liveness logs a warning and continues.
  Liveness deliberately does not come from `clusterAllReplicas(<db>, ...)`:
  ClickHouse runs that on the other replicas as the database's
  `cluster_username`, `default` unless configured, not as the s3gc user. A
  first version did, and on a lab whose `default` user had a password it
  failed a healthy database with `default: Authentication failed` while the
  DDL itself, which goes through Keeper, succeeded. Collect itself never
  needed the other replicas — `INSERT` is not DDL — so the check guards only
  the DDL the tool issues; the delete-time topology preflight is unchanged.

### Documentation

- Reworked the Kubernetes guidance into a phase-based production runbook and a
  compact configuration reference. It now states the workload-identity
  contract while preserving the Job's least-privilege ServiceAccount-token
  setting, and the packaged agent skill uses the same approval and age-window
  safeguards.

- Expanded the Kubernetes prerequisites into a copy-paste-ready ClickHouse
  database/user/grant sequence and a static-credential Secret creation
  sequence. The runbook now requires a database-qualified collection-table
  prefix, so an auxiliary table cannot silently resolve in an unexpected
  ClickHouse user default database. It also calls out the `REMOTE` grant for
  clustered preflight and the S3 IAM permissions needed by collect and delete.

- Documented the collection scope for an installation-wide cleanup. An object
  layout with a `<installation>/<replica>/` level tempted an operator to
  collect one replica's prefix, which misses the other replicas' orphans. The
  guides now say to collect the parent prefix into one inventory table and
  rely on the clustered comparison against every replica's
  `system.remote_data_paths` — but only when that parent prefix holds one
  `S3DISKNAME`'s objects, since the orphan check matches by disk name and
  would misclassify another disk's objects under the same prefix as orphaned.

- Documented that static mode does not read the standard `AWS_ACCESS_KEY_ID`
  and `AWS_SECRET_ACCESS_KEY` variables, with a mapping to the `S3GC_*`
  Secret keys, including the optional session token in the copy-paste Secret
  creation commands.

## [0.7.0] - 2026-08-24

A safety release, and its headline is uncomfortable: the dangerous
configuration was also the default one. `--useage` defaulted to 0, which emits
no age predicate at all, and that window is the only thing standing between a
run and a part ClickHouse has uploaded to S3 but not yet registered in
`system.remote_data_paths`. Anyone who never set the flag was running without
the protection. It now defaults to 24 hours and refuses anything lower, in both
the tool and the renderer.

The other half of the release is evidence. Mutation testing showed that nine of
eleven deliberate breakages of the deletion scope passed the previous suite
fully green — including turning the `LEFT ANTI JOIN` into a plain `LEFT JOIN`,
and making `--dry-run` delete for real. The scope is now asserted directly, and
a run leaves a durable record in ClickHouse that outlives the pod that wrote
it.

### Fixed

- **Cluster topology is re-checked before every sample, not once per run.** The
  preflight was a point-in-time check while the anti-join loop can run for
  hours. A replica that dropped out mid-run took its references with it, so
  blobs it alone held started looking orphaned — and nothing noticed. Now
  re-verified before each sample and failed closed. `ch_client` is free at that
  point: the previous sample's stream has closed.

- **`--useafter` is quoted as a SQL string literal.** It was interpolated bare,
  so an operator-supplied value landed as an identifier — the only unquoted
  value in the anti-join `WHERE` clause. The strict `xfail` added when this was
  recorded flipped to XPASS and became a real test, which is what it was for.

- **The image sets `PYTHONUNBUFFERED=1`.** stdout is a pipe under Kubernetes so
  `print()` was block-buffered, and Python's default SIGTERM handling exits
  without flushing: a Job killed at `activeDeadlineSeconds` lost its buffered
  tail, including the closing `s3gc: OK`, and the `dev-automation` shell echoes
  interleaved wrongly against it. Logger records were never affected —
  `StreamHandler.emit()` flushes per record.

### Changed

- **`--useage` now has a hard floor of 24 hours, and defaults to 24** instead
  of 0. Below the floor a run is refused outright rather than warned about, for
  `--dry-run` as well as delete.

  Why a floor and not a warning: the age window is the *only* thing standing
  between a run and live data. ClickHouse uploads a part's blobs to S3 and
  registers them in `system.remote_data_paths` a moment later; in that window a
  live blob is absent from the reference table and looks orphaned, and there is
  no per-object re-check before the S3 delete. `--useage 0` silently removed
  that protection, the default *was* 0, and `render.py` accepted it — so the
  dangerous configuration was also the out-of-the-box one for anyone who did
  not set it.

  Why a floor and not a hardcoded constant: the parameter is only dangerous
  downward. Upward it is the "be more careful" lever — a cluster with slow
  merges or long-running mutations may legitimately want 72 hours or a week.
  Removing it would forfeit that and buy nothing the floor does not already
  give.

  Refused for `--dry-run` too, deliberately: a preview computed over a wider
  set than the delete would honour is worse than no preview, because the
  reviewed number is the one the customer approves.

  The floor is enforced in **both** `s3gc.py` and `render.py`. The renderer
  catches it before a Job is applied; the tool catches a direct CLI run, which
  never passes through the renderer at all.

  **Development escape hatch, scoped to the one non-production phase.**
  `PHASE=dev-automation` seeds and deletes its own fixtures within minutes, so
  a 24 hour window would make it find nothing and "succeed" vacuously — worse
  than failing. That phase, and only that phase, passes
  `--dev-allow-short-useage`; the `collect`, `dry-run` and `delete` branches of
  the entrypoint never do, and a test asserts it. A run that uses it logs a
  warning and writes a `warning` row to the durable run log, so it can never be
  mistaken for a normal one. The entrypoint passes the explicit
  `--dev-allow-short-useage=true` value required by the boolean parser.

### Added

- **A durable run log in ClickHouse**, `<COLLECTTABLEPREFIX><disk>_log`, written
  beside the auxiliary table and **never truncated**.

  Why: pod logs are not a record. The kubelet rotates container output (10Mi
  over 5 files by default), so `kubectl logs` cannot return the beginning of a
  long run, and `ttlSecondsAfterFinished` deletes the Job and its pods along
  with everything they printed. A cleanup that reclaimed terabytes left no
  evidence of what it did once that window closed — the reported symptom was
  simply "the job does not have all the log output".

  ClickHouse is the sink rather than a volume or the bucket: the connection,
  credentials and grants already exist, a `readOnlyRootFilesystem` container
  cannot write a file, and an object written under `S3PATH` would be listed by
  the *next* collect, found absent from `system.remote_data_paths`, and become
  a deletion candidate — s3gc would garbage-collect its own logs.

  Rows are self-describing evidence, not just text: `run_id`, `phase`, `event`,
  `message`, running `objects`/`bytes`, and the scope the run was pointed at
  (bucket, prefix, disk, cluster, dry-run, ClickHouse host, container
  hostname). Events are phase start, throttled collect progress, per-sample
  start, **per-delete-batch checkpoint**, finish with attempt totals, warnings
  and errors. `S3GC_RUNID` defaults to a generated timestamped id and the Job
  template passes `JOB_NAME`, so a row traces back to the Job that wrote it.

  Three constraints, each with a test, because this is bookkeeping attached to
  an irreversible operation:

  1. **Writes go on `ch_writer`, never `ch_client`.** `do_use()` holds
     `ch_client`'s session for the whole anti-join stream, and a second query on
     a held session is `SESSION_IS_LOCKED` (373) — the 0.6.0 defect, which
     would now fire mid-delete at the worst possible moment.
  2. **A logging failure never fails the run.** One failure disables the run log
     for the remainder of the process rather than retrying every batch, and a
     missing `CREATE TABLE` grant degrades to stdout only with one warning.
  3. **Messages are redacted** through the existing `LogFormatter._filter`
     before insert, so a credential cannot reach a table that outlives the run.

  Opt out with `--runlog false` / `S3GC_RUNLOG_FLAG=false`, or `RUNLOG=false`
  in the renderer. Default on: durability is the point.

- **Collect now reports progress at INFO**, throttled to every 100 000 objects.
  Per-batch progress was logged at DEBUG only, so a multi-hour collect over
  millions of objects emitted about four lines at `--verbose` — while `--debug`
  emits one line *per object*, which on a large bucket exceeds the kubelet's
  rotation limit and destroys the beginning of its own output. The operator's
  real choice was "almost nothing" or "too much to retrieve".


- **Regression tests pinning the deletion scope itself.** The suite already
  proved that a candidate list is deleted, batched and checkpointed correctly,
  but nothing proved the list contained only orphans: the ClickHouse fake
  ignores the anti-join SQL and returns pre-canned blocks, so the one statement
  that forms the entire safety boundary was never asserted on.

  Mutation testing established the gap rather than assuming it. Against the
  65-test suite, **nine of eleven** deliberate breakages of the delete scope
  passed fully green — including turning `LEFT ANTI JOIN` into a plain
  `LEFT JOIN` (every *referenced* object becomes a deletion candidate) and
  making `--dry-run` delete for real. Only the two error-bookkeeping mutations
  were caught.

  The scope is now asserted directly: anti-join semantics, the
  `remote_path = objpath` join key, the `disk_name` predicate, the
  `clusterAllReplicas` fan-out when a cluster is configured, `active=true`,
  the `--useage` window, candidates being drawn only from the auxiliary table,
  that a dry run cannot reach S3 at all, and that the cluster/replica preflight
  gates the delete path. All eleven mutations are now caught.

  Why it is worth the words: the anti-join is correct today, so this changes no
  behaviour. It exists so that a future edit which quietly widens the deletion
  scope fails a test instead of reaching a customer bucket.

### How these defects were found

All three defects fixed above were found and fixed inside this release. The
method is recorded because it is reusable, and because the reasoning is the
expensive part to reconstruct later.

- **`USEAGE_HOURS=0` was found by writing a test that asserted the dangerous
  behaviour.** `if args.useage else ""` emitted no clause at all for 0, and
  `render.py` accepted it because only negatives were rejected. A test named
  `test_useage_zero_disables_the_age_guard` pinned that as the *existing*
  behaviour first, which turned an unease into a decidable question: is a
  zero-length age window ever legitimate? It is not — so a hard floor replaced
  the warning originally proposed, and that test was retired in favour of
  `test_useage_below_the_floor_is_refused`,
  `test_useage_below_the_floor_is_refused_for_dry_run_too`,
  `test_default_useage_is_the_safe_floor` and
  `test_renderer_rejects_useage_below_the_floor`.

- **`--useafter` was recorded as a strict `xfail` before it was fixed.** The
  value was interpolated bare, so it landed as a SQL identifier rather than a
  string literal — the only unquoted value in the anti-join `WHERE` clause, and
  fail-closed in practice. Recording it *strictly* meant the suite would break
  the moment anyone fixed it without noticing, which is exactly what happened:
  the `xfail` flipped to XPASS and became a real assertion.

- **The point-in-time preflight was found by reading the delete path for
  lifetime mismatches**, not by a failure. The check ran once, while the
  anti-join is re-issued per sample over what can be hours. A replica dropping
  out mid-run took its references with it, so blobs it alone held began to look
  orphaned — and nothing re-checked. It is now verified before every sample.

## [0.6.0] - 2026-08-19

The first release published by CI, and the first image whose provenance can be
recovered. Everything before it was a hand-built `dev-*` tag.

Two things had to be fixed to get here, both worth recording because neither is
visible from the code. The release workflow triggers on `tags: ['v*.*.*']`,
while the repository's tags were `v0.5`, `v_0.1` and `v_0.2` — none can match,
so the publish job had never run for a release. And `ghcr.io/altinity/s3gc`
already existed from the manual pushes; a GHCR package created by a user push is
not linked to its repository, so `GITHUB_TOKEN` was refused with
`denied: permission_denied: write_package` until the package's *Manage Actions
access* granted the repository the Write role. A renamed or new package will
need that grant again.

Images from this release carry `org.opencontainers.image.revision`, so a running
container maps back to a commit. Identifying which build produced an earlier
production run previously required comparing log-message formats between runs.

### Added

- **`USETOTAL` is now settable from the Kubernetes Job template**, so a use
  phase can be capped at a few thousand objects. `--usetotal` already existed on
  the command line and, through `env_prefix="S3GC"`, in the environment; it was
  simply unreachable for anyone deploying with the renderer, whose only option
  was an unbounded multi-hour run.

  This is the missing safety rail for a first delete against a newly published
  image or an unfamiliar cluster: a bounded run exercises anti-join, S3 deletion
  and tombstone write-back end to end in minutes. The session-lock defect above
  would have been caught by one, for the price of minutes instead of a run that
  died partway with objects already removed.

  The key is optional and renders no environment variable when empty, because
  `S3GC_USETOTAL` is parsed as an integer and an empty string would fail the run
  at startup. Existing environment files render unchanged.

### Fixed

- **The delete phase died on its first batch with `SESSION_IS_LOCKED` (ClickHouse
  error 373), after the objects were already gone from S3.** `connect_to_ch()`
  built a single `clickhouse_connect` client, which the driver gives an
  auto-generated `session_id`, and ClickHouse permits one query at a time per
  session. `do_use()` holds that session for the entire anti-join while it
  consumes `query_row_block_stream`, and `insert()` issues its own
  `DESCRIBE TABLE` before writing — a second concurrent query on the held
  session. The server rejected it, the job exited non-zero, and up to
  `--deletebatchsize` objects were deleted with no tombstone recorded, so a
  resumed run could not know they were done.

  Tombstone writes now go to a second client created in the same call. The
  connection is deliberate, not incidental: reverting to a shared client
  reintroduces the defect silently, because it only fires once a *real* deletion
  succeeds and the write-back is attempted.

  Evidence and why it went unnoticed: every earlier delete that reclaimed data
  ran with `--order-by-objpath`, which makes the server sort the whole result
  before streaming it, and ran against ClickHouse 25.x. The first run without
  global ordering — the documented default for Kubernetes Jobs — hit the lock 78
  minutes in, on the first block the anti-join produced. Whether ordering or the
  server version is what previously masked it was not established; the fix does
  not depend on the answer, and relying on either to keep the session free was
  accidental rather than designed.


- **`--age` silently collected nothing for anything older than a day.** The
  filter used `timedelta.seconds`, the sub-day remainder (0..86399), so computed
  age never exceeded 23 h: a 30 d 5 h old object reported **5**. Harmless at the
  default `age=0`, which is why it went unnoticed — but `--age 24`, the natural
  choice by analogy with `--useage 24`, would produce an empty auxiliary table
  and a dry-run reporting a clean bucket. Now uses `total_seconds()`.

- **`--usecollected` against a missing or empty auxiliary table exited 0**,
  which is indistinguishable from success. That is exactly what a load-balanced
  ClickHouse Service produces, because the auxiliary table is a *node-local*
  `ReplacingMergeTree`: collect writes it on one replica and a later phase looks
  for it on another. It now fails loudly and explains the replica-pinning
  requirement.

- **GCS endpoints now fall back to per-object deletion automatically.** Google
  Cloud Storage's S3-compatible API has no batch `DeleteObjects`, so
  `remove_objects()` fails there. Detected from the endpoint, with a warning
  that the per-object path is markedly slower.

### Added

- **S3 authentication modes — `--s3auth=static|aws|iam`**, merging
  [PR #2](https://github.com/Altinity/s3gc/pull/2) by **@realyota**, which added
  `--s3auth=aws`, `--s3profile` and `--s3-session-token` so credentials can come from
  the boto3 chain (AWS SSO profiles) or as explicit temporary credentials.

  That PR replaced the workload-identity path outright. Both are kept instead,
  because they are not interchangeable: `iam` uses MinIO's own provider, needs no
  `boto3`, and is what the validated Kubernetes deployments use — it hands MinIO the
  *provider* rather than frozen keys so credentials refresh across a long collect or
  delete. `aws` resolves through boto3 and suits a workstation with SSO.

  | Mode | Credentials | boto3 |
  |---|---|---|
  | `static` (default) | explicit keys, optional session token | no |
  | `aws` | boto3 chain / `--s3profile` | **yes** |
  | `iam` | MinIO workload identity (IRSA/IMDS/ECS) | no |

  `--s3profile` implies `aws`. Contradictory combinations are rejected rather
  than silently resolved, so nobody ends up authenticating with an identity they
  did not ask for.

- **Operator-facing S3 listing errors**, also from PR #2: a failed listing now names
  the required permission (`s3:ListBucket` on the bucket ARN, **even for
  `--dry-run`**) and prints the `aws sts get-caller-identity` /
  `aws s3api list-objects-v2` commands to verify the same credentials. `UserVisibleError`
  reports such failures without a traceback.

- **Wider log-secret filtering** (PR #2): `s3accesskey` and `s3sessiontoken` are now
  redacted alongside `chpass` and `s3secretkey`.

- **Kubernetes wiring for the new auth**, which PR #2 did not include: `S3AUTH` and
  `S3PROFILE` are exposed by `job.yaml.tmpl`, required and validated by `render.py`
  (`S3PROFILE` without `S3AUTH=aws` is an error), and default to `iam` in
  `example.env`. Without this the flags were unreachable from a Job. The session token
  stays out of the non-secret env file — it belongs in the credentials Secret.

- **Warning when `--samples` disagrees with the auxiliary table's
  `PARTITION BY`.** The table is created as `PARTITION BY CRC32(objpath) %
  <samples>` at collect time, so a different value during the use phase loses
  partition pruning. Measured on production-scale data: ~2 min per sample when
  matched against ~26 min when not.

- **Cumulative deletion total alongside the per-attempt one.** The closing
  `N objects … are removed` line counts only the process that printed it, which
  understated one resumed run by 16.61 TiB. It now says "in this attempt" and
  logs the auxiliary table's cumulative tombstone count.

- **30 regression tests** covering the boolean matrix (per flag, per spelling,
  plus bare-CLI compatibility), the age filter, the fail-loud path, the samples
  warning, the GCS fallback, and renderer pull-secret handling.

### Changed

- **Images are published publicly to `ghcr.io/altinity/s3gc`** instead of a
  private Docker Hub repository, matching `altinity-mcp` and
  `altinity-sql-browser`. CI authenticates with the automatic `GITHUB_TOKEN`,
  so there is no registry secret to manage or rotate.

  *Why it matters operationally:* a private image forces whoever runs a Job to
  copy a registry credential into the target namespace as an `imagePullSecret`
  and remember to delete it afterwards. A public image removes that step
  entirely.

- **`boto3` is a pinned runtime dependency** (`boto3==1.43.65`), required by
  `--s3auth=aws`. It is imported lazily, so the other modes never load it. PR #2 added
  it unpinned; the pinned set is kept per `CLAUDE.md` rule 5 — unpinned `jsonargparse`
  resolves to 4.50.x and fails at import.

- **`IMAGE_PULL_SECRET` is now optional.** `render.py` omits the
  `imagePullSecrets` block when the value is empty, rather than emitting a
  meaningless `- name: ""`. Set it only for a private mirror.

- **Multi-architecture builds are mandatory, not advisory.** ClickHouse node
  pools are frequently arm64 — one observed pool was 5× arm64 and 1× amd64,
  where an amd64-only image can only ever schedule on a sixth of the capacity.
  CI builds `linux/amd64,linux/arm64` in a single step.

- **CI validates the rendered manifest without a Kubernetes cluster.** Strict,
  digest-pinned Kubeconform schema validation replaces client-side `kubectl`,
  which attempts OpenAPI discovery against a nonexistent API server on GitHub
  runners.

- **CI explicitly excludes `dev_cluster` tests.** The pull-request suite stays
  offline even after opt-in environment-dependent coverage is added.

- Removed the deprecated S3 IAM selector. `S3AUTH=static|aws|iam` is now the
  only supported authentication interface.

### Documentation

- `CHHOST` must be a **per-replica** Service, never the load-balanced one, and
  every phase of a cleanup must use the same host.
- S3 authentication guidance now keeps static, AWS SSO/profile, and workload
  identity modes together; the Kubernetes guide calls out dedicated ClickHouse
  user provisioning and only the required table and system-table grants.
- Contributor guidance now requires test-driven, focused coverage for every
  feature, defect, and material operational behaviour change.
- Sharding recipe for `--collectonly`, which has no resume: a crash re-lists
  from the beginning, which is expensive on multi-million-object buckets.
  Re-running a shard is safe because the auxiliary table is a
  `ReplacingMergeTree` keyed on `objpath`.
- Per-cluster values that cause silent failure when wrong: `S3PATH` may
  legitimately be empty (bucket-root layouts); the disk is not always named
  `s3` (GCS-backed clusters commonly use `gcs`, which changes both the
  anti-join scope and the auxiliary table name); a `*_cache` disk is a
  filesystem cache over the same blobs, not a second reference scope.
- Buildx builder containers cache `/etc/resolv.conf` at creation, so a builder
  left running across a network change fails with
  `lookup registry-1.docker.io: i/o timeout` while the host resolves fine.

### Migration notes

- **Pull secrets are registry-scoped.** Moving from Docker Hub to GHCR silently
  invalidates an existing `imagePullSecret` even though its *name* still looks
  right: a secret holding `index.docker.io` credentials does not apply to
  `ghcr.io`, so the kubelet falls back to an anonymous token and the pod sits in
  `ImagePullBackOff` with `failed to fetch anonymous token: 401 Unauthorized`.
  With the public image the correct action is to **remove** the secret reference
  (leave `IMAGE_PULL_SECRET` empty), not to repoint it.

- **The GHCR package must be made public once**, in the organisation's package
  settings. It cannot be done through the REST API — the visibility endpoint
  returns 404 and the standard token lacks `write:packages`. Until it is flipped,
  every pull still needs credentials and the benefit above is not realised.

### Verified

All three phases were exercised end to end against a development ClickHouse cluster using the
image built from this branch, pulled anonymously from the public registry with no
`imagePullSecret`: `collect` (188 objects), `dry-run` (exactly the 16 seeded orphan
fixtures), `delete` (cluster preflight, per-batch checkpoints, cumulative total) and a
verifying `dry-run` reporting zero. `auth=iam` in the log confirms workload identity still
resolves after the credential-resolution rewrite, and the referenced tables were untouched.
Unit tests cover the `static`/`aws` modes; the GCS per-object fallback is still only
unit-tested, pending a real GCS endpoint.

## v0.2 — 2025-01-31

- Added an option to avoid batch deletion for services such as GCS.

## v0.1 — 2024-06-12

- Added object last-modified timestamps to the auxiliary table.
- Added the object age option.
