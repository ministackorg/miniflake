# Changelog

All notable changes to MiniFlake are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.2] - 2026-12-10

### Added
- **`IS_ARRAY`, `IS_OBJECT` and `TO_VARIANT`.** `IS_ARRAY(TO_VARIANT(col))`
  is `FALSE` for a string, `TRUE` for an array; SQL `NULL` gives `NULL`.
  (#42) Reported by @clemtfvr.
- **Full `FLATTEN`.** The `SEQ`, `KEY`, `PATH`, `INDEX`, `VALUE` and `THIS`
  columns, and the `PATH`, `OUTER`, `RECURSIVE` and `MODE` arguments, named
  or positional. `OUTER => TRUE` returns one row with a `NULL` value when
  there is nothing to expand. `SEQ` is always `NULL`. (#42)

### Fixed
- **`FLATTEN` over `ARRAY` and `VARIANT` input.** `LATERAL FLATTEN(input =>
  col)` failed with `UNNEST requires a single list or array` on any
  `ARRAY` / `VARIANT` column, and only worked on native lists. An `OUTER =>`
  argument was passed into the input, and a nested call such as
  `FLATTEN(input => TO_VARIANT(col))` was not rewritten at all. Both
  `LATERAL FLATTEN(...)` and `TABLE(FLATTEN(...))` now work on columns,
  expressions, `PARSE_JSON` and `ARRAY_CONSTRUCT` values. A scalar input
  expands to no rows. (#42)
- **Casting a VARIANT to a string.** `v::STRING`, `::VARCHAR`, `::TEXT` and
  `CAST(v AS STRING)` kept the JSON quotes (`"Plant A"`); a VARIANT string
  now casts to `Plant A`, JSON `null` to `NULL`, and objects and arrays to
  their JSON text. This includes `f.value::STRING` after `FLATTEN`. (#42)
- **Bracket access followed by a cast.** `col[0]::STRING` returned `NULL`
  because the cast bound to the index. Bracket access now also works on
  expressions (`PARSE_JSON(s)[0]`, `TO_VARIANT(c)[1]`), with string keys
  (`col['key']`), chained (`col['a'][0]`), after a path (`col:items[0]`),
  and on qualified columns (`f.value:name`). (#42)
- **`PARSE_JSON` on an expression.** `PARSE_JSON(a || b)` applied the
  conversion to `b` only. (#42)
- **`OBJECT` and `ARRAY` column types.** `CREATE TABLE t (o OBJECT, a ARRAY)`
  failed with `Type with name OBJECT does not exist`; both now map to
  `JSON` like `VARIANT`, including structured forms (`OBJECT(a INT)`,
  `ARRAY(INT)`) and `::OBJECT` / `::ARRAY` casts. Columns named `object`,
  `array` or `variant`, and the words inside string literals, are left alone.
  (#40, #41) Contributed by @ivanmarban.
- **`TIMESTAMPNTZ` / `TIMESTAMPLTZ` synonyms.** The underscore-less Snowflake
  type names are accepted in DDL and casts. (#40, #41) Contributed by
  @ivanmarban.
- **VARIANT / OBJECT / ARRAY results.** JSON columns are returned as valid
  JSON text (`{"k":1}`) instead of Go's `map[k:1]`, and are typed `variant`
  on the wire. (#41)
- **`ARRAY_SIZE` on ARRAY / VARIANT columns.** It counted the characters of
  the JSON text (`[1,2]` gave 5); it now returns the element count. Nested
  calls such as `ARRAY_SIZE(ARRAY_CONSTRUCT(1, 2, 3))` were also broken,
  because commas inside `[...]` and `{...}` split the function arguments.
  (#41)

## [0.2.1] - 2026-11-18

### Added
- **SQL UDFs.** `CREATE [OR REPLACE] FUNCTION ... LANGUAGE SQL` functions
  can now be called: scalar functions, `RETURNS TABLE` functions (called as
  `TABLE(f(...))`), `DEFAULT` arguments, and expression or query bodies.
  `DROP FUNCTION name(types)` and `SHOW USER FUNCTIONS` work. Python,
  JavaScript, Java and Scala functions now fail at `CREATE` with
  `Unsupported feature` instead of reporting success. (#36) Reported by
  @EduardoPetrini.
- **Stored procedures (`LANGUAGE SQL`).** `CREATE PROCEDURE`, `CALL`
  (positional, named and `DEFAULT` arguments), `DROP PROCEDURE` and
  `SHOW PROCEDURES`. Bodies support `DECLARE`, `LET`, `:=`, `IF` / `ELSEIF`
  / `ELSE`, nested blocks, `SELECT ... INTO :var`, `:var` binds, `RETURN`
  and `SQLROWCOUNT` / `SQLFOUND` / `SQLNOTFOUND`. Loops, cursors,
  exceptions, `RETURNS TABLE` and other languages fail at `CREATE` with
  `Unsupported feature`. (#37) Reported by @EduardoPetrini.
- **Bound query parameters.** `?` and `:N` placeholders from JDBC, Python
  and gosnowflake are bound instead of failing with "incorrect argument
  count". Array binds (JDBC `executeBatch`, gosnowflake `Array(...)`) run
  the statement once per row; a plain `INSERT ... VALUES` becomes one
  atomic multi-row INSERT. Staged binds (`bindStage`) fail with a clear
  error. (#30) Contributed by @ivanmarban.
- **Date/time SQL.** `CURRENT_TIMESTAMP()`, `CURRENT_TIME()`,
  `LOCALTIMESTAMP()`, `LOCALTIME()`, `SYSDATE()`, `GETDATE()`,
  `CONVERT_TIMEZONE`, `::TIMESTAMP_NTZ` / `_LTZ` / `_TZ` casts,
  `TO_TIMESTAMP_NTZ` / `_LTZ` / `_TZ`, and Snowflake format strings in
  `TO_CHAR`, `TO_VARCHAR`, `TO_DATE` and `TO_TIMESTAMP` (the format was
  ignored before). The 2-argument `CONVERT_TIMEZONE` returns
  `TIMESTAMP_NTZ`. (#34) Reported by @EduardoPetrini.
- **Async results and query status.** Query IDs are now UUIDs, as
  snowflake-sdk requires; `GET /queries/{id}/result` returns a finished
  query's result and `/monitoring/queries/{id}` its status, so
  `getResultsFromQueryId` (Node.js) and `WithFetchResultByID` (gosnowflake)
  work. (#35) Reported by @EduardoPetrini.

### Changed
- **`USE DATABASE` / `USE SCHEMA` and the login database/schema now set
  where names resolve**, per session; before, objects always landed in
  `miniflake.main`. As in Snowflake, `USE` of a missing object fails
  (`002043` / `02000`), `CREATE DATABASE` / `CREATE SCHEMA` switch the
  session to the new object, every new database has a `PUBLIC` schema, and
  `BEGIN` / `COMMIT` are per-session transactions. (#33) Reported by
  @EduardoPetrini.
- **Every error carries a Snowflake code and `sqlState`.** A missing table
  is now `002003` / `42S02` (was `002043`), an unknown function `002140` /
  `42601`, a syntax error `001003` / `42000`. The Node.js driver no longer
  replaces messages with "Request to Snowflake failed.". (#35) Reported by
  @EduardoPetrini.
- **`DATE`, `TIME` and `TIMESTAMP_LTZ` columns use their own wire types**
  instead of `timestamp_ntz`. (#34) Reported by @EduardoPetrini.

### Fixed
- **SQL API v2 (`/api/v2/statements`) responses are no longer wrapped in
  the session-API envelope.** Results, errors (HTTP 422
  `QueryFailureStatus` with the Snowflake code and `sqlState`), status and
  cancel responses use the SQL API shapes; DML reports `number of rows
  inserted|updated|deleted`; SQL `NULL` is JSON `null`. (#31, #32) Reported
  and contributed by @EduardoPetrini.
- **JDBC `addBatch()` / `executeBatch()`.** `describeOnly` requests no
  longer execute the statement (a describe of an INSERT used to insert the
  row), and responses carry `statementTypeId`, so JDBC accepts batches and
  gosnowflake's `RowsAffected()` is correct for DML. (#30) Contributed by
  @ivanmarban.
- **VARIANT path access (`col:key`) no longer rewrites text inside string
  literals** such as `'HH24:MI'`.

## [0.2.0] - 2026-10-29

### Changed
- **DuckDB 2.0.0 LTS.** The engine moves from `github.com/marcboeker/go-duckdb`
  v1.8.5 (DuckDB 1.2) to `github.com/duckdb/duckdb-go/v2` v2.20000.0
  (DuckDB 2.0.0). **Storage format:** DuckDB 2.0 can still open existing
  `--data-dir` databases, but databases it creates use storage version 69,
  which DuckDB 1.x (MiniFlake ≤ 0.1.5) cannot read. Back up `--data-dir`
  before upgrading if you might need to roll back. The native libraries are
  now fetched from `go.duckdb.org`; builds behind a restricted `GOPROXY`
  must allow it.
- **The engine runs in the Snowflake default time zone.** Every DuckDB
  connection uses `America/Los_Angeles`, matching the `TIMEZONE` session
  default reported by `SHOW PARAMETERS` and the login response, instead of
  the host's local time zone.
- **`serverVersion` in the login response is now `10.37.0`** (was `8.0.0`).
- **Removed the `Makefile`.** CI, the release workflow and the Dockerfile
  never used it; README and CONTRIBUTING now list the plain `go` / `docker`
  commands. Local builds report version `dev`; release binaries are
  stamped by the release workflow from the tag.
- **Docker images report their release version.** The Dockerfile built
  without `-X main.version`, so every published image reported `dev`;
  `docker.yml` now passes the tag version and commit as build args.
- **Integration tests use `gosnowflake/v2` v2.3.0.** gosnowflake v1 is
  affected by GO-2026-6665 / CVE-2026-86597 (sensitive data written to
  logs), which has no v1 fix. Only the test suite depended on it.

### Fixed
- **`REGEXP_LIKE`, `RLIKE` and `REGEXP` now match the whole string.**
  Snowflake implicitly anchors the pattern at both ends, so `'abc' RLIKE 'b'`
  is `FALSE`. They were rewritten to DuckDB's `regexp_matches`, which
  matches anywhere in the string; they now use `regexp_full_match`. `NOT
  RLIKE` and quoted patterns containing spaces are rewritten correctly too.
- **Division by zero raises Snowflake's error.** `x / 0` returned `NULL`
  (DuckDB 1.x) and would have returned `inf` on DuckDB 2.0. It now fails
  with error `100051`, SQLSTATE `22012`, message `Division by zero`, like
  Snowflake. `DIV0` still returns 0.
- **`DIV0NULL` returns 0 for a zero or NULL divisor.** It returned `NULL`
  when the divisor was 0 and divided by `NULL` otherwise; Snowflake returns
  0 in both cases.
- **Login response now returns the default session parameters.** The
  `/session/v1/login-request` handler returned an empty `parameters` array,
  so clients that read session parameters from the login response got
  nothing back; for example, the JDBC driver unboxes `AUTOCOMMIT` as a
  Boolean and failed without it (#25). The response now carries the same
  default catalog as `SHOW PARAMETERS`, with native JSON types: booleans as
  `true`/`false`, numbers as integers and everything else as strings. Also
  adds the missing `CLIENT_RESULT_CHUNK_SIZE` (160) default. Contributed by
  @ivanmarban.

## [0.1.5] - 2026-08-10

### Fixed
- **Gzip-encoded request bodies are now decompressed.**
  `snowflake-connector-python` gzips every request body it sends,
  including the initial `login-request`, and sets `Content-Encoding:
  gzip`. The wire-protocol handlers passed `r.Body` straight to
  `json.Decode`, which fails on a gzip stream, so the Python connector was
  rejected with `400 "invalid request body"` and could never
  authenticate. A `withDecompressedBody` middleware now inflates the body
  when `Content-Encoding` selects gzip, covering every current handler and
  any route added later in one place. `gosnowflake` does not compress
  requests, which is why the integration suite never caught it. Contributed
  by @frazier-at-cpcc.
- **Query results are now readable by `snowflake-connector-python`.** The
  query response's `rowtype` carried only `name`, `type` and `nullable`.
  The Python connector's `ResultMetadata.from_column` reads `length`,
  `precision` and `scale` by direct key access, so the first `execute()`
  failed with `KeyError: 'length'`; `gosnowflake` unmarshals `rowtype` into
  an integer struct and tolerates the missing keys, which is why the
  integration suite never caught it. Each column now carries
  `length`/`precision`/`scale`/`byteLength` with Snowflake's per-type values
  (`NUMBER` reports precision/scale, timestamps report scale, `VARCHAR` and
  `BINARY` report length, others null). Booleans are also now wire-encoded
  as `1`/`0` rather than `true`/`false`: `gosnowflake` accepts both, but the
  Python connector decodes a boolean as true only for `1`/`TRUE`, so `true`
  silently read back as `False`. Verified end to end against
  `snowflake-connector-python` 4.7.2 (login, a mixed-type query, and a table
  round-trip).


## [0.1.4] - 2026-08-05

### Fixed
- **Login response now includes `sessionInfo` and `parameters`.** The
  `/session/v1/login-request` handler omitted both fields. `gosnowflake`
  and the Python connector tolerate their absence, but the Snowflake .NET
  connector dereferences `data.sessionInfo` and iterates `data.parameters`
  unconditionally in `ProcessLoginResponse`, so login panicked with a
  `NullReferenceException` ("Object reference not set to an instance of an
  object") before the connection opened. The response now always carries a
  populated `sessionInfo` (database/schema/warehouse/role) and a non-nil
  `parameters` array, unblocking the .NET connector over HTTPS. Contributed
  by @SaiSDET.

## [0.1.3] - 2026-08-04

### Added
- **`SHOW PARAMETERS`.** Returns a default session parameter catalog
  (`key`, `value`, `default`, `level`, `description`, `type`) so drivers
  that probe config at connect time get a real result set. Supports
  `LIKE` and `IN SESSION` / `IN ACCOUNT`. `ALTER SESSION` is not wired
  yet, so value always matches default. Contributed by @fedemeister.

### Changed
- **`CREATE TASK` validates cron timezones.** Invalid IANA zones in
  `USING CRON ... <tz>` fail at create time. The timezone stays inside
  the `schedule` string (Snowflake has no separate `timezone` column on
  `SHOW TASKS`). Contributed by @fedemeister.
- **`POST /_miniflake/reset`.** Wipes DuckDB user tables, views and schemas,
  detaches non-primary databases, clears stages on disk, sessions, and
  in-process subsystem state (tasks, streams, pipes, UDFs, RBAC,
  time-travel snapshots) so CI can isolate runs without restarting the
  process. Same idea as ministack's `/_ministack/reset`: an exclusive
  lock blocks other requests while the wipe runs; health stays unlocked
  for liveness checks. Catalog state matches a fresh boot
  (`Catalog.Init` only). Attached `.duckdb` files on disk are left in
  place (DETACH only). Contributed by @fedemeister.

## [0.1.2] - 2026-08-03

### Added
- **`REMOVE @stage` / `RM @stage`.** Deletes staged files for named,
  user (`@~`) and table (`@%table`) stages, honouring subpath and
  `PATTERN` filters, and returning Snowflake's `name, result` columns.
  Contributed by @fedemeister.
- **`LIST @stage` / `LS @stage`.** Server-side file listing for named,
  user (`@~`), and table (`@%table`) stages, including qualified refs
  (`@db.schema.stage`), subpath filters (`@stage/path`), and
  `PATTERN = '<regex>'`. Wrapped by the rewriter in a marker and answered
  from the stage manager (DuckDB has no `@stage` concept), the same
  routing PUT/GET/COPY INTO use. Returns `name, size, md5, last_modified`
  matching real Snowflake output.

  `PATTERN` matches against the whole relative path, as Snowflake does,
  so `'a[.]csv'` does not match `dir/a.csv`; lead with `.*` to match
  anywhere. MD5 is computed only for `LIST`/`LS`, keeping the
  `ListFiles` path used by `COPY INTO` / `GET` free of hashing. Stages
  whose backing directory is missing, and files removed concurrently,
  list as absent instead of failing the statement. Contributed by
  @fedemeister.

### Fixed
- **`CREATE STAGE IF NOT EXISTS` and `CREATE OR REPLACE STAGE`.** Both
  clauses were parsed and then ignored, so either form failed once the
  stage existed and no setup script could be re-run. `OR REPLACE` now
  recreates the stage and discards its files, as in Snowflake.
- **`COPY INTO` from an unqualified stage.** `COPY INTO t FROM @my_stage`
  built its stage key from empty database and schema parts, looking up
  `..MY_STAGE` and always failing with `stage does not exist`. Only the
  fully qualified `@db.schema.stage` form worked, which is why the
  existing tests (all qualified) never caught it; the form documented in
  this README's own Snowpipe example could not run. Stage references are
  now resolved in one place for every statement that takes one, so
  `COPY INTO`, `LIST`, `REMOVE`, `PUT` and `GET` agree on what a
  reference means. `PUT` and `GET` gain qualified, `@~` and `@%table`
  references as a result.Contributed by @fedemeister.
- **Stage paths can no longer escape their stage.** A reference such as
  `@s/../../etc` addressed files outside the stage directory, because
  `filepath.Join` cleans `../` segments instead of rejecting them. The
  containment check (`stage.ResolveInStage`) is now shared by every
  statement that writes through a stage path — `PUT`, `GET`, `REMOVE` and
  `COPY INTO` unload — closing the remaining `COPY INTO @s/../../x` write
  escape.Contributed by @fedemeister.
- **`@stage/<path>` is a literal prefix.** Subpath filtering matched whole
  path components only; Snowflake treats the path as a raw string prefix
  ("names that begin with a common string"), so `@stage/data` now also
  matches `database.csv`, matching real Snowflake. Contributed by
  @fedemeister.

## [0.1.1] - 2026-07-29

### Added
- **HTTPS support.** MiniFlake now serves TLS and plain HTTP on the same
  `--port`; the first byte of each connection selects the protocol. Drivers
  that require TLS and have no plain-HTTP mode — notably the Snowflake .NET
  connector — can now connect, while `protocol=http` clients (gosnowflake,
  Python, JDBC) are unaffected. A self-signed certificate is generated once and
  persisted at `<data-dir>/miniflake-cert.pem` (stable across restarts, so
  strict clients trust it once); `--tls-cert` / `--tls-key` override it with
  your own key pair. Reported by @SaiSDET.

## [0.1.0] - 2026-06-06

First public release. MiniFlake serves the Snowflake HTTP wire protocol on
top of DuckDB. The query path is exercised end-to-end through the official
gosnowflake driver in `test/integration/`.

### Added

- **Build**: `cmd/miniflake/main.go` entrypoint, wires the full subsystem
  stack (engine → orchestrator → server) with the task scheduler started.
  `--host`, `--port`, `--data-dir`, `--stage-dir`, `--log-level`,
  `--read-only`, `--version` flags.
- **MERGE INTO** rewriter (single-key upsert form) — maps to DuckDB
  `INSERT ... ON CONFLICT DO UPDATE`. Complex MERGE forms pass through.
- **Streams (CDC)**: `CREATE/DROP/SHOW STREAM`, DML change-record hooks,
  `SYSTEM$STREAM_HAS_DATA` integration with the task scheduler.
- **Tasks**: `CREATE/DROP/ALTER/SHOW/EXECUTE TASK`, real stdlib cron
  parser (lists, ranges, steps, IANA timezone suffix, Vixie-cron OR
  rule), DAG ordering.
- **Pipes**: `CREATE/DROP/SHOW PIPE` and Snowpipe REST ingest at
  `POST /v1/data/pipes/{db}/{schema}/{pipe}/insertFiles`.
- **Time travel**: `UNDROP TABLE` (snapshot on `DROP`, restored via
  parquet) and `AT (OFFSET => -N) / AT (TIMESTAMP => '…') / BEFORE`
  query rewriting via pre-DML snapshot capture.
- **PUT / GET** server-side handlers (file transfer via the stage
  manager). The gosnowflake driver intercepts these client-side for its
  own presigned-URL flow; the Python connector and JDBC reach the
  server.
- **`LATERAL FLATTEN`** rewrite that binds the value column so `t.value`
  resolves through DuckDB's `unnest`.
- **CI**: `.github/workflows/test.yml` (Ubuntu + macOS, Go 1.26, race
  tests, gofmt, vet, staticcheck) and `.github/workflows/docker.yml`
  (PR smoke-test, main + tag publish to GHCR).
- **Honest README**: feature matrix with three markers — ✅ exercised by
  integration test, 🟡 building block exists but not wired end-to-end,
  🚧 planned.

### Fixed

- Server: invalid session tokens no longer fall through to a temporary
  session. Return HTTP 401 with code `390100`.
- Server: `SessionID` derived from an atomic counter (was
  `time.UnixMilli()%100000`, which collided under concurrent login).
- Server: `handleLogin` reads `databaseName` / `schemaName` /
  `warehouse` from URL query parameters in addition to the body —
  gosnowflake passes them in the query string and earlier sessions
  defaulted everything to `miniflake`/`main`.
- Session: empty database/schema default to `miniflake`/`main`
  consistently for downstream multi-tenant lookups.
- `internal/copyinto/fileformat.go`: pre-existing map-iteration race
  where `TYPE = CSV` could reset previously-iterated options (e.g.
  `SKIP_HEADER`). Now done in two passes (TYPE first).
- `internal/timetravel/timetravel.go`: `CaptureSnapshot` no longer
  qualifies the COPY statement with `"db"."schema"."table"` — DuckDB
  only knows tables under the current schema, the prefix was causing
  every snapshot capture to fail silently.
- `internal/task/task.go`: dropped unused `allNames` accumulator
  (staticcheck SA4010); switched lowercased equality compares to
  `strings.EqualFold` (SA6005).

### Known limitations

- **PUT / GET** through `gosnowflake` won't reach the server — the
  driver intercepts these and runs its own presigned-URL flow. Python
  and JDBC clients reach the server-side handler.
- **Cloning** is CTAS-backed, not true zero-copy. Zero-copy snapshots
  would require a storage overlay DuckDB doesn't natively support.
- **JavaScript UDFs** are not implemented (would need the `goja`
  runtime, intentionally deferred).
- **`AT (OFFSET => -N)` for very fresh tables**: a snapshot exists but
  the cutoff is more recent than every snapshot, so the query returns
  "no snapshot at or before". Matches the Snowflake semantic.

[Unreleased]: https://github.com/ministackorg/miniflake/compare/v0.2.2...HEAD
[0.2.2]: https://github.com/ministackorg/miniflake/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/ministackorg/miniflake/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/ministackorg/miniflake/compare/v0.1.5...v0.2.0
[0.1.5]: https://github.com/ministackorg/miniflake/compare/v0.1.4...v0.1.5
[0.1.4]: https://github.com/ministackorg/miniflake/compare/v0.1.3...v0.1.4
[0.1.3]: https://github.com/ministackorg/miniflake/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/ministackorg/miniflake/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/ministackorg/miniflake/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/ministackorg/miniflake/releases/tag/v0.1.0
