## Endpoint Format

```
postgres://username:password@hostname:port/database-name
```

If you only supply `postgres://` as the endpoint, kine will attempt to do the following:
* Connect to localhost using `postgres` as the username and password
* Create a database named `kubernetes`

## PostgreSQL upgrades

Point reads, writes, watch polls, and range counts use the existing revision
log and indexes. Deploying or rolling back the Kine binary requires no data
conversion.

Migration 3 optionally adds `kine_compaction_candidate_index`. It lets the
compactor skip newly created keys with no previous revision to remove. The
index uses disk space and adds maintenance work for updates and deletions.
Enable it on workloads where compaction spends time scanning create-heavy
revision ranges.

* On a database already using `bigint` revisions and `text COLLATE "C"` names,
  set `KINE_SCHEMA_MIGRATION=3` on one Kine instance. It builds the index
  concurrently and repairs an interrupted build when restarted.
* On an older layout, version 3 also requests the earlier column migrations.
  Those changes can lock the table and invalidate prepared statements in older
  processes. To add only the index while those processes are serving traffic,
  run the following from the repository root with Kine's database and search
  path. Leave the migration setting at its existing value.

```sh
psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -f pkg/drivers/pgsql/migrations/003_compaction_index.sql
```

After a manual build, check that the index is valid. If a cancelled build
left it invalid, run `REINDEX INDEX CONCURRENTLY kine_compaction_candidate_index`
in its own transaction (psql's default autocommit mode).

```sql
SELECT indisvalid FROM pg_index
WHERE indrelid = 'kine'::regclass
  AND indexrelid = 'kine_compaction_candidate_index'::regclass;
```

Older Kine binaries can use the database with the index installed. To remove
the index, restore the previous migration setting on every instance, then run
`DROP INDEX CONCURRENTLY IF EXISTS kine_compaction_candidate_index` in autocommit mode.

## PostgreSQL benchmarks

The benchmark compares watch polling, range counts, single-key reads, and
conditional appends on the same 25,000 keys and 150,000 revisions. It uses a
temporary table and rolls back its transaction on exit.

```sh
KINE_TEST_POSTGRES_DSN="$DATABASE_URL" go test ./pkg/drivers/pgsql \
  -bench BenchmarkPostgresRevisionReads -benchtime=5x
```
