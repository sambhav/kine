## Endpoint Format

```
postgres://username:password@hostname:port/database-name
```

If you only supply `postgres://` as the endpoint, kine will attempt to do the following:
* Connect to localhost using `postgres` as the username and password
* Create a database named `kubernetes`

## Schema Migrations

New databases are always created with the latest schema. Existing databases are not changed unless the
`KINE_SCHEMA_MIGRATION` environment variable is set, in which case migrations up to and including the given
number are applied each time kine starts. All migrations are safe to apply more than once.

| Migration | Change |
|-----------|--------|
| 1 | Widen the `id`, `create_revision` and `prev_revision` columns to `BIGINT`. |
| 2 | Change the `name` column to `TEXT COLLATE "C"`. |
| 3 | Drop the `kine_name_index`, `kine_name_id_index` and `kine_prev_revision_index` indexes. |
| 4 | Compress the `value` and `old_value` columns with lz4 instead of pglz. |

Migrations 3 and 4 reduce the cost of writes, and do not rewrite the table:

* The indexes dropped by migration 3 are not needed by any query, but had to be updated by every insert.
  Dropping them briefly takes an exclusive lock on the table. Releases of kine that predate this migration
  work without these indexes, but create them again when they start; in a cluster with servers running
  different releases, apply this migration once all servers have been upgraded.
* Migration 4 only changes how new rows are stored; existing rows are not rewritten and remain readable by
  all releases. It is skipped if the server does not support lz4 compression, which requires PostgreSQL 14
  or newer built with lz4.

Migrations are not supported on CockroachDB.

## Connection Pool

Each write uses one connection for a single round trip to the server, so a small number of connections can
serve a large number of concurrent clients. By default kine keeps up to 20 idle connections, and does not
limit the number of open connections. When there are more concurrent requests than idle connections, the
connections above the idle limit are closed after use and opened again for later requests, which is far more
expensive than waiting for a connection to become free.

If kine serves more than a few dozen concurrent requests, limit the number of open connections with
`--datastore-max-open-connections`, or raise `--datastore-max-idle-connections` to match the expected
concurrency. A limit of about 4-8 connections per database server CPU core is a reasonable starting point.
