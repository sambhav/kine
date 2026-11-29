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
