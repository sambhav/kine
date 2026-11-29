## Endpoint Format

```
postgres://username:password@hostname:port/database-name
```

If you only supply `postgres://` as the endpoint, kine will attempt to do the following:
* Connect to localhost using `postgres` as the username and password
* Create a database named `kubernetes`

## Benchmarking reads

The benchmark measures shared watch polling and compares the generic and PostgreSQL range counts on 25,000
keys and 150,000 revisions. It uses a temporary table and rolls back its
transaction on exit.

```sh
KINE_TEST_POSTGRES_DSN="$DATABASE_URL" go test ./pkg/drivers/pgsql \
  -run TestPostgresRevisionReads -bench BenchmarkPostgresRevisionReads -benchtime=5x
```
