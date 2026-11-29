## Endpoint Format

```
postgres://username:password@hostname:port/database-name
```

If you only supply `postgres://` as the endpoint, kine will attempt to do the following:
* Connect to localhost using `postgres` as the username and password
* Create a database named `kubernetes`

## Connection Pool

Each write uses one connection for a single round trip to the server, so a small number of connections can
serve a large number of concurrent clients. By default kine keeps up to 20 idle connections, and does not
limit the number of open connections. When there are more concurrent requests than idle connections, the
connections above the idle limit are closed after use and opened again for later requests, which is far more
expensive than waiting for a connection to become free.

If kine serves more than a few dozen concurrent requests, limit the number of open connections with
`--datastore-max-open-connections`, or raise `--datastore-max-idle-connections` to match the expected
concurrency. A limit of about 4-8 connections per database server CPU core is a reasonable starting point.
