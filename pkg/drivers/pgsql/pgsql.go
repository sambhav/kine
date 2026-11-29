package pgsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/k3s-io/kine/pkg/dialer"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/generic"
	"github.com/k3s-io/kine/pkg/logstructured"
	"github.com/k3s-io/kine/pkg/logstructured/sqllog"
	"github.com/k3s-io/kine/pkg/metrics"
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/tls"
	"github.com/k3s-io/kine/pkg/util"
	"github.com/sirupsen/logrus"
)

const (
	defaultDSN = "postgres://postgres:postgres@localhost/"
)

var (
	schema = []string{
		`CREATE TABLE IF NOT EXISTS kine
 			(
				id BIGSERIAL PRIMARY KEY,
				name text COLLATE "C",
				created INTEGER,
				deleted INTEGER,
				create_revision BIGINT,
				prev_revision BIGINT,
 				lease INTEGER,
 				value bytea COMPRESSION lz4,
 				old_value bytea COMPRESSION lz4
 			);`,

		`CREATE INDEX IF NOT EXISTS kine_id_deleted_index ON kine (id,deleted)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS kine_name_prev_revision_uindex ON kine (name, prev_revision)`,
		`CREATE INDEX IF NOT EXISTS kine_list_query_index on kine(name, id DESC, deleted)`,
	}

	listFmt = `
		WITH
		ikv AS (%s),
		ckv AS (SELECT * FROM (%s) AS current_rev, (%s) AS compact_rev),
		mkv AS (SELECT %s FROM kine INNER JOIN ikv USING (id) WHERE (ikv_deleted = 0 OR ?) ORDER BY ikv_name ASC %s),
		fkv AS (SELECT * FROM mkv UNION ALL SELECT %s WHERE NOT EXISTS (SELECT * FROM mkv))
		SELECT * from ckv, fkv ORDER BY name ASC
		`
	// use a subquery to extract `name, id DESC, deleted` so that the postgres
	// query planner will make use of kine_list_query_index; by default the `MAX(id)`
	// plans as a separate group aggregate which will not use the index.
	distinctNameSQL = `
		SELECT DISTINCT ON (name) name AS ikv_name, id, deleted AS ikv_deleted
		FROM kine
		WHERE name >= ? AND name < ? %s
		ORDER BY ikv_name ASC, id DESC`

	listSQL    = fmt.Sprintf(listFmt, distinctNameSQL, generic.CurrentRevSQL, generic.CompactRevSQL, generic.Columns, query.LimitToken, generic.Nulls(generic.Columns))
	listValSQL = fmt.Sprintf(listFmt, distinctNameSQL, generic.CurrentRevSQL, generic.CompactRevSQL, generic.WithVal, query.LimitToken, generic.Nulls(generic.WithVal))

	// A key exists if its latest revision is not a delete, which is the case if the
	// highest revision of the key is also its highest non-deleted revision. This
	// requires only a single pass over the revisions of the keys being counted,
	// instead of joining each key's latest revision back to the table to check if it
	// was deleted. The pass can be satisfied entirely from kine_list_query_index.
	countFmt = `
		SELECT %s, COUNT(*)
		FROM (
			SELECT 1 FROM kine %s
			GROUP BY name
			HAVING (MAX(id) = MAX(id) FILTER (WHERE deleted = 0) OR ?)
		) AS ckv`
	countRevs        = fmt.Sprintf("(%s)", generic.CurrentRevSQL)
	countCompactRevs = fmt.Sprintf("(%s), (%s)", generic.CurrentRevSQL, generic.CompactRevSQL)

	schemaMigrations = []string{
		`ALTER TABLE kine ALTER COLUMN id SET DATA TYPE BIGINT, ALTER COLUMN create_revision SET DATA TYPE BIGINT, ALTER COLUMN prev_revision SET DATA TYPE BIGINT; ALTER SEQUENCE kine_id_seq AS BIGINT`,
		// It is important to set the collation to "C" to ensure that LIKE and COMPARISON
		// queries use the index.
		`ALTER TABLE kine ALTER COLUMN name SET DATA TYPE TEXT COLLATE "C" USING name::TEXT COLLATE "C"`,
		// These indexes are redundant, and only add to the cost of every insert. Lookups by
		// name, or by name and id, are served by kine_list_query_index, and nothing looks
		// up rows by prev_revision alone. Releases that still create these indexes do not
		// require them, but will create them again if started after they are dropped.
		`DROP INDEX IF EXISTS kine_name_index, kine_name_id_index, kine_prev_revision_index`,
		// Values that are too large to store inline are compressed twice by every update;
		// once as the new value, and again as the old value of the next revision. lz4 is
		// several times cheaper than the default pglz. This only changes how new rows are
		// stored; rows that are already compressed remain readable.
		`ALTER TABLE kine ALTER COLUMN value SET COMPRESSION lz4, ALTER COLUMN old_value SET COMPRESSION lz4`,
	}
	compression = ` COMPRESSION lz4`
	createDB    = `CREATE DATABASE "%s";`

	// insertConflict limits the conflicts ignored by an insert to the ones that indicate
	// that the key has been modified by someone else. A conflict on the primary key means
	// that the poll loop filled the revision that was reserved for this row before the row
	// was written; this must be raised as an error so that the insert can be retried.
	insertConflict = `ON CONFLICT (name, prev_revision) DO NOTHING`
	insertBegin    = `BEGIN ISOLATION LEVEL READ COMMITTED`
	insertCommit   = `COMMIT`
)

func New(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (bool, server.Backend, error) {
	config, err := prepareConfig(cfg.DataSourceName, cfg.BackendTLSConfig)
	if err != nil {
		return false, nil, err
	}

	connector := stdlib.GetConnector(*config)
	if err := createDBIfNotExist(ctx, config, connector); err != nil {
		return false, nil, err
	}

	opts := query.Options{
		ParamCharacter: "$",
		Numbered:       true,
		IntegerType:    "INTEGER",
		ConflictPost:   "ON CONFLICT DO NOTHING",
	}
	dialect, err := generic.OpenDB(ctx, wg, "pgx", connector, cfg.ConnectionPoolConfig, opts, cfg.MetricsRegisterer)
	if err != nil {
		return false, nil, err
	}

	dialect.GetSizeSQL = query.New(`SELECT pg_total_relation_size('kine')`, opts, "GetSize")
	dialect.CompactSQL = query.New(`
		DELETE FROM kine AS kv
		USING	(
			SELECT kp.prev_revision AS id
			FROM kine AS kp
			WHERE
				kp.name != 'compact_rev_key' AND
				kp.prev_revision != 0 AND
				kp.id > $1 AND
				kp.id <= $2
			UNION ALL
			SELECT kd.id AS id
			FROM kine AS kd
			WHERE
				kd.deleted != 0 AND
				kd.id > $3 AND
				kd.id <= $4
		) AS ks
		WHERE kv.id = ks.id`, opts, "Compact")
	// Push the row limit into the key selection; see listFmt.
	dialect.ListCurrentSQL = query.New(fmt.Sprintf(listSQL, ""), opts, "ListCurrent")
	dialect.ListCurrentValSQL = query.New(fmt.Sprintf(listValSQL, ""), opts, "ListCurrentVal")
	dialect.GetRevisionAfterSQL = query.New(fmt.Sprintf(listSQL, "AND id <= ?"), opts, "GetRevisionAfter")
	dialect.GetRevisionAfterValSQL = query.New(fmt.Sprintf(listValSQL, "AND id <= ?"), opts, "GetRevisionAfterVal")
	dialect.CountCurrentSQL = query.New(fmt.Sprintf(countFmt, countRevs, "WHERE name >= ? AND name < ?"), opts, "CountCurrent")
	dialect.CountAllCurrentSQL = query.New(fmt.Sprintf(countFmt, countRevs, ""), opts, "CountAllCurrent")
	dialect.CountRevisionSQL = query.New(fmt.Sprintf(countFmt, countCompactRevs, "WHERE name >= ? AND name < ? AND id <= ?"), opts, "CountRevision")
	dialect.CountAllRevisionSQL = query.New(fmt.Sprintf(countFmt, countCompactRevs, "WHERE id <= ?"), opts, "CountAllRevision")
	dialect.InsertSQL = query.New(fmt.Sprintf(generic.InsertFmt, opts.ConflictPre, opts.IntegerType, insertConflict), opts, "Insert")
	dialect.InsertReturningSQL = dialect.InsertSQL.Appendf("RETURNING id")
	dialect.InsertFunc = insertFunc(dialect)
	dialect.FillRetryDuration = time.Millisecond + 5
	dialect.InsertRetry = func(err error) bool {
		if err, ok := err.(*pgconn.PgError); ok && err.Code == pgerrcode.UniqueViolation && err.ConstraintName == "kine_pkey" {
			return true
		}
		return false
	}
	dialect.TranslateErr = func(err error) error {
		if err, ok := err.(*pgconn.PgError); ok && err.Code == pgerrcode.UniqueViolation {
			return server.ErrKeyExists
		}
		return err
	}
	dialect.ErrCode = func(err error) string {
		if err == nil {
			return ""
		}
		if err, ok := err.(*pgconn.PgError); ok {
			return err.Code
		}
		return err.Error()
	}
	dialect.TranslateStartKeyFunc = func(startKey string) string {
		// replace trailing null with 0x1a (substitute) as postgres does not allow null byte in UTF8 strings
		if s, ok := strings.CutSuffix(startKey, "\x00"); ok {
			return s + "\x1a"
		}
		return startKey
	}
	if err := setup(dialect.DB); err != nil {
		return false, nil, err
	}

	return true, logstructured.New(sqllog.New(dialect, wg, cfg)), nil
}

// insertFunc returns a function that runs an insert within its own read-committed
// transaction. The statements that begin and commit the transaction are sent to the
// server along with the insert, so that the whole transaction takes a single network
// round trip, and the connection is not held idle in a transaction between statements.
func insertFunc(d *generic.Generic) generic.InsertFunc {
	return func(ctx context.Context, insert *query.Named, args ...any) (id int64, err error) {
		filled := insert.Fill(args)
		logrus.Tracef("TX QUERY ROW: %s", filled)
		startTime := time.Now()
		defer func() {
			metrics.ObserveSQL(startTime, d.ErrCode(err), 0, filled)
		}()

		conn, err := d.DB.Conn(ctx)
		if err != nil {
			return 0, err
		}
		defer conn.Close()

		inserted := false
		err = conn.Raw(func(driverConn any) error {
			stdConn, ok := driverConn.(*stdlib.Conn)
			if !ok {
				return fmt.Errorf("unsupported driver connection type %T", driverConn)
			}
			pgxConn := stdConn.Conn()

			batch := &pgx.Batch{}
			batch.Queue(insertBegin)
			batch.Queue(insert.Query, args...).QueryRow(func(row pgx.Row) error {
				if err := row.Scan(&id); err != nil {
					if errors.Is(err, pgx.ErrNoRows) {
						return nil
					}
					return err
				}
				inserted = true
				return nil
			})
			batch.Queue(insertCommit)
			err := pgxConn.SendBatch(ctx, batch).Close()

			// The server skips the rest of the batch when a statement fails, which leaves
			// the transaction open. It must be ended before the connection is reused.
			if !pgxConn.IsClosed() && pgxConn.PgConn().TxStatus() != 'I' {
				if _, rerr := pgxConn.Exec(ctx, "ROLLBACK"); rerr != nil {
					pgxConn.Close(ctx)
					err = errors.Join(err, rerr)
				}
			}
			return err
		})
		if err != nil {
			return 0, err
		}
		if !inserted {
			return 0, sql.ErrNoRows
		}
		return id, nil
	}
}

func setup(db *sql.DB) error {
	logrus.Infof("Configuring database table schema and indexes, this may take a moment...")
	var version string
	collationSupported := true
	if err := db.QueryRow("select version()").Scan(&version); err == nil && strings.Contains(strings.ToLower(version), "cockroachdb") {
		// CockroadDB does not seem to support "C" as a collation
		// It looks like it's using golang.org/x/text/language and ends up calling something like v, err := language.Parse("C")
		// which parses it as a BCP47 language tag instead of a collation.
		collationSupported = false
	}

	// Column compression is configurable as of PostgreSQL 14, but lz4 is only available
	// if the server was built with support for it.
	var compressionSupported bool
	if err := db.QueryRow(`SELECT 'lz4' = ANY(enumvals) FROM pg_settings WHERE name = 'default_toast_compression'`).Scan(&compressionSupported); err != nil {
		compressionSupported = false
	}

	for _, stmt := range schema {
		if !collationSupported {
			stmt = strings.ReplaceAll(stmt, ` COLLATE "C"`, "")
		}
		if !compressionSupported {
			stmt = strings.ReplaceAll(stmt, compression, "")
		}
		logrus.Tracef("SETUP EXEC : %v", query.Strip(stmt))
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}

	// Run enabled schama migrations.
	// Note that the schema created by the `schema` var is always the latest revision;
	// migrations should handle deltas between prior schema versions.
	schemaVersion, _ := strconv.ParseUint(os.Getenv("KINE_SCHEMA_MIGRATION"), 10, 64)
	for i, stmt := range schemaMigrations {
		if i >= int(schemaVersion) {
			break
		}
		if !collationSupported {
			stmt = strings.ReplaceAll(stmt, ` COLLATE "C"`, "")
		}
		if !compressionSupported && strings.Contains(stmt, compression) {
			logrus.Infof("Skipping schema migration %d: lz4 compression is not supported by the database server", i+1)
			continue
		}
		if stmt == "" {
			continue
		}
		logrus.Tracef("SETUP EXEC MIGRATION %d: %v", i, query.Strip(stmt))
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}

	logrus.Infof("Database tables and indexes are up to date")
	return nil
}

func createDBIfNotExist(ctx context.Context, config *pgx.ConnConfig, connector driver.Connector) error {
	createConfig := config.Copy()
	createConfig.Database = "postgres"
	connector = stdlib.GetConnector(*createConfig)
	conn, err := connector.Connect(ctx)
	if err != nil {
		logrus.Warnf("failed to ensure existence of database %s: unable to connect to default postgres database: %v", createConfig.Database, err)
		return nil
	}
	conn.Close()

	db := sql.OpenDB(connector)
	defer db.Close()

	var exists bool
	err = db.QueryRow("SELECT 1 FROM pg_database WHERE datname = $1", config.Database).Scan(&exists)
	if err != nil && err != sql.ErrNoRows {
		logrus.Warnf("failed to check existence of database %s, going to attempt create: %v", config.Database, err)
	}

	if !exists {
		stmt := fmt.Sprintf(createDB, config.Database)
		logrus.Tracef("SETUP EXEC : %v", query.Strip(stmt))
		if _, err = db.Exec(stmt); err != nil {
			logrus.Warnf("failed to create database %s: %v", config.Database, err)
		} else {
			logrus.Tracef("created database: %s", config.Database)
		}
	}
	return nil
}

func prepareConfig(dataSourceName string, tlsInfo tls.Config) (*pgx.ConnConfig, error) {
	if len(dataSourceName) == 0 {
		dataSourceName = defaultDSN
	} else {
		dataSourceName = "postgres://" + dataSourceName
	}
	u, err := util.ParseURL(dataSourceName)
	if err != nil {
		return nil, err
	}
	if len(u.Path) == 0 || u.Path == "/" {
		u.Path = "/kubernetes"
	}

	// makes quoting database and schema reference the same unquoted identifier
	// See: https://www.postgresql.org/docs/12/sql-syntax-lexical.html#:~:text=unquoted%20names%20are%20always%20folded%20to%20lower%20case
	u.Path = strings.ToLower(u.Path)

	queryMap, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, err
	}
	// set up tls dsn
	params := url.Values{}
	sslmode := ""
	if _, ok := queryMap["sslcert"]; tlsInfo.CertFile != "" && !ok {
		params.Add("sslcert", tlsInfo.CertFile)
		sslmode = "verify-full"
	}
	if _, ok := queryMap["sslkey"]; tlsInfo.KeyFile != "" && !ok {
		params.Add("sslkey", tlsInfo.KeyFile)
		sslmode = "verify-full"
	}
	if _, ok := queryMap["sslrootcert"]; tlsInfo.CAFile != "" && !ok {
		params.Add("sslrootcert", tlsInfo.CAFile)
		sslmode = "verify-full"
	}
	if _, ok := queryMap["sslmode"]; !ok && sslmode != "" {
		params.Add("sslmode", sslmode)
	}
	for k, v := range queryMap {
		params.Add(k, v[0])
	}
	u.RawQuery = params.Encode()
	config, err := pgx.ParseConfig(u.String())
	if err != nil {
		return nil, err
	}
	config.DialFunc = dialer.CachingDialer.DialContext
	return config, nil
}

func init() {
	drivers.Register("postgres", New)
	drivers.Register("postgresql", New)
}
