package pgsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	_ "embed"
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
	"github.com/k3s-io/kine/pkg/query"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/tls"
	"github.com/k3s-io/kine/pkg/util"
	"github.com/sirupsen/logrus"
)

const (
	defaultDSN = "postgres://postgres:postgres@localhost/"

	// The newest row supplies both the compare revision and the previous value.
	// The unique (name, prev_revision) index still arbitrates concurrent writers.
	insertReturningSQL = `
		WITH op AS (SELECT CAST(? AS INTEGER) AS bits, CAST(? AS BIGINT) AS previous_id)
		INSERT INTO kine(name, created, deleted, create_revision, prev_revision, lease, value, old_value)
		SELECT ?, ?, ?,
			CASE WHEN latest.deleted = 0 THEN COALESCE(NULLIF(latest.create_revision, 0), op.previous_id) ELSE 0 END,
			?, ?, ?, CASE WHEN latest.deleted = 0 THEN latest.value END
		FROM op LEFT JOIN (
			SELECT id, deleted, create_revision, value FROM kine WHERE name = ? ORDER BY id DESC LIMIT 1
		) AS latest ON TRUE
		WHERE COALESCE(latest.id, 0) = ?
		  AND CASE WHEN COALESCE(latest.deleted, 1) = 1 THEN op.bits = 2 ELSE op.bits < 2 END
		ON CONFLICT DO NOTHING RETURNING id`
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
 				value bytea,
 				old_value bytea
 			);`,

		`CREATE INDEX IF NOT EXISTS kine_name_index ON kine (name)`,
		`CREATE INDEX IF NOT EXISTS kine_name_id_index ON kine (name,id)`,
		`CREATE INDEX IF NOT EXISTS kine_id_deleted_index ON kine (id,deleted)`,
		`CREATE INDEX IF NOT EXISTS kine_prev_revision_index ON kine (prev_revision)`,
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

	tableMigrations = []string{
		`ALTER TABLE kine ALTER COLUMN id SET DATA TYPE BIGINT, ALTER COLUMN create_revision SET DATA TYPE BIGINT, ALTER COLUMN prev_revision SET DATA TYPE BIGINT; ALTER SEQUENCE kine_id_seq AS BIGINT`,
		// It is important to set the collation to "C" to ensure that LIKE and COMPARISON
		// queries use the index.
		`ALTER TABLE kine ALTER COLUMN name SET DATA TYPE TEXT COLLATE "C" USING name::TEXT COLLATE "C"`,
	}
	createDB = `CREATE DATABASE "%s";`
)

//go:embed migrations/003_compaction_index.sql
var compactIndexSQL string

// Apply the tombstone filter after selecting the newest row so a delete
// cannot expose an older value. The left join also carries revisions on a miss.
func singleKeySQL(columns, revisionFilter string) string {
	return fmt.Sprintf(`
		SELECT rev.*, kv.*
		FROM (SELECT (%s) AS current_rev, (%s) AS compact_rev) AS rev
		LEFT JOIN (
			SELECT %s FROM kine WHERE name = ? %s ORDER BY id DESC LIMIT 1
		) AS kv ON kv.deleted = 0 OR ?`, generic.CurrentRevSQL, generic.CompactRevSQL, columns, revisionFilter)
}

// Scan in revision order so PostgreSQL can stop at the batch limit. The left
// join returns the current and compact revisions even when no events match.
func afterSQL(predicate string) string {
	return fmt.Sprintf(`
		SELECT rev.*, events.*
		FROM (SELECT (%s) AS current_rev, (%s) AS compact_rev) AS rev
		LEFT JOIN (
			SELECT %s FROM kine WHERE %s ORDER BY id %s
		) AS events ON TRUE
		ORDER BY events.id`, generic.CurrentRevSQL, generic.CompactRevSQL, generic.WithOldVal, predicate, query.LimitToken)
}

// A key is live at the requested revision if its newest row is also its
// newest live row. Both maxima can be computed in one pass over the range.
func countSQL(where string, historical bool) string {
	revisions := "(" + generic.CurrentRevSQL + ")"
	if historical {
		revisions += ", (" + generic.CompactRevSQL + ")"
	}
	return fmt.Sprintf(`
		SELECT %s, COUNT(*)
		FROM (
			SELECT name FROM kine %s GROUP BY name
			HAVING MAX(id) = MAX(id) FILTER (WHERE deleted = 0) OR ?
		) AS keys`, revisions, where)
}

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
	var version string
	// Preserve the PostgreSQL default if the server does not report a version.
	_ = dialect.DB.QueryRowContext(ctx, "SELECT version()").Scan(&version)
	postgres := !strings.Contains(strings.ToLower(version), "cockroachdb")
	if postgres {
		dialect.GetSingleSQL = query.New(singleKeySQL(generic.Columns, ""), opts, "GetSingle")
		dialect.GetSingleValSQL = query.New(singleKeySQL(generic.WithVal, ""), opts, "GetSingleVal")
		dialect.ListRevisionStartSQL = query.New(singleKeySQL(generic.Columns, "AND id <= ?"), opts, "ListRevisionStart")
		dialect.ListRevisionStartValSQL = query.New(singleKeySQL(generic.WithVal, "AND id <= ?"), opts, "ListRevisionStartVal")
		dialect.InsertReturningSQL = query.New(insertReturningSQL, opts, "InsertReturning")
		dialect.AfterAllOldValSQL = query.New(afterSQL("id > ?"), opts, "AfterAllOldVal")
		dialect.AfterSingleOldValSQL = query.New(afterSQL("name = ? AND id > ?"), opts, "AfterSingleOldVal")
		dialect.AfterOldValSQL = query.New(afterSQL("name >= ? AND name < ? AND id > ?"), opts, "AfterOldVal")
		const keyRange = "WHERE name >= ? AND name < ?"
		dialect.CountAllCurrentSQL = query.New(countSQL("", false), opts, "CountAllCurrent")
		dialect.CountCurrentSQL = query.New(countSQL(keyRange, false), opts, "CountCurrent")
		dialect.CountAllRevisionSQL = query.New(countSQL("WHERE id <= ?", true), opts, "CountAllRevision")
		dialect.CountRevisionSQL = query.New(countSQL(keyRange+" AND id <= ?", true), opts, "CountRevision")
	}
	if err := setup(ctx, dialect.DB, postgres); err != nil {
		return false, nil, err
	}

	log := sqllog.New(dialect, wg, cfg)
	backend := logstructured.New(log)
	if postgres {
		return true, &postgresBackend{LogStructured: backend, log: log}, nil
	}
	return true, backend, nil
}

func setup(ctx context.Context, db *sql.DB, postgres bool) error {
	logrus.Infof("Configuring database table schema and indexes, this may take a moment...")
	schemaVersion, _ := strconv.ParseUint(os.Getenv("KINE_SCHEMA_MIGRATION"), 10, 64)
	for attempt := 1; ; attempt++ {
		err := setupSchema(ctx, db, postgres, schemaVersion)
		if err == nil {
			logrus.Infof("Database tables and indexes are up to date")
			return nil
		}
		if !postgres || attempt >= 5 || !retrySchemaSetup(err) {
			return err
		}
		logrus.Warnf("Retrying concurrent database schema setup: %v", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
}

func retrySchemaSetup(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	// A replica running startup DDL can hold a snapshot needed by a
	// concurrent index build while waiting to lock the same table.
	if pgErr.Code == pgerrcode.DeadlockDetected {
		return true
	}
	// Concurrent CREATE IF NOT EXISTS can report that the relation appeared
	// during creation, or collide while inserting its first catalog records.
	if pgErr.Code == pgerrcode.DuplicateTable {
		return true
	}
	return pgErr.Code == pgerrcode.UniqueViolation && pgErr.SchemaName == "pg_catalog" &&
		(pgErr.ConstraintName == "pg_type_typname_nsp_index" || pgErr.ConstraintName == "pg_class_relname_nsp_index")
}

func setupSchema(ctx context.Context, db *sql.DB, postgres bool, schemaVersion uint64) error {
	for _, stmt := range schema {
		if !postgres {
			stmt = strings.ReplaceAll(stmt, ` COLLATE "C"`, "")
		}
		logrus.Tracef("SETUP EXEC : %v", query.Strip(stmt))
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}

	// Apply requested upgrades to older table layouts.
	migrations := tableMigrations
	if postgres && schemaVersion >= 3 {
		// Replaying the older ALTERs on an up-to-date table takes an exclusive
		// lock before the concurrent index build can even start.
		var currentLayout bool
		if err := db.QueryRowContext(ctx, `
			SELECT COUNT(*) FILTER (WHERE attname IN ('id', 'create_revision', 'prev_revision')
				AND atttypid = 'bigint'::regtype) = 3
			AND COUNT(*) FILTER (WHERE attname = 'name' AND atttypid = 'text'::regtype
				AND attcollation = 'pg_catalog."C"'::regcollation) = 1
			AND EXISTS (SELECT FROM pg_sequence WHERE seqrelid = pg_get_serial_sequence('kine', 'id')::regclass
				AND seqtypid = 'bigint'::regtype)
			FROM pg_attribute WHERE attrelid = 'kine'::regclass`).Scan(&currentLayout); err != nil {
			return err
		}
		if currentLayout {
			migrations = nil
		}
	}
	for i, stmt := range migrations {
		if uint64(i) >= schemaVersion {
			break
		}
		if !postgres {
			stmt = strings.ReplaceAll(stmt, ` COLLATE "C"`, "")
		}
		if stmt == "" {
			continue
		}
		logrus.Tracef("SETUP EXEC MIGRATION %d: %v", i, query.Strip(stmt))
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	// This index trades write overhead for cheaper compaction of create-heavy
	// ranges. It is opt-in on both new and existing PostgreSQL databases.
	if postgres && schemaVersion >= 3 {
		if err := ensureCompactIndex(ctx, db); err != nil {
			return fmt.Errorf("create compaction index: %w", err)
		}
	}

	return nil
}

func ensureCompactIndex(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, compactIndexSQL); err != nil {
		return err
	}
	// IF NOT EXISTS also matches an invalid index left by a cancelled build.
	var valid bool
	var namespace string
	if err := db.QueryRowContext(ctx, `SELECT i.indisvalid, n.nspname FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE i.indrelid = 'kine'::regclass AND c.relname = 'kine_compaction_candidate_index'`).Scan(&valid, &namespace); err != nil {
		return err
	}
	if !valid {
		index := pgx.Identifier{namespace, "kine_compaction_candidate_index"}
		_, err := db.ExecContext(ctx, "REINDEX INDEX CONCURRENTLY "+index.Sanitize())
		return err
	}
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
