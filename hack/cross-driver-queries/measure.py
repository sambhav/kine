"""Compare #858 baseline reads with #857 query shapes on an isolated Kine schema.
SQL is expanded from generic.go at d2a74cb and pgsql.go at 2482373.
The candidate count uses the equivalent CASE aggregate on every engine.
"""
import argparse
import json
import os
import sqlite3
import statistics
import time
from pathlib import Path

HERE = Path(__file__).parent
QUERIES = json.loads((HERE / "queries.json").read_text())
SCHEMAS = json.loads((HERE / "schemas.json").read_text())
KEYS = 8000

def connect(engine):
    if engine == "sqlite":
        return sqlite3.connect(":memory:")
    if engine in ("mysql", "mariadb"):
        import pymysql
        return pymysql.connect(host="127.0.0.1", port=33306, user="root",
                               password=os.environ["BENCH_PASSWORD"], database="bench")
    import psycopg2
    if engine == "cockroach":
        return psycopg2.connect(host="127.0.0.1", port=26257, user="root", dbname="defaultdb", sslmode="disable")
    return psycopg2.connect(host="127.0.0.1", port=55432, user="postgres",
                            password=os.environ["BENCH_PASSWORD"], dbname="postgres")

def fixture():
    rows = [(1, "compact_rev_key", 1, 0, 0, 1, 0, b"", None)]
    latest = {}
    for version in range(4):
        for i in range(KEYS):
            key = f"/k/{i:05}"
            previous, was_deleted, origin = latest.get(key, (0, False, 0))
            if was_deleted and i % 2 == 0:
                continue
            deleted = (version == 2 and i % 7 == 0) or (version == 3 and i % 9 == 0 and not was_deleted)
            created = previous == 0 or was_deleted
            revision = len(rows) + 1
            payload = bytes([65 + version]) * 256
            old = None if created else bytes([64 + version]) * 256
            rows.append((revision, key, int(created), int(deleted), 0 if created else origin,
                         previous, 0, None if deleted else payload, old))
            latest[key] = (revision, deleted, revision if created else origin)
    return rows

def cases():
    return {
        "watchNearHead": [(31409,)],
        "watchCaughtUp": [(31429,)],
        "watchRangeSparse": [("/k/00100", "/k/00115", 19000)],
        "countSmall": [("/k/00100", "/k/00115", False)],
        "watch": [(0,), (19000,), (100000,)],
        "watchRange": [("/k/00000", "/k/08000", 0), ("/k/00100", "/k/00115", 19000), ("/none", "/nope", 0)],
        "watchKey": [("/k/00001", 0), ("/k/00005", 19000), ("/missing", 0)],
        "get": [(key, deleted) for key in ("/k/00001", "/k/00000", "/k/00007", "/missing") for deleted in (False, True)],
        "hget": [(key, revision, deleted) for key in ("/k/00001", "/k/00007", "/missing")
                 for revision in (12000, 1, 17000, 100000) for deleted in (False, True)],
        "count": [(lo, hi, deleted) for lo, hi in (("/k/00000", "/k/08000"), ("/k/00005", "/k/00010"), ("/none", "/nope"))
                  for deleted in (False, True)],
        "hcount": [(lo, hi, revision, deleted) for lo, hi in (("/k/00000", "/k/08000"), ("/none", "/nope"))
                   for revision in (17000, 1, 100000) for deleted in (False, True)],
    }

def measure(engine, db):
    cur = db.cursor()
    version_sql = "select sqlite_version()" if engine == "sqlite" else "select version()"
    cur.execute(version_sql)
    version = cur.fetchone()[0]
    family = {"mariadb": "mysql", "cockroach": "postgres"}.get(engine, engine)
    for stmt in SCHEMAS[family]:
        if engine == "cockroach":
            stmt = stmt.replace(' COLLATE "C"', '')
        cur.execute(stmt)
    rows = fixture()
    symbol = "?" if engine == "sqlite" else "%s"
    # Explicit IDs keep historical snapshots and gaps identical on all engines.
    for start in range(0, len(rows), 200):
        batch = rows[start:start+200]
        values = ",".join(["(" + ",".join([symbol] * 9) + ")"] * len(batch))
        cur.execute("INSERT INTO kine (id,name,created,deleted,create_revision,prev_revision,lease,value,old_value) VALUES " + values,
                    tuple(value for row in batch for value in row))
    db.commit()
    if family == "mysql":
        cur.execute("ANALYZE TABLE kine")
        cur.fetchall()
    elif engine == "cockroach":
        cur.execute("CREATE STATISTICS bench_stats FROM kine")
    else:
        cur.execute("ANALYZE kine")
    db.commit()
    summary = []
    for name, inputs in cases().items():
        pair = [sql.replace("?", symbol) for sql in QUERIES[name]]
        def read(sql, params):
            cur.execute(sql, params)
            return cur.fetchall()
        for params in inputs:
            if read(pair[0], params) != read(pair[1], params):
                raise ValueError(f"{engine} {name} results differ for {params}")
        times = [[], []]
        repeats = 15 if name in ("get", "hget", "watchKey") else 1
        for i in range(9):
            for idx in ([1, 0] if i % 2 else [0, 1]):
                begin = time.perf_counter()
                for _ in range(repeats):
                    read(pair[idx], inputs[0])
                times[idx].append((time.perf_counter() - begin) * 1000 / repeats)
        med = [round(statistics.median(t), 4) for t in times]
        record = {"query": name, "baseline_ms": med[0], "candidate_ms": med[1], "cases": len(inputs)}
        print("MEASUREMENT", engine, json.dumps(record), flush=True)
        summary.append(record)
    result = {"engine": engine, "version": version, "rows": len(rows), "keys": KEYS, "measurements": summary}
    print("RESULT", json.dumps(result), flush=True)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            print(f"### {engine} — {len(rows)} rows\n\n{version}\n", file=f)
            print("| Query | Baseline ms | Candidate ms |\n|---|---:|---:|", file=f)
            for r in summary:
                print(f"| {r['query']} | {r['baseline_ms']} | {r['candidate_ms']} |", file=f)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("engine", choices=("sqlite","postgres","mysql","mariadb","cockroach"))
    engine = parser.parse_args().engine
    for attempt in range(60):
        try:
            db = connect(engine)
            break
        except Exception:
            if attempt == 59:
                raise
            time.sleep(2)
    try:
        measure(engine, db)
        from schema_writes import compare_writes_and_indexes
        compare_writes_and_indexes(db, engine, QUERIES)
    finally:
        db.close()
