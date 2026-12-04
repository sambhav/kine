#!/usr/bin/env bash
set -euo pipefail
export PGPASSWORD=postgres PGHOST=127.0.0.1 PGUSER=postgres
base=bedbed5a6d4ceefeb749d11554db991c116bdac3
candidate=c66ff8b406df069c806c367682191b9c5d398e7d
dir=$(mktemp -d)
git worktree add --detach "$dir/base" "$base"
git worktree add --detach "$dir/candidate" "$candidate"
(cd "$dir/base"; go build -o "$dir/base-kine" .)
(cd "$dir/candidate"; go build -o "$dir/candidate-kine" .)
mkdir -p "$dir/base/benchmarks/pg-index"
cp benchmarks/pg-index/main.go "$dir/base/benchmarks/pg-index/"
(cd "$dir/base"; go build -o "$dir/bench" ./benchmarks/pg-index)
mkdir -p results
psql -X -d postgres -c 'SELECT version(); SHOW fsync; SHOW synchronous_commit; SHOW full_page_writes;'
for round in 1 2 3 4 5; do
  order="base candidate"; if (( round % 2 == 0 )); then order="candidate base"; fi
  for variant in $order; do
    db="bench_${variant}_${round}"
    createdb "$db"
    "$dir/$variant-kine" --endpoint "postgres://postgres:postgres@127.0.0.1:5432/$db?sslmode=disable" --listen-address 127.0.0.1:2379 --metrics-bind-address 0 >"results/$db.kine.log" 2>&1 &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true' EXIT
    "$dir/bench" ready
    count=$(psql -XAt -d "$db" -c "SELECT count(*) FROM pg_indexes WHERE tablename='kine'")
    expected=7; if [[ "$variant" == candidate ]]; then expected=4; fi
    test "$count" = "$expected"
    psql -X -d "$db" -c 'CHECKPOINT'
    start=$(psql -XAt -d "$db" -c 'SELECT pg_current_wal_insert_lsn()')
    "$dir/bench" | tee "results/$db.metrics" || { cat "results/$db.kine.log"; exit 1; }
    target=$(awk '/^COMPACT_TARGET / {print $2}' "results/$db.metrics")
    actual=$(psql -XAt -d "$db" -c "SELECT COALESCE(MAX(prev_revision),0) FROM kine WHERE name='compact_rev_key'")
    test "$actual" -ge "$target"
    remaining=$(psql -XAt -d "$db" -c "SELECT count(*) FROM kine WHERE name LIKE '/registry/bench/%' AND created=1")
    test "$remaining" -lt 4096
    echo "COMPACTION verified target=$target actual=$actual remaining_create_rows=$remaining"
    psql -XAt -d "$db" -c "SELECT 'METRIC wal_bytes '||pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$start'); SELECT 'METRIC index_bytes '||pg_indexes_size('kine');" | tee -a "results/$db.metrics"
    psql -X -d "$db" -c 'ANALYZE kine'
    psql -X -d "$db" >"results/$db.plans" <<'SQL'
EXPLAIN (ANALYZE, BUFFERS) SELECT max(id) FROM kine WHERE name='/registry/bench/00/002048';
EXPLAIN (ANALYZE, BUFFERS) SELECT DISTINCT ON(name) name,id,deleted FROM kine WHERE name >= '/registry/bench/00/' AND name < '/registry/bench/01/' ORDER BY name,id DESC;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM kine WHERE name='/registry/bench/00/002048' AND id>0 ORDER BY id;
EXPLAIN (ANALYZE, BUFFERS) SELECT prev_revision FROM kine WHERE name!='compact_rev_key' AND prev_revision!=0 AND id>100 AND id<=1100;
EXPLAIN (ANALYZE, BUFFERS) SELECT max(prev_revision) FROM kine WHERE name='compact_rev_key';
SQL
    sleep 2
    psql -X -d "$db" -c "SELECT indexrelname,idx_scan,idx_tup_read,pg_relation_size(indexrelid) AS bytes FROM pg_stat_user_indexes WHERE relname='kine' ORDER BY indexrelname" | tee "results/$db.indexes"
    kill "$pid"; wait "$pid" || true; trap - EXIT
  done
done
python3 - <<'PY' | tee results/summary.md
import pathlib, statistics
data={}
for f in pathlib.Path('results').glob('*.metrics'):
 variant=f.stem.split('_')[1]
 for line in f.read_text().splitlines():
  if line.startswith('METRIC '):
   _, key, value=line.split()
   data.setdefault((variant,key),[]).append(float(value))
print('| Metric | Baseline median | Index-only median | Change |')
print('|---|---:|---:|---:|')
for _, key in sorted(k for k in data if k[0]=='base'):
 a,b=data['base',key],data['candidate',key]
 assert len(a)==len(b)==5
 x,y=statistics.median(a),statistics.median(b)
 print(f'| {key} | {x:,.2f} | {y:,.2f} | {(y/x-1)*100:+.2f}% |')
 print('',end='')
PY
cat results/summary.md >> "$GITHUB_STEP_SUMMARY"
