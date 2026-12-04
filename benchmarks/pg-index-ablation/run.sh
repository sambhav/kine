#!/usr/bin/env bash
set -euo pipefail
export PGPASSWORD=postgres PGHOST=127.0.0.1 PGUSER=postgres
base=bedbed5a6d4ceefeb749d11554db991c116bdac3
variant_name=${1:?index variant required}
rounds=${2:-5}
keys=${BENCH_KEYS:-8192}
updates=${BENCH_UPDATES:-4}
delete_percent=${BENCH_DELETE_PERCENT:-25}
export BENCH_KEYS="$keys" BENCH_UPDATES="$updates" BENCH_DELETE_PERCENT="$delete_percent"
echo "WORKLOAD keys=$keys updates=$updates delete_percent=$delete_percent"
dir=$(mktemp -d)
git worktree add --detach "$dir/base" "$base"
(cd "$dir/base"; go build -o "$dir/base-kine" .)
mkdir -p "$dir/base/benchmarks/pg-index-ablation"
cp benchmarks/pg-index-ablation/main.go "$dir/base/benchmarks/pg-index-ablation/"
(cd "$dir/base"; go build -o "$dir/bench" ./benchmarks/pg-index-ablation)
mkdir -p results
psql -X -d postgres -c 'SELECT version(); SHOW fsync; SHOW synchronous_commit; SHOW full_page_writes;'
for round in $(seq 1 "$rounds"); do
  order="base candidate"; if (( round % 2 == 0 )); then order="candidate base"; fi
  for variant in $order; do
    db="bench_${variant}_${round}"
    createdb "$db"
    echo "TRIAL variant=$variant_name arm=$variant round=$round"
    "$dir/base-kine" --endpoint "postgres://postgres:postgres@127.0.0.1:5432/$db?sslmode=disable" --listen-address 127.0.0.1:2379 --metrics-bind-address 0 >"results/$db.kine.log" 2>&1 &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true' EXIT
    "$dir/bench" ready
    # Apply only the selected DDL after Kine initializes, without changing the binary.
    expected=7
    if [[ "$variant" == candidate ]]; then
      case "$variant_name" in
        prev) ddl='DROP INDEX kine_prev_revision_index'; expected=6 ;;
        name) ddl='DROP INDEX kine_name_index'; expected=6 ;;
        name_id) ddl='DROP INDEX kine_name_id_index'; expected=6 ;;
        prev_name_id) ddl='DROP INDEX kine_prev_revision_index, kine_name_id_index'; expected=5 ;;
        id_deleted) ddl='DROP INDEX kine_id_deleted_index'; expected=6 ;;
        list) ddl='DROP INDEX kine_list_query_index'; expected=6 ;;
        partial_deleted) ddl='DROP INDEX kine_id_deleted_index; CREATE INDEX kine_deleted_partial ON kine(id) WHERE deleted != 0' ;;
        list_include) ddl='DROP INDEX kine_list_query_index; CREATE INDEX kine_list_include ON kine(name, id DESC) INCLUDE (deleted)' ;;
        all_three) ddl='DROP INDEX kine_name_index, kine_name_id_index, kine_prev_revision_index'; expected=4 ;;
        *) echo "unknown variant: $variant_name"; exit 1 ;;
      esac
      psql -X -v ON_ERROR_STOP=1 -d "$db" -c "$ddl"
    fi
    psql -X -d "$db" -c "SELECT indexname,indexdef FROM pg_indexes WHERE tablename='kine' ORDER BY indexname" | tee "results/$db.schema"
    count=$(psql -XAt -d "$db" -c "SELECT count(*) FROM pg_indexes WHERE tablename='kine'")
    test "$count" = "$expected"
    psql -X -d "$db" -c 'CHECKPOINT'
    start=$(psql -XAt -d "$db" -c 'SELECT pg_current_wal_insert_lsn()')
    "$dir/bench" | tee "results/$db.metrics" || { cat "results/$db.kine.log"; exit 1; }
    target=$(awk '/^COMPACT_TARGET / {print $2}' "results/$db.metrics")
    actual=$(psql -XAt -d "$db" -c "SELECT COALESCE(MAX(prev_revision),0) FROM kine WHERE name='compact_rev_key'")
    test "$actual" -ge "$target"
    remaining=$(psql -XAt -d "$db" -c "SELECT count(*) FROM kine WHERE name LIKE '/registry/bench/%' AND created=1")
    test "$remaining" -lt "$keys"
    echo "COMPACTION verified target=$target actual=$actual remaining_create_rows=$remaining"
    psql -XAt -d "$db" -c "SELECT 'METRIC wal_bytes '||pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$start'); SELECT 'METRIC index_bytes '||pg_indexes_size('kine');" | tee -a "results/$db.metrics"
    psql -X -d "$db" -c 'ANALYZE kine'
    psql -X -v ON_ERROR_STOP=1 -d "$db" >"results/$db.plans" <<'SQL'
EXPLAIN (ANALYZE, BUFFERS) SELECT max(id) FROM kine WHERE name='/registry/bench/pods/namespace-00/object-004608';
EXPLAIN (ANALYZE, BUFFERS) SELECT DISTINCT ON(name) name,id,deleted FROM kine WHERE name >= '/registry/bench/pods/namespace-00/' AND name < '/registry/bench/pods/namespace-01/' ORDER BY name,id DESC;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM kine WHERE name='/registry/bench/pods/namespace-00/object-004608' AND id>0 ORDER BY id;
EXPLAIN (ANALYZE, BUFFERS) SELECT prev_revision FROM kine WHERE name!='compact_rev_key' AND prev_revision!=0 AND id>100 AND id<=1100;
EXPLAIN (ANALYZE, BUFFERS) SELECT prev_revision FROM kine WHERE name='compact_rev_key' AND prev_revision IS NOT NULL ORDER BY prev_revision DESC LIMIT 1;
EXPLAIN (ANALYZE, BUFFERS) SELECT max(id) FROM kine WHERE name='/registry/bench/pods/namespace-00/object-004608' AND id<=40000;
EXPLAIN (ANALYZE, BUFFERS) SELECT count(kine.id) FROM kine INNER JOIN (SELECT max(id) AS id FROM kine WHERE name >= '/registry/bench/pods/namespace-00/' AND name < '/registry/bench/pods/namespace-01/' GROUP BY name) AS mkv USING (id) WHERE deleted=0;
EXPLAIN (ANALYZE, BUFFERS) SELECT id FROM kine WHERE deleted!=0 AND id>38000 AND id<=45000;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM kine WHERE id>40000 ORDER BY id LIMIT 500;
EXPLAIN (ANALYZE, BUFFERS) SELECT DISTINCT ON(name) name,id,deleted FROM kine WHERE name >= '/registry/bench/pods/namespace-00/' AND name < '/registry/bench/pods/namespace-01/' AND id<=40000 ORDER BY name,id DESC LIMIT 32;
SQL
    cat "results/$db.plans"
    sleep 2
    psql -X -d "$db" -c "SELECT indexrelname,idx_scan,idx_tup_read,pg_relation_size(indexrelid) AS bytes FROM pg_stat_user_indexes WHERE relname='kine' ORDER BY indexrelname" | tee "results/$db.indexes"
    kill "$pid"; wait "$pid" || true; trap - EXIT
    dropdb "$db"
  done
done
ROUNDS="$rounds" python3 - <<'PY' | tee results/summary.md
import os, pathlib, statistics
data={}
paired={}
for f in sorted(pathlib.Path('results').glob('*.metrics')):
 _,variant,round_id=f.stem.split('_')
 for line in f.read_text().splitlines():
  if line.startswith('METRIC '):
   _, key, value=line.split()
   data.setdefault((variant,key),[]).append(float(value))
   paired.setdefault(key,{}).setdefault(round_id,{})[variant]=float(value)
print('| Metric | Baseline median | Candidate median | Change | Baseline min–max | Candidate min–max | Median paired change | Paired min–max |')
print('|---|---:|---:|---:|---:|---:|---:|---:|')
for _, key in sorted(k for k in data if k[0]=='base'):
 a,b=data['base',key],data['candidate',key]
 assert len(a)==len(b)==int(os.environ["ROUNDS"])
 x,y=statistics.median(a),statistics.median(b)
 changes=[(p['candidate']/p['base']-1)*100 for p in paired[key].values()]
 assert len(changes)==int(os.environ['ROUNDS'])
 print(f'| {key} | {x:,.2f} | {y:,.2f} | {(y/x-1)*100:+.2f}% | {min(a):,.2f}–{max(a):,.2f} | {min(b):,.2f}–{max(b):,.2f} | {statistics.median(changes):+.2f}% | {min(changes):+.2f}%–{max(changes):+.2f}% |')
 print('',end='')
PY
cat results/summary.md >> "$GITHUB_STEP_SUMMARY"
