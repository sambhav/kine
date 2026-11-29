"""Conditional-write timings and a separate comparison of #859's index removal."""
import json
import statistics
import time
from pathlib import Path

def compare_writes_and_indexes(db, engine, read_queries):
    family = {"cockroach":"postgres","mariadb":"mysql"}.get(engine,engine)
    symbol = "?" if engine == "sqlite" else "%s"
    cur = db.cursor()
    if engine == "postgres":
        cur.execute("SELECT setval(pg_get_serial_sequence('kine','id'), (SELECT MAX(id) FROM kine))")
    cur.execute("SELECT name,MAX(id) FROM kine WHERE name >= '/k/00100' AND name < '/k/00200' GROUP BY name ORDER BY name")
    latest = cur.fetchall()
    updates = []
    for key, revision in latest:
        cur.execute("SELECT deleted,value FROM kine WHERE id=" + symbol, (revision,))
        deleted, old = cur.fetchone()
        if not deleted:
            updates.append((key, revision, bytes(old)))
    db.commit()
    pair = json.loads(Path(__file__).with_name("appends.json").read_text())[family]
    def time_appends(query):
        # Use equivalent, uncontended updates, then roll back to the identical logical fixture.
        query = query.replace("?",symbol)
        started = time.perf_counter()
        for key, revision, old in updates:
            cur.execute(query, (0,revision,key,0,0,revision,0,b"updated",key,revision))
            if family == "postgres":
                if cur.fetchone() is None: raise ValueError("update returned no row")
            elif family == "mysql" and cur.rowcount != 1:
                raise ValueError("unexpected affected-row count")
        elapsed = 1000 * (time.perf_counter()-started) / len(updates)
        cur.execute("SELECT name,prev_revision,value,old_value FROM kine WHERE value=" + symbol + " ORDER BY name", (b"updated",))
        found = [(k,rev,bytes(v),bytes(old)) for k,rev,v,old in cur.fetchall()]
        expected = [(k,rev,b"updated",old) for k,rev,old in updates]
        if found != expected: raise ValueError("wrong update history")
        db.rollback()
        return elapsed
    for stage in ["original", "reduced"]:
        if stage == "reduced":
            for index in ["kine_name_index","kine_name_id_index","kine_prev_revision_index"]:
                cur.execute("DROP INDEX "+index+(" ON kine" if family=="mysql" else ""))
            db.commit()
            if family == "mysql":
                cur.execute("ANALYZE TABLE kine"); cur.fetchall()
            elif engine == "cockroach":
                cur.execute("CREATE STATISTICS reduced_stats FROM kine")
            else:
                cur.execute("ANALYZE kine")
            db.commit()
        timings = [[],[]]
        for trial in range(5):
            for idx in ([0,1] if trial%2==0 else [1,0]):
                timings[idx].append(time_appends(pair[idx]))
        med = [round(statistics.median(t),4) for t in timings]
        # Both measurements below use the unchanged v0.17.7 read SQL.
        read_stats = {}
        for name,args in [("count",("/k/00000","/k/08000",False)),("get",("/k/00101",False))]:
            times = []
            for _ in range(9):
                start=time.perf_counter()
                cur.execute(read_queries[name][0].replace("?",symbol),args); cur.fetchall()
                times.append(1000*(time.perf_counter()-start))
            read_stats[name] = round(statistics.median(times),4)
        rec = {"engine":engine,"indexes":stage,"writes":len(updates),"baseline_append_ms":med[0],
               "candidate_append_ms":med[1],"baseline_reads_ms":read_stats}
        print("SCHEMA_WRITE",json.dumps(rec),flush=True)
