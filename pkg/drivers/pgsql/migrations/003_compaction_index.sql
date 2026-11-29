CREATE INDEX CONCURRENTLY IF NOT EXISTS kine_compaction_candidate_index ON kine (id)
WHERE (name <> 'compact_rev_key' AND prev_revision <> 0) OR deleted <> 0;
