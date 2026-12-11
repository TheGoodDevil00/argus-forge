SELECT json_build_object(
 'act', (SELECT COALESCE(json_object_agg(k, c), '{}'::json) FROM (
          SELECT COALESCE(wait_event_type || ':' || wait_event, state, 'none') AS k, count(*) AS c
          FROM pg_stat_activity WHERE datname = 'argus_forge' AND pid <> pg_backend_pid() GROUP BY 1) a),
 'lock_waiting', (SELECT count(*) FROM pg_locks WHERE NOT granted),
 'db', (SELECT row_to_json(d) FROM (SELECT xact_commit, xact_rollback, blks_read, blks_hit, tup_inserted,
          tup_updated, tup_deleted, deadlocks, temp_bytes, conflicts FROM pg_stat_database WHERE datname = 'argus_forge') d),
 'wal', (SELECT row_to_json(w) FROM (SELECT wal_records, wal_fpi, wal_bytes, wal_buffers_full, wal_write, wal_sync FROM pg_stat_wal) w),
 'bgw', (SELECT row_to_json(b) FROM (SELECT checkpoints_timed, checkpoints_req, checkpoint_write_time, checkpoint_sync_time,
          buffers_checkpoint, buffers_clean, buffers_backend, buffers_backend_fsync FROM pg_stat_bgwriter) b),
 'tables', (SELECT json_object_agg(relname, json_build_object('live', n_live_tup, 'dead', n_dead_tup,
          'size', pg_total_relation_size(relid), 'autovac', autovacuum_count, 'autoanalyze', autoanalyze_count))
          FROM pg_stat_user_tables WHERE relname IN ('hetzner_bench_orders', 'argus_idempotency_keys', 'argus_outbox_events')),
 'outbox', (SELECT COALESCE(json_object_agg(status, c), '{}'::json) FROM (SELECT status, count(*) c FROM argus_outbox_events WHERE status IN ('PENDING', 'PROCESSING') GROUP BY status) o),
 'outbox_oldest_pending_s', (SELECT EXTRACT(EPOCH FROM now() - min(created_at)) FROM argus_outbox_events WHERE status IN ('PENDING', 'PROCESSING')),
 'outbox_tenants', (SELECT COALESCE(json_object_agg(t, json_build_object('n', n, 'age_s', age)), '{}'::json) FROM (
          SELECT split_part(correlation_id, ':', 1) AS t, count(*) AS n, EXTRACT(EPOCH FROM now() - min(created_at)) AS age
          FROM argus_outbox_events WHERE status IN ('PENDING', 'PROCESSING') GROUP BY 1 ORDER BY 2 DESC LIMIT 20) ot),
 'db_size', pg_database_size('argus_forge')
);
