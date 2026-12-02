# Zero-Downtime Database Migration Rules (Expand / Contract)

Running migrations concurrently with rolling application deployments means **old and new code versions run against the same schema simultaneously**. Follow these rules:

1. **Never lock hot tables for long durations:**
   - Set `lock_timeout` (configured in `DatabaseSettings`) so DDL waits fail fast instead of piling up behind long queries and blocking all traffic.
   - Always use `CREATE INDEX CONCURRENTLY` (outside a transaction block) on large tables.
2. **Use Expand -> Backfill -> Contract for breaking changes:**
   - **Expand:** Add new nullable column / table while old code still writes the old column.
   - **Dual-write & Backfill:** Deploy code writing both, backfill historical rows in throttled chunks (`db/bulk.py`).
   - **Contract:** Only drop the old column/constraint after 100% of instances run the new code.
3. **Never add a `NOT NULL` column without a fast default or `NOT VALID` check constraint:**
   - On Postgres 11+, `ALTER TABLE ... ADD COLUMN ... DEFAULT ...` is metadata-only when the default is non-volatile.
   - For constraints, add `CHECK (...) NOT VALID` first, then `VALIDATE CONSTRAINT` (which takes a lighter `SHARE UPDATE EXCLUSIVE` lock).
4. **Always run migrations behind an advisory lock (`runner.py`):**
   - Multiple Kubernetes pods starting together must serialize `alembic upgrade head` rather than racing DDL statements.
