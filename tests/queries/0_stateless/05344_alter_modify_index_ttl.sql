-- `ALTER TABLE ... MODIFY INDEX ... TTL` and `... REMOVE TTL`.

DROP TABLE IF EXISTS modify_index_ttl;
DROP TABLE IF EXISTS modify_index_ttl_implicit;
DROP TABLE IF EXISTS modify_index_ttl_r1;
DROP TABLE IF EXISTS modify_index_ttl_r2;

CREATE TABLE modify_index_ttl
(
    d Date,
    k UInt64,
    v UInt64,
    INDEX idx_k k TYPE minmax,
    INDEX idx_v v TYPE minmax
)
ENGINE = MergeTree
ORDER BY k;

INSERT INTO modify_index_ttl VALUES ('2000-01-01', 1, 1);

-- `MODIFY INDEX ... TTL` sets the TTL of one index, and a `MATERIALIZE TTL` mutation calculates it for the existing part.
ALTER TABLE modify_index_ttl MODIFY INDEX idx_v TTL d + INTERVAL 1 DAY SETTINGS mutations_sync = 2;
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'modify_index_ttl';
SELECT arrayZip(index_ttl_info.expression, index_ttl_info.max)
FROM system.parts WHERE database = currentDatabase() AND table = 'modify_index_ttl' AND active;
SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 'modify_index_ttl';

-- The same TTL again starts no mutation.
ALTER TABLE modify_index_ttl MODIFY INDEX idx_v TTL (d + INTERVAL 1 DAY) SETTINGS mutations_sync = 2;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'modify_index_ttl';

-- With `materialize_ttl_after_modify = 0`, the part has no value for the new TTL until `MATERIALIZE TTL`.
ALTER TABLE modify_index_ttl MODIFY INDEX idx_v TTL d + INTERVAL 1 MONTH SETTINGS materialize_ttl_after_modify = 0;
SELECT has(index_ttl_info.expression, 'd + toIntervalMonth(1)')
FROM system.parts WHERE database = currentDatabase() AND table = 'modify_index_ttl' AND active;
ALTER TABLE modify_index_ttl MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT has(index_ttl_info.expression, 'd + toIntervalMonth(1)')
FROM system.parts WHERE database = currentDatabase() AND table = 'modify_index_ttl' AND active;

-- `REMOVE TTL` removes the TTL, once.
ALTER TABLE modify_index_ttl MODIFY INDEX idx_v REMOVE TTL;
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'modify_index_ttl';
ALTER TABLE modify_index_ttl MODIFY INDEX idx_v REMOVE TTL; -- { serverError BAD_ARGUMENTS }

ALTER TABLE modify_index_ttl MODIFY INDEX idx_v TTL v; -- { serverError BAD_TTL_EXPRESSION }
ALTER TABLE modify_index_ttl MODIFY INDEX idx_w TTL d; -- { serverError BAD_ARGUMENTS }
ALTER TABLE modify_index_ttl MODIFY INDEX IF EXISTS idx_w TTL d;
ALTER TABLE modify_index_ttl MODIFY INDEX idx_v; -- { clientError SYNTAX_ERROR }
ALTER TABLE modify_index_ttl MODIFY INDEX idx_v TYPE set(10); -- { clientError SYNTAX_ERROR }
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'modify_index_ttl';

CREATE TABLE modify_index_ttl_implicit (d Date, k UInt64)
ENGINE = MergeTree ORDER BY d SETTINGS add_minmax_index_for_numeric_columns = 1;
ALTER TABLE modify_index_ttl_implicit MODIFY INDEX auto_minmax_index_k TTL d; -- { serverError BAD_ARGUMENTS }

-- The other replica gets the new TTL, and the mutation calculates it on both replicas.
CREATE TABLE modify_index_ttl_r1 (d Date, k UInt64, INDEX idx k TYPE minmax)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/modify_index_ttl', 'r1') ORDER BY k;
CREATE TABLE modify_index_ttl_r2 (d Date, k UInt64, INDEX idx k TYPE minmax)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/modify_index_ttl', 'r2') ORDER BY k;

INSERT INTO modify_index_ttl_r1 VALUES ('2000-01-01', 1);
SYSTEM SYNC REPLICA modify_index_ttl_r2;
ALTER TABLE modify_index_ttl_r1 MODIFY INDEX idx TTL d + INTERVAL 1 DAY SETTINGS alter_sync = 2, mutations_sync = 2;
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'modify_index_ttl_r2';
SELECT table, arrayZip(index_ttl_info.expression, index_ttl_info.max)
FROM system.parts WHERE database = currentDatabase() AND table LIKE 'modify\\_index\\_ttl\\_r_' AND active ORDER BY table;

DROP TABLE modify_index_ttl;
DROP TABLE modify_index_ttl_implicit;
DROP TABLE modify_index_ttl_r1;
DROP TABLE modify_index_ttl_r2;
