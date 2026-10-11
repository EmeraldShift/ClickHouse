-- The TTL of a skip index is a part of the index declaration.

DROP TABLE IF EXISTS index_ttl;
DROP TABLE IF EXISTS index_ttl_merge;
DROP TABLE IF EXISTS index_ttl_r1;
DROP TABLE IF EXISTS index_ttl_r2;

CREATE TABLE index_ttl
(
    d Date,
    k UInt64,
    v UInt64,
    INDEX idx_v v TYPE minmax TTL d + INTERVAL 1 DAY
)
ENGINE = MergeTree
ORDER BY k;

-- `ADD INDEX` and `CREATE INDEX` take a TTL too. A TTL doesn't replace the type that `CREATE INDEX` requires.
ALTER TABLE index_ttl ADD INDEX idx_k k TYPE set(10) GRANULARITY 2 TTL d + INTERVAL 1 MONTH FIRST;
CREATE INDEX idx_kv ON index_ttl (k + v) TTL d + INTERVAL 1 YEAR; -- { serverError INCORRECT_QUERY }
CREATE INDEX idx_kv ON index_ttl (k + v) TYPE minmax TTL d + INTERVAL 1 YEAR;
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'index_ttl';

-- Each part stores the latest TTL of each index.
INSERT INTO index_ttl VALUES ('2000-01-01', 1, 1), ('2000-01-03', 2, 2);
SELECT arraySort(arrayZip(index_ttl_info.expression, index_ttl_info.max))
FROM system.parts WHERE database = currentDatabase() AND table = 'index_ttl' AND active;

-- The table TTL commands leave the TTL of the indexes as it is.
ALTER TABLE index_ttl REMOVE TTL; -- { serverError BAD_ARGUMENTS }
ALTER TABLE index_ttl MODIFY TTL d + INTERVAL 100 YEAR;
ALTER TABLE index_ttl REMOVE TTL;
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'index_ttl';

-- The TTL is loaded from the stored table definition.
DETACH TABLE index_ttl;
ATTACH TABLE index_ttl;
INSERT INTO index_ttl VALUES ('2000-01-05', 3, 3);
SELECT arraySort(arrayZip(index_ttl_info.expression, index_ttl_info.max))
FROM system.parts WHERE database = currentDatabase() AND table = 'index_ttl' AND active ORDER BY min_block_number;

-- An index TTL is a date or a time, and reads at least one column.
CREATE TABLE index_ttl_bad (d Date, k UInt64, INDEX idx k TYPE minmax TTL k) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_TTL_EXPRESSION }
ALTER TABLE index_ttl ADD INDEX idx_bad k TYPE minmax TTL now(); -- { serverError BAD_ARGUMENTS }

-- `RENAME COLUMN` renames the column in the TTL. A column that a TTL reads can't be dropped.
ALTER TABLE index_ttl RENAME COLUMN d TO day;
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'index_ttl';
ALTER TABLE index_ttl DROP COLUMN day; -- { serverError UNKNOWN_IDENTIFIER }

-- `DROP INDEX` drops the TTL with the index.
ALTER TABLE index_ttl DROP INDEX idx_v;
ALTER TABLE index_ttl DROP INDEX idx_k;
ALTER TABLE index_ttl DROP INDEX idx_kv;
ALTER TABLE index_ttl DROP COLUMN day;
INSERT INTO index_ttl VALUES (4, 4);
SELECT index_ttl_info.expression
FROM system.parts WHERE database = currentDatabase() AND table = 'index_ttl' AND active ORDER BY min_block_number DESC LIMIT 1;

-- A merge without a TTL step takes the TTL of an index from the source parts. A source part with rows and without
-- a value for the TTL leaves the merged part without one, and the next merge with a TTL step calculates it.
CREATE TABLE index_ttl_merge (d Date, k UInt64) ENGINE = MergeTree ORDER BY k;
SYSTEM STOP TTL MERGES index_ttl_merge;
INSERT INTO index_ttl_merge VALUES ('2100-01-01', 1);
ALTER TABLE index_ttl_merge ADD INDEX idx k TYPE minmax TTL d + INTERVAL 1 DAY;
INSERT INTO index_ttl_merge VALUES ('2000-01-01', 2);
OPTIMIZE TABLE index_ttl_merge FINAL;
SELECT arrayZip(index_ttl_info.expression, index_ttl_info.max)
FROM system.parts WHERE database = currentDatabase() AND table = 'index_ttl_merge' AND active;
SYSTEM START TTL MERGES index_ttl_merge;
OPTIMIZE TABLE index_ttl_merge FINAL;
SELECT arrayZip(index_ttl_info.expression, index_ttl_info.max)
FROM system.parts WHERE database = currentDatabase() AND table = 'index_ttl_merge' AND active;

-- The other replica reads the TTL from the table metadata in Keeper.
CREATE TABLE index_ttl_r1 (d Date, k UInt64, INDEX idx k TYPE minmax)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/index_ttl', 'r1') ORDER BY k;
CREATE TABLE index_ttl_r2 (d Date, k UInt64, INDEX idx k TYPE minmax)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/index_ttl', 'r2') ORDER BY k;

ALTER TABLE index_ttl_r1 ADD INDEX idx_d d TYPE minmax TTL d + INTERVAL 1 DAY SETTINGS alter_sync = 2;
INSERT INTO index_ttl_r2 VALUES ('2000-01-01', 1);
SELECT extract(create_table_query, '(INDEX .*)\\) ENGINE') FROM system.tables WHERE database = currentDatabase() AND name = 'index_ttl_r2';
SELECT (name, ttl) FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 'index_ttl_r2' ORDER BY name;
SELECT arrayZip(index_ttl_info.expression, index_ttl_info.max)
FROM system.parts WHERE database = currentDatabase() AND table = 'index_ttl_r2' AND active;

DROP TABLE index_ttl;
DROP TABLE index_ttl_merge;
DROP TABLE index_ttl_r1;
DROP TABLE index_ttl_r2;
