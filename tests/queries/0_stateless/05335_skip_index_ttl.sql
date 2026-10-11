-- The TTL of a skip index with `ttl_clear_index_merges = 0`. Only regular merges remove expired indexes here.

DROP TABLE IF EXISTS skip_index_ttl;
DROP TABLE IF EXISTS skip_index_ttl_same_expr;
DROP TABLE IF EXISTS skip_index_ttl_update;

-- `idx_v` expires and `idx_w` has no TTL.
CREATE TABLE skip_index_ttl
(
    d Date,
    k UInt64,
    v UInt64,
    w UInt64,
    INDEX idx_v v TYPE minmax GRANULARITY 1 TTL d + INTERVAL 1 DAY,
    INDEX idx_w w TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY k
SETTINGS
    ttl_clear_index_merges = 0,
    index_granularity = 2,
    index_granularity_bytes = '10Mi',
    min_bytes_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl SELECT if(number < 10, '2000-06-01', '2001-06-01'), number, number, number FROM numbers(20);

SELECT index_ttl_info.expression, toYear(index_ttl_info.min[1]), toYear(index_ttl_info.max[1])
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl' AND active;

-- Without `FINAL`, `OPTIMIZE` selects TTL merges. `TTLClearIndex` merges are off, so the part stays as it is.
OPTIMIZE TABLE skip_index_ttl;
SELECT name, level FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl' AND active;
SELECT name, data_compressed_bytes > 0 FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 'skip_index_ttl' ORDER BY name;

-- A regular merge leaves only the expired index out.
OPTIMIZE TABLE skip_index_ttl FINAL;
SELECT name, data_compressed_bytes > 0 FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 'skip_index_ttl' ORDER BY name;

-- A query on `v` reads every granule now that `idx_v` is gone. `idx_w` still skips granules.
SELECT count() FROM skip_index_ttl WHERE v = 7;
SELECT count() FROM skip_index_ttl WHERE w = 7 SETTINGS max_rows_to_read = 2;
SELECT count() FROM skip_index_ttl WHERE v = 7 SETTINGS max_rows_to_read = 2; -- { serverError TOO_MANY_ROWS }

-- `MATERIALIZE INDEX` writes the index again, and the next merge removes it again.
ALTER TABLE skip_index_ttl MATERIALIZE INDEX idx_v SETTINGS mutations_sync = 2;
SELECT data_compressed_bytes > 0 FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 'skip_index_ttl' AND name = 'idx_v';
OPTIMIZE TABLE skip_index_ttl FINAL;
SELECT data_compressed_bytes > 0 FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 'skip_index_ttl' AND name = 'idx_v';

CHECK TABLE skip_index_ttl SETTINGS check_query_single_value_result = 1;

-- Two indexes with the same TTL expression share one TTL info entry, and both are removed.
CREATE TABLE skip_index_ttl_same_expr
(
    d Date,
    k UInt64,
    v UInt64,
    INDEX idx_v v TYPE minmax GRANULARITY 1 TTL d + INTERVAL 1 DAY,
    INDEX idx_k k TYPE minmax GRANULARITY 1 TTL d + INTERVAL 1 DAY
)
ENGINE = MergeTree
ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_same_expr VALUES ('2000-01-01', 1, 1), ('2000-01-01', 2, 2);
SELECT length(index_ttl_info.expression)
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_same_expr' AND active;
OPTIMIZE TABLE skip_index_ttl_same_expr FINAL;
SELECT name, data_compressed_bytes FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 'skip_index_ttl_same_expr' ORDER BY name;

-- An `UPDATE` of the TTL column recalculates the TTL info, so the index is no longer expired.
CREATE TABLE skip_index_ttl_update
(
    d Date,
    k UInt64,
    INDEX idx k TYPE minmax GRANULARITY 1 TTL d + INTERVAL 1 DAY
)
ENGINE = MergeTree
ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_update VALUES ('2000-01-01', 1), ('2000-01-01', 2);
ALTER TABLE skip_index_ttl_update UPDATE d = '2100-01-01' WHERE 1 SETTINGS mutations_sync = 2;
SELECT toYear(index_ttl_info.max[1])
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_update' AND active;
OPTIMIZE TABLE skip_index_ttl_update FINAL;
SELECT data_compressed_bytes > 0 FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 'skip_index_ttl_update';

DROP TABLE skip_index_ttl;
DROP TABLE skip_index_ttl_same_expr;
DROP TABLE skip_index_ttl_update;
