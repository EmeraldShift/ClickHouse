-- A vertical TTL-delete merge evaluates every TTL against the merged block, so the column of a
-- skip index TTL must be merged, not gathered. The rows TTL reads `d` and the skip index TTL
-- reads `e`, so neither column is merged because the other TTL needs it.

DROP TABLE IF EXISTS skip_index_ttl_vertical;

CREATE TABLE skip_index_ttl_vertical
(
    id UInt64,
    d DateTime,
    e DateTime,
    c1 UInt64,
    c2 UInt64,
    INDEX idx c1 TYPE minmax GRANULARITY 1 TTL e + INTERVAL 1 DAY
)
ENGINE = MergeTree
ORDER BY id
TTL d + INTERVAL 1 DAY DELETE
SETTINGS
    min_bytes_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0,
    enable_block_number_column = 0,
    enable_block_offset_column = 0,
    vertical_merge_algorithm_min_rows_to_activate = 1,
    vertical_merge_algorithm_min_columns_to_activate = 1,
    vertical_merge_optimize_ttl_delete = 1,
    ratio_of_defaults_for_sparse_serialization = 1.0,
    max_bytes_to_merge_at_max_space_in_pool = 1,
    ttl_clear_index_merges = 0;

-- The table has two parts, so the merge reads through the merging algorithm. The size limit and
-- `ttl_clear_index_merges = 0` keep background merges off the parts. Even rows are past the rows TTL, and every row is past the
-- skip index TTL.
SYSTEM STOP TTL MERGES skip_index_ttl_vertical;
INSERT INTO skip_index_ttl_vertical
SELECT number, if(number % 2, now() + INTERVAL 1 YEAR, '2000-01-01 00:00:00'), '2000-01-01 00:00:00', 1, 1 FROM numbers(100);
INSERT INTO skip_index_ttl_vertical
SELECT number + 100, if(number % 2, now() + INTERVAL 1 YEAR, '2000-01-01 00:00:00'), '2000-01-01 00:00:00', 2, 2 FROM numbers(100);
SYSTEM START TTL MERGES skip_index_ttl_vertical;

OPTIMIZE TABLE skip_index_ttl_vertical FINAL;

SELECT count(), min(id), max(id), countIf(id % 2 = 1), sum(c1), sum(c2) FROM skip_index_ttl_vertical;
SELECT data_compressed_bytes FROM system.data_skipping_indices
WHERE database = currentDatabase() AND table = 'skip_index_ttl_vertical';

SYSTEM FLUSH LOGS part_log;
SELECT merge_algorithm FROM system.part_log
WHERE database = currentDatabase() AND table = 'skip_index_ttl_vertical' AND event_type = 'MergeParts';

DROP TABLE skip_index_ttl_vertical;
