-- Tags: no-replicated-database, no-shared-merge-tree
-- no-replicated-database, no-shared-merge-tree: `OPTIMIZE` without `FINAL` selects TTL merges only on plain `MergeTree`.

-- Which parts a dedicated `TTLClearIndex` merge may take. Each table holds one part whose index has
-- expired. Each table is filled before `ttl_clear_index_merges` is enabled, and `OPTIMIZE` without
-- `FINAL` then selects any TTL merge that is due. `TTLClearIndex` merges are selected only while fewer than
-- `max_number_of_merges_with_ttl_in_pool` TTL merges run on the whole server, so the limit is raised.

DROP TABLE IF EXISTS skip_index_ttl_link;
DROP TABLE IF EXISTS skip_index_ttl_copy;
DROP TABLE IF EXISTS skip_index_ttl_packed;
DROP TABLE IF EXISTS skip_index_ttl_uuid;
DROP TABLE IF EXISTS skip_index_ttl_no_files;
DROP TABLE IF EXISTS skip_index_ttl_replacing;
DROP TABLE IF EXISTS skip_index_ttl_off;

-- The size limit stops regular merges. A `TTLClearIndex` merge hardlinks the files and ignores it. A
-- table that copies files instead of hardlinking them gets no `TTLClearIndex` merges.
CREATE TABLE skip_index_ttl_link
(
    d Date,
    k UInt64,
    v String,
    INDEX idx v TYPE minmax GRANULARITY 1 TTL d + INTERVAL 1 DAY
)
ENGINE = MergeTree
ORDER BY k
SETTINGS
    ttl_clear_index_merges = 0,
    max_number_of_merges_with_ttl_in_pool = 100,
    always_use_copy_instead_of_hardlinks = 0,
    max_bytes_to_merge_at_min_space_in_pool = 1,
    max_bytes_to_merge_at_max_space_in_pool = 1,
    min_bytes_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0;

CREATE TABLE skip_index_ttl_copy AS skip_index_ttl_link;
ALTER TABLE skip_index_ttl_copy MODIFY SETTING always_use_copy_instead_of_hardlinks = 1;

CREATE TABLE skip_index_ttl_packed AS skip_index_ttl_link;
ALTER TABLE skip_index_ttl_packed MODIFY SETTING min_bytes_for_full_part_storage = '1Gi', min_rows_for_full_part_storage = 1000000;

CREATE TABLE skip_index_ttl_uuid AS skip_index_ttl_link;
ALTER TABLE skip_index_ttl_uuid MODIFY SETTING assign_part_uuids = 1;

CREATE TABLE skip_index_ttl_no_files AS skip_index_ttl_link;

CREATE TABLE skip_index_ttl_replacing
(
    d Date,
    k UInt64,
    v String,
    INDEX idx v TYPE minmax GRANULARITY 1 TTL d + INTERVAL 1 DAY
)
ENGINE = ReplacingMergeTree
ORDER BY k
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 100, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_link VALUES ('2000-01-01', 1, 'a'), ('2000-01-01', 2, 'b');
INSERT INTO skip_index_ttl_copy VALUES ('2000-01-01', 1, 'a'), ('2000-01-01', 2, 'b');
INSERT INTO skip_index_ttl_packed VALUES ('2000-01-01', 1, 'a'), ('2000-01-01', 2, 'b');
INSERT INTO skip_index_ttl_uuid VALUES ('2000-01-01', 1, 'a'), ('2000-01-01', 2, 'b');
INSERT INTO skip_index_ttl_no_files SETTINGS materialize_skip_indexes_on_insert = 0 VALUES ('2000-01-01', 1, 'a'), ('2000-01-01', 2, 'b');
INSERT INTO skip_index_ttl_replacing SETTINGS optimize_on_insert = 0 VALUES ('2000-01-01', 1, 'a'), ('2000-01-01', 1, 'b'), ('2000-01-01', 2, 'c');

-- `OPTIMIZE FINAL` with `optimize_skip_merged_partitions` waits for a `TTLClearIndex` merge that a
-- background merge started, and then skips the new part. It runs after each `OPTIMIZE` that should start a
-- `TTLClearIndex` merge.
ALTER TABLE skip_index_ttl_link MODIFY SETTING ttl_clear_index_merges = 1;
OPTIMIZE TABLE skip_index_ttl_link;
OPTIMIZE TABLE skip_index_ttl_link FINAL SETTINGS optimize_skip_merged_partitions = 1;

ALTER TABLE skip_index_ttl_copy MODIFY SETTING ttl_clear_index_merges = 1;
OPTIMIZE TABLE skip_index_ttl_copy;
ALTER TABLE skip_index_ttl_packed MODIFY SETTING ttl_clear_index_merges = 1;
OPTIMIZE TABLE skip_index_ttl_packed;
ALTER TABLE skip_index_ttl_uuid MODIFY SETTING ttl_clear_index_merges = 1;
OPTIMIZE TABLE skip_index_ttl_uuid;
ALTER TABLE skip_index_ttl_no_files MODIFY SETTING ttl_clear_index_merges = 1;
OPTIMIZE TABLE skip_index_ttl_no_files;
-- A level-0 part of `ReplacingMergeTree` may hold duplicate keys, and a `TTLClearIndex` merge would raise its level.
ALTER TABLE skip_index_ttl_replacing MODIFY SETTING ttl_clear_index_merges = 1;
OPTIMIZE TABLE skip_index_ttl_replacing;

SELECT table, part_storage_type, level, rows
FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table;
SELECT table, data_compressed_bytes > 0
FROM system.data_skipping_indices WHERE database = currentDatabase() ORDER BY table;

-- A regular merge collapses the rows and clears the index. Once the part is above level 0, a `TTLClearIndex`
-- merge may take it.
OPTIMIZE TABLE skip_index_ttl_replacing FINAL;
SELECT k, v FROM skip_index_ttl_replacing ORDER BY k;
ALTER TABLE skip_index_ttl_replacing MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;
OPTIMIZE TABLE skip_index_ttl_replacing;
OPTIMIZE TABLE skip_index_ttl_replacing FINAL SETTINGS optimize_skip_merged_partitions = 1;

SELECT table, data_compressed_bytes > 0
FROM system.data_skipping_indices WHERE database = currentDatabase() ORDER BY table;

SYSTEM FLUSH LOGS part_log;
SELECT table, groupArray(merge_reason)
FROM (
    SELECT table, merge_reason FROM system.part_log
    WHERE database = currentDatabase() AND event_type = 'MergeParts'
    ORDER BY event_time_microseconds
)
GROUP BY table ORDER BY table;

-- With `ttl_clear_index_merges = 0`, `OPTIMIZE FINAL` with `optimize_skip_merged_partitions` still rewrites a
-- merged part whose index has expired, and skips the part once the index files are gone.
CREATE TABLE skip_index_ttl_off
(
    d Date,
    k UInt64,
    v String,
    INDEX idx v TYPE minmax GRANULARITY 1 TTL d + INTERVAL 1 DAY
)
ENGINE = MergeTree
ORDER BY k
SETTINGS ttl_clear_index_merges = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_off VALUES ('2000-01-01', 1, 'a'), ('2000-01-01', 2, 'b');
OPTIMIZE TABLE skip_index_ttl_off FINAL;
ALTER TABLE skip_index_ttl_off MATERIALIZE INDEX idx SETTINGS mutations_sync = 2;
SELECT 'materialized', level, secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_off' AND active;
OPTIMIZE TABLE skip_index_ttl_off;
SELECT 'no TTLClearIndex merge', level, secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_off' AND active;
OPTIMIZE TABLE skip_index_ttl_off FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'rewritten', level, secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_off' AND active;
OPTIMIZE TABLE skip_index_ttl_off FINAL SETTINGS optimize_skip_merged_partitions = 1;
SELECT 'skipped', level, secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_off' AND active;

DROP TABLE skip_index_ttl_link;
DROP TABLE skip_index_ttl_copy;
DROP TABLE skip_index_ttl_packed;
DROP TABLE skip_index_ttl_uuid;
DROP TABLE skip_index_ttl_no_files;
DROP TABLE skip_index_ttl_replacing;
DROP TABLE skip_index_ttl_off;
