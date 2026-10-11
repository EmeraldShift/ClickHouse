-- A merge that can write a skip index TTL input decides from the TTL values of the merged rows. Without a TTL step,
-- the merge keeps the index and the merged part gets no skip index TTL values, so its next merge recalculates them.

DROP TABLE IF EXISTS skip_index_ttl_column_ttl;
DROP TABLE IF EXISTS skip_index_ttl_summing_sooner;
DROP TABLE IF EXISTS skip_index_ttl_summing_later;
DROP TABLE IF EXISTS skip_index_ttl_summing_key;
DROP TABLE IF EXISTS skip_index_ttl_update;
DROP TABLE IF EXISTS skip_index_ttl_pre_epoch;
DROP TABLE IF EXISTS skip_index_ttl_zero;

-- The column TTL resets `d` to a date in the future.
CREATE TABLE skip_index_ttl_column_ttl
(
    k UInt64,
    expiry Date,
    d Date DEFAULT '2100-01-01' TTL expiry,
    v UInt64,
    INDEX idx v TYPE minmax TTL d + INTERVAL 1 DAY
)
ENGINE = MergeTree ORDER BY k
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_column_ttl VALUES (1, '2000-01-01', '2000-01-01', 1);
OPTIMIZE TABLE skip_index_ttl_column_ttl FINAL;
SELECT d FROM skip_index_ttl_column_ttl;
SELECT toYear(index_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_column_ttl' AND active;

-- Summing `sec` moves the TTL into the past.
CREATE TABLE skip_index_ttl_summing_sooner (k UInt64, sec UInt64, v UInt64, INDEX idx v TYPE minmax TTL toDateTime(3000000000 - sec))
ENGINE = SummingMergeTree((sec, v)) ORDER BY k
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_summing_sooner VALUES (1, 1000000000, 1);
INSERT INTO skip_index_ttl_summing_sooner VALUES (1, 1000000000, 2);
OPTIMIZE TABLE skip_index_ttl_summing_sooner FINAL;
SELECT sec FROM skip_index_ttl_summing_sooner;
SELECT length(index_ttl_info.max), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_summing_sooner' AND active;
OPTIMIZE TABLE skip_index_ttl_summing_sooner FINAL;
SELECT toYear(index_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_summing_sooner' AND active;

-- Summing `sec` moves the TTL into the future. Each row's TTL is in 2008, and the summed TTL is in 2084, after 2080, the
-- latest time that the clock offset CI jobs move the clock to.
CREATE TABLE skip_index_ttl_summing_later (k UInt64, sec UInt64, v UInt64, INDEX idx v TYPE minmax TTL toDateTime(sec))
ENGINE = SummingMergeTree((sec, v)) ORDER BY k
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_summing_later VALUES (1, 1200000000, 1);
INSERT INTO skip_index_ttl_summing_later VALUES (1, 1200000000, 2);
INSERT INTO skip_index_ttl_summing_later VALUES (1, 1200000000, 3);
OPTIMIZE TABLE skip_index_ttl_summing_later FINAL;
SELECT length(index_ttl_info.max), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_summing_later' AND active;
OPTIMIZE TABLE skip_index_ttl_summing_later FINAL;
SELECT toYear(index_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_summing_later' AND active;

-- `SummingMergeTree` doesn't sum the sorting key column `d`, so the merge leaves the expired index out.
CREATE TABLE skip_index_ttl_summing_key (d Date, k UInt64, v UInt64, INDEX idx v TYPE minmax TTL d + INTERVAL 1 DAY)
ENGINE = SummingMergeTree ORDER BY (k, d)
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_summing_key VALUES ('2000-01-01', 1, 1);
INSERT INTO skip_index_ttl_summing_key VALUES ('2000-01-01', 1, 2);
OPTIMIZE TABLE skip_index_ttl_summing_key FINAL;
SELECT v FROM skip_index_ttl_summing_key;
SELECT toYear(index_ttl_info.max[1]), secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_summing_key' AND active;

-- A lightweight update can't write a column that a skip index TTL reads.
CREATE TABLE skip_index_ttl_update (d Date, k UInt64, v UInt64, INDEX idx v TYPE minmax TTL d + INTERVAL 1 DAY)
ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO skip_index_ttl_update VALUES ('2000-01-01', 1, 1);
UPDATE skip_index_ttl_update SET d = '2100-01-01' WHERE k = 1; -- { serverError CANNOT_UPDATE_COLUMN }

-- Every TTL is before the Unix epoch.
CREATE TABLE skip_index_ttl_pre_epoch (k UInt64, d Date32, v UInt64, INDEX idx v TYPE minmax TTL d)
ENGINE = MergeTree ORDER BY k
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_pre_epoch VALUES (1, '1960-01-01', 1);
OPTIMIZE TABLE skip_index_ttl_pre_epoch FINAL;
SELECT secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_pre_epoch' AND active;

-- A TTL of 0 never expires, so the part keeps the index, both after the insert and after `MATERIALIZE TTL`
-- calculates the TTL again.
CREATE TABLE skip_index_ttl_zero (k UInt64, t DateTime, v UInt64, INDEX idx v TYPE minmax TTL t)
ENGINE = MergeTree ORDER BY k
SETTINGS ttl_clear_index_merges = 0, max_number_of_merges_with_ttl_in_pool = 0, min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0;

INSERT INTO skip_index_ttl_zero VALUES (1, 0, 1), (2, '2000-01-01 00:00:00', 2);
OPTIMIZE TABLE skip_index_ttl_zero FINAL;
SELECT secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_zero' AND active;
ALTER TABLE skip_index_ttl_zero MATERIALIZE TTL SETTINGS mutations_sync = 2;
OPTIMIZE TABLE skip_index_ttl_zero FINAL;
SELECT secondary_indices_compressed_bytes > 0
FROM system.parts WHERE database = currentDatabase() AND table = 'skip_index_ttl_zero' AND active;

DROP TABLE skip_index_ttl_column_ttl;
DROP TABLE skip_index_ttl_summing_sooner;
DROP TABLE skip_index_ttl_summing_later;
DROP TABLE skip_index_ttl_summing_key;
DROP TABLE skip_index_ttl_update;
DROP TABLE skip_index_ttl_pre_epoch;
DROP TABLE skip_index_ttl_zero;
