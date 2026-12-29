-- Regressions for `FixedArray` and the subscripts `arr[i, j]`: the user function `__subscripts`, `FINAL` with `FixedArray` keys
-- and the read in order with a `FixedArray` constant.

SET allow_experimental_fixed_array_type = 1;

-- The user function `__subscripts` is a function, not several subscripts.
WITH (x, y) -> 1 AS __subscripts SELECT [[10, 20], [30, 40]][__subscripts(1, 2)];
WITH x -> 1 AS __subscripts SELECT [10, 20][__subscripts(2)];
SELECT [[10, 20], [30, 40]][1, 2], [[10, 20], [30, 40]][][2];

-- `FixedArray` keys with `Nullable` elements are not split into layers for `FINAL`.
DROP TABLE IF EXISTS t_fixed_array_final;
CREATE TABLE t_fixed_array_final (a FixedArray(1, Nullable(UInt64)))
ENGINE = ReplacingMergeTree ORDER BY a
SETTINGS index_granularity = 1, allow_nullable_key = 1;
SYSTEM STOP MERGES t_fixed_array_final;
INSERT INTO t_fixed_array_final VALUES ([1]), ([3]), ([NULL]);
INSERT INTO t_fixed_array_final VALUES ([2]), ([NULL]);
SELECT a FROM t_fixed_array_final FINAL ORDER BY a SETTINGS max_threads = 4,
    split_intersecting_parts_ranges_into_layers_final = 1,
    split_parts_ranges_into_intersecting_and_non_intersecting_final = 1;
SELECT count() FROM t_fixed_array_final FINAL SETTINGS max_threads = 4,
    split_intersecting_parts_ranges_into_layers_final = 1,
    split_parts_ranges_into_intersecting_and_non_intersecting_final = 1;
DROP TABLE t_fixed_array_final;

-- An equality with a `FixedArray` constant can match several `Decimal` keys, so it does not fix the prefix of the sorting key.
DROP TABLE IF EXISTS t_fixed_array_read_in_order;
CREATE TABLE t_fixed_array_read_in_order (a Array(Decimal(38, 18)), ts UInt32) ENGINE = MergeTree ORDER BY (a, ts);
INSERT INTO t_fixed_array_read_in_order VALUES (['1'], 20), (['1'], 30), (['1.000000000000000001'], 10), (['1.000000000000000001'], 20);
SELECT ts FROM t_fixed_array_read_in_order WHERE a = CAST([1.0], 'FixedArray(1, Float64)') ORDER BY ts LIMIT 1
SETTINGS optimize_read_in_order = 1, use_primary_key = 0, use_statistics_for_part_pruning = 0;
DROP TABLE t_fixed_array_read_in_order;

DROP TABLE IF EXISTS t_fixed_array_key_read_in_order;
CREATE TABLE t_fixed_array_key_read_in_order (a FixedArray(1, Decimal(38, 18)), ts UInt32) ENGINE = MergeTree ORDER BY (a, ts);
INSERT INTO t_fixed_array_key_read_in_order VALUES (['1'], 20), (['1'], 30), (['1.000000000000000001'], 10), (['1.000000000000000001'], 20);
SELECT ts FROM t_fixed_array_key_read_in_order WHERE a = [1.0] ORDER BY ts LIMIT 1
SETTINGS optimize_read_in_order = 1, use_primary_key = 0, use_statistics_for_part_pruning = 0;
DROP TABLE t_fixed_array_key_read_in_order;
