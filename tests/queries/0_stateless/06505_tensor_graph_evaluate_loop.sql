-- Tags: no-fasttest
-- no-fasttest: needs the tensor library

SET allow_experimental_fixed_array_type = 1;

DROP TABLE IF EXISTS weights;
CREATE TABLE weights (position UInt32, tensor Array(Float32)) ENGINE = MergeTree ORDER BY position;
INSERT INTO weights VALUES (0, [2, 0, 0, 2]);

SELECT 'The number of steps differs between rows';
SELECT number, tensorGraphEvaluate('
(graph
  (per_row x Float32)
  (per_row stop UInt32)
  (per_row limit UInt32)
  (per_row table Float32)
  (per_row none Float32)
  (shared w Float32 (2 2))
  (loop limit ((state x) (history none))
    (let* ((new (matmul state w))
           (row (slice table 0 (size history 0) 1))
           (position (reshape (top_k_indices row 1) _)))
      (next new (concat history new 0))
      (until (contains stop position))
      (collect new position))))', 'weights',
    [[number, 1]]::FixedArray(1, 2, Float32),
    [number]::FixedArray(1, UInt32),
    (5 - number)::UInt32,
    -- the largest elements are at 3, 2, 1, 0, 3
    [[0, 0, 0, 1], [0, 0, 1, 0], [0, 1, 0, 0], [1, 0, 0, 0], [0, 0, 0, 1]]::FixedArray(5, 4, Float32),
    []::Array(FixedArray(2, Float32))) AS res, toTypeName(res)
FROM numbers(6) ORDER BY number;

SELECT 'A loop can be cancelled';
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (loop 4000000000 ((y x)) (next (matmul y w)) (collect (slice y 0 0 0))))',
    'weights', [[0, 0]]::FixedArray(1, 2, Float32)) SETTINGS max_execution_time = 0.5; -- { serverError TIMEOUT_EXCEEDED }

SELECT 'Errors';
-- The slice is out of the tensor, which is known from the types here, and only from the data there.
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (loop 3 ((y x)) (next (matmul y w)) (collect (slice y 0 (size x 1) 1))))',
    'weights', [[0, 0]]::FixedArray(1, 2, Float32)); -- { serverError BAD_ARGUMENTS }
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (loop 3 ((y x)) (next (matmul y w)) (collect (slice y 0 (size x 1) 1))))',
    'weights', [[0, 0]]::Array(Array(Float32))); -- { serverError BAD_ARGUMENTS }
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (loop 3 ((y x)) (next y) (collect y)))',
    'weights', [[0, 0]]::FixedArray(1, 2, Float32)); -- { serverError BAD_ARGUMENTS }

DROP TABLE weights;
