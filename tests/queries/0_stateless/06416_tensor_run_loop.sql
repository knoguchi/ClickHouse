-- Tags: no-fasttest
-- no-fasttest: needs Tensor Engine

SET allow_experimental_tensor_type = 1;

DROP TABLE IF EXISTS weights;
CREATE TABLE weights (position UInt32, tensor Tensor(Float32)) ENGINE = MergeTree ORDER BY position;
INSERT INTO weights VALUES (0, ([2, 2], [2, 0, 0, 2]));

SELECT 'The number of steps differs between rows';
SELECT number, tensor_run('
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
    ([1, 2], [number, 1])::Tensor(Float32),
    ([1], [number])::Tensor(UInt32),
    ([1], [5 - number])::Tensor(UInt32),
    -- the largest elements are at 3, 2, 1, 0, 3
    ([5, 4], [0, 0, 0, 1, 0, 0, 1, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 1])::Tensor(Float32),
    ([0, 2], [])::Tensor(Float32)) AS res, toTypeName(res)
FROM numbers(6) ORDER BY number;

SELECT 'A loop can be cancelled';
SELECT tensor_run('(graph (per_row x Float32) (shared w Float32) (loop 4000000000 ((y x)) (next (matmul y w)) (collect (slice y 0 0 0))))',
    'weights', ([1, 2], [0, 0])::Tensor(Float32)) SETTINGS max_execution_time = 0.5; -- { serverError TIMEOUT_EXCEEDED }

SELECT 'Errors';
SELECT tensor_run('(graph (per_row x Float32) (shared w Float32) (loop 3 ((y x)) (next (matmul y w)) (collect (slice y 0 (size x 1) 1))))',
    'weights', ([1, 2], [0, 0])::Tensor(Float32)); -- { serverError BAD_ARGUMENTS }
SELECT tensor_run('(graph (per_row x Float32) (shared w Float32) (loop 3 ((y x)) (next y) (collect y)))',
    'weights', ([1, 2], [0, 0])::Tensor(Float32)); -- { serverError BAD_ARGUMENTS }

DROP TABLE weights;
