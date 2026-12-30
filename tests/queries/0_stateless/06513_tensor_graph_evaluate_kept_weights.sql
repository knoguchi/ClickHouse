-- Tags: no-fasttest
-- no-fasttest: needs Tensor Engine

-- On a GPU, the weights stay in its memory for the next query. That must not mix up graphs or versions of the weights.

SET allow_experimental_fixed_array_type = 1;

DROP TABLE IF EXISTS weights;
CREATE TABLE weights (position UInt32, tensor Array(Float32)) ENGINE = MergeTree ORDER BY position;
INSERT INTO weights VALUES (0, [1, 0, 0, 1]);

SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (output (matmul x w)))', 'weights', [number, 1]::FixedArray(2, Float32)).1 FROM numbers(2);
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (output (matmul x w)))', 'weights', [number, 1]::FixedArray(2, Float32)).1 FROM numbers(2);

SELECT 'Kept on the GPU, if there is one';
SELECT value >= 16
    OR (SELECT value != '1' FROM system.build_options WHERE name = 'USE_GPU')
    OR (SELECT value = '0' FROM system.server_settings WHERE name = 'enable_tensor_engine_gpu')
FROM system.metrics WHERE metric = 'TensorEngineGPUWeightBytes';

SELECT 'Another graph, also in the same query';
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (output (exp (mul (matmul x w) 0))))', 'weights', [number, 1]::FixedArray(2, Float32)).1 FROM numbers(2);
SELECT
    tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (output (matmul x w)))', 'weights', [number, 1]::FixedArray(2, Float32)).1,
    tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (4 1)) (output (matmul (concat x x 0) w)))', 'weights', [number, 1]::FixedArray(2, Float32)).1
FROM numbers(2);

SELECT 'A graph that does not fit the weights';
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 3)) (output (matmul x w)))', 'weights', [1, 1]::FixedArray(2, Float32)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (output (matmul x w)))', 'weights', [number, 1]::FixedArray(2, Float32)).1 FROM numbers(2);

SELECT 'Other weights';
TRUNCATE TABLE weights;
INSERT INTO weights VALUES (0, [10, 0, 0, 10]);
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (2 2)) (output (matmul x w)))', 'weights', [number, 1]::FixedArray(2, Float32)).1 FROM numbers(2);

DROP TABLE weights;
