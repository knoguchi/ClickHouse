-- Tags: no-fasttest
-- no-fasttest: needs the tensor library

SET allow_experimental_fixed_array_type = 1;

DROP VIEW IF EXISTS result;
DROP TABLE IF EXISTS weights;
DROP TABLE IF EXISTS graphs;
DROP TABLE IF EXISTS inputs;

CREATE TABLE weights (position UInt32, tensor Array(Float32)) ENGINE = MergeTree ORDER BY position;
-- In two parts, not in the order of the positions.
INSERT INTO weights VALUES (1, [10, 20]);
INSERT INTO weights VALUES (0, [1, 0, 0, 1, 1, 1]);

CREATE TABLE graphs (name String, graph String) ENGINE = MergeTree ORDER BY name;
INSERT INTO graphs VALUES
('linear', '
(graph
  (per_row x Float32)
  (shared weights Float32 (3 2))
  (shared bias Float32 (2))
  (let* ((y (add (matmul x weights) bias)))
    (output y (top_k_indices y 1))))'),
('concat', '
(graph
  (shared weights Float32 (3 2))
  (shared bias Float32 (2))
  (per_row a UInt32)
  (per_row b UInt32)
  (output (concat a b 0)))');

SELECT 'Constants';
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2, 3]::FixedArray(3, Float32)) AS x, toTypeName(x);
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, currentDatabase() || '.weights', [[1, 2, 3], [4, 5, 6]]::FixedArray(2, 3, Float32)).1 AS x, toTypeName(x);
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2, 3]::Array(Float32)) AS x, toTypeName(x);
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [[1, 2, 3], [4, 5, 6]]::Array(FixedArray(3, Float32))).1 AS x, toTypeName(x);

SELECT 'Rows of fixed and of different shapes';
CREATE TABLE inputs (id UInt32, x Array(Array(Float32)), fixed FixedArray(3, Float32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO inputs VALUES
(1, [[1, 2, 3]], [1, 1, 1]), (2, [[4, 5, 6]], [2, 2, 2]), (3, [[1, 2, 3], [4, 5, 6]], [3, 3, 3]), (4, [], [4, 4, 4]), (5, [[7, 8, 9]], [5, 5, 5]);
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT id, tensorGraphEvaluate(graph, 'weights', x) AS y, toTypeName(y) FROM inputs WHERE id != 4 ORDER BY id;
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT id, tensorGraphEvaluate(graph, 'weights', x::Array(FixedArray(3, Float32))).1 FROM inputs ORDER BY id;
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT id, tensorGraphEvaluate(graph, 'weights', fixed).1 FROM inputs ORDER BY id;
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT count() FROM (SELECT tensorGraphEvaluate(graph, 'weights', x) AS y FROM inputs WHERE id > 100);

SELECT 'The same as einsum';
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT count(), countIf(tensorGraphEvaluate(graph, 'weights', v).1 != arrayMap((a, b) -> toFloat32(a + b), einsum('k,kj->j', v, [[1, 0], [0, 1], [1, 1]]::FixedArray(3, 2, Float32)), [10, 20]))
FROM (SELECT [number % 7, number % 5, number % 3]::FixedArray(3, Float32) AS v FROM numbers(100000));

SELECT 'Constants for many rows';
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT number, tensorGraphEvaluate(graph, 'weights', [1, 2, 3]::FixedArray(3, Float32)).1 FROM numbers(3) ORDER BY number;
-- Nothing is computed during planning, so the wrong size is not noticed.
SELECT count() > 0 FROM (EXPLAIN WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2]::Array(Float32)));

SELECT 'A number';
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (3 2)) (shared b Float32 (2)) (output (mul x b) (reduce_sum (mul x b) 0)))', 'weights', number::Float32) AS y, toTypeName(y) FROM numbers(2);

SELECT 'Growing state in a recursive query';
WITH RECURSIVE
    (SELECT graph FROM graphs WHERE name = 'concat') AS graph,
    r AS
    (
        SELECT 0::UInt32 AS step, []::Array(UInt32) AS state
        UNION ALL
        SELECT step + 1, tensorGraphEvaluate(graph, 'weights', state, [step * 10]::FixedArray(1, UInt32)).1 FROM r WHERE step < 4
    )
SELECT step, state FROM r ORDER BY step;

SELECT 'The cache follows the table';
CREATE VIEW result AS
SELECT tensorGraphEvaluate('
(graph
  (per_row x Float32)
  (shared weights Float32 (3 2))
  (shared bias Float32 (2))
  (output (add (matmul x weights) bias)))', 'weights', [1, 1, 1]::FixedArray(3, Float32)).1 AS y;
SELECT * FROM result;
SELECT * FROM result SETTINGS log_comment = '06504_cached';
ALTER TABLE weights UPDATE tensor = [100, 200] WHERE position = 1 SETTINGS mutations_sync = 2;
SELECT * FROM result SETTINGS log_comment = '06504_changed';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TensorWeightCacheHits'] > 0, ProfileEvents['TensorWeightCacheMisses'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06504_cached', '06504_changed') AND event_date >= yesterday()
ORDER BY log_comment;

SELECT 'Weights of 8-bit numbers';
-- `matmul` rounds `x` to 8 bits too. With 127 as the largest element, integers stay as they are.
CREATE TABLE weights_int8 (position UInt32, tensor Variant(Array(Float32), Array(Int8))) ENGINE = MergeTree ORDER BY position SETTINGS allow_suspicious_variant_types = 1;
INSERT INTO weights_int8 SELECT 0, [1, 2, 3, -128, 127, 0]::Array(Int8);
INSERT INTO weights_int8 SELECT 1, [1, 0.5, 2]::Array(Float32);
SELECT tensorGraphEvaluate('
(graph
  (shared weights Int8 (2 3))
  (shared scales Float32 (3))
  (per_row x Float32)
  (output (mul (matmul x weights) scales)
          (transpose weights 1 0)))', 'weights_int8', [127, -64]::FixedArray(2, Float32)) AS y, toTypeName(y);
DROP TABLE weights_int8;
-- Blocks of 34 bytes: the scale, which is 1 in the first column and 2 in the second one, and the numbers 0, 1, ..., 31.
CREATE TABLE weights_q8 (position UInt32, tensor Variant(Array(Float32), Array(UInt8))) ENGINE = MergeTree ORDER BY position SETTINGS allow_suspicious_variant_types = 1;
INSERT INTO weights_q8 SELECT 1, [10, 20]::Array(Float32);
INSERT INTO weights_q8 SELECT 0, arrayConcat([0, 60], range(32), [0, 64], range(32))::Array(UInt8);
CREATE VIEW result_q8 AS
SELECT tensorGraphEvaluate('
(graph
  (per_row x Float32)
  (per_row columns UInt32)
  (shared weights Q8_0 (32 2))
  (shared bias Float32 (2))
  (output (add (matmul x weights) bias) (dequantize (gather weights columns 1))))',
    'weights_q8', arrayMap(i -> i = 3, range(32))::FixedArray(32, Float32), [1]::FixedArray(1, UInt32)) AS y;
SELECT y.1, y.2, toTypeName(y) FROM result_q8 FORMAT Vertical;
SELECT tensorGraphEvaluate('(graph (per_row x Q8_0) (shared w Q8_0 (32 2)) (shared b Float32 (2)) (output (dequantize x)))', 'weights_q8', range(34)::Array(UInt8)); -- { serverError BAD_ARGUMENTS }
SELECT tensorGraphEvaluate('(graph (per_row i UInt32) (shared w Q8_0 (32 2)) (shared b Float32 (2)) (output (gather w i 1)))', 'weights_q8', [1]::Array(UInt32)); -- { serverError BAD_ARGUMENTS }
INSERT INTO weights_q8 VALUES (2, NULL);
SELECT * FROM result_q8; -- { serverError BAD_ARGUMENTS }
DROP VIEW result_q8;
DROP TABLE weights_q8;

SELECT 'Errors';
SELECT tensorGraphEvaluate('(graph)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT tensorGraphEvaluate('nonsense', 'weights'); -- { serverError BAD_ARGUMENTS }
SELECT tensorGraphEvaluate('nonsense', 'no_such_table'); -- { serverError UNKNOWN_TABLE }
SELECT tensorGraphEvaluate(name, 'weights') FROM graphs; -- { serverError ILLEGAL_COLUMN }
SELECT tensorGraphEvaluate((SELECT graph FROM graphs WHERE name = 'none'), 'weights'); -- { serverError BAD_ARGUMENTS }
SELECT tensorGraphEvaluate(1, 'weights'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT tensorGraphEvaluate('nonsense', 'graphs'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (3 2)) (output (matmul x w)))', 'weights', [1, 2, 3]::Array(Float32)); -- { serverError BAD_ARGUMENTS }
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (3 2)) (shared b Float32 (3)) (output (matmul x w)))', 'weights', [1, 2, 3]::Array(Float32)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (3 2)) (shared b Float32) (output (matmul x w)))', 'weights', [1, 2, 3]::Array(Float32)); -- { serverError BAD_ARGUMENTS }
SELECT tensorGraphEvaluate('(graph (per_row x Float32) (shared w Float32 (3 2)) (shared b Int8 (8)) (output (matmul x w)))', 'weights', [1, 2, 3]::Array(Float32)); -- { serverError BAD_ARGUMENTS }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2, 3]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', NULL); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2, 3]::FixedArray(3, Float64)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2]::FixedArray(2, Float32)); -- { serverError BAD_ARGUMENTS }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2]::Array(Float32)); -- { serverError BAD_ARGUMENTS }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [[1, 2, 3], [4, 5]]::Array(Array(Float32))); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensorGraphEvaluate(graph, 'weights', [1, 2, 3]::FixedArray(3, Float32)) SETTINGS allow_experimental_fixed_array_type = 0; -- { serverError SUPPORT_IS_DISABLED }
INSERT INTO weights VALUES (1, [10, 20]);
SELECT * FROM result; -- { serverError BAD_ARGUMENTS }
DROP TABLE weights;
CREATE TABLE weights (position UInt32, tensor Array(Float32)) ENGINE = Memory;
SELECT * FROM result; -- { serverError BAD_ARGUMENTS }
DROP TABLE weights;
CREATE TABLE weights (position UInt32, tensor FixedArray(2, Float32)) ENGINE = MergeTree ORDER BY position;
SELECT * FROM result; -- { serverError BAD_ARGUMENTS }

DROP VIEW result;
DROP TABLE weights;
DROP TABLE graphs;
DROP TABLE inputs;
