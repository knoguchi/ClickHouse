-- Tags: no-fasttest
-- no-fasttest: needs Tensor Engine

SET allow_experimental_tensor_type = 1;

DROP TABLE IF EXISTS weights;
DROP TABLE IF EXISTS graphs;
DROP TABLE IF EXISTS inputs;

CREATE TABLE weights (position UInt32, tensor Tensor(Float32)) ENGINE = MergeTree ORDER BY position;
-- In two parts, not in the order of the positions.
INSERT INTO weights VALUES (1, ([2], [10, 20]));
INSERT INTO weights VALUES (0, ([3, 2], [1, 0, 0, 1, 1, 1]));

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
SELECT tensor_run((SELECT graph FROM graphs WHERE name = 'linear'), 'weights', ([3], [1, 2, 3])::Tensor(Float32)) AS x, toTypeName(x);
SELECT tensor_run((SELECT graph FROM graphs WHERE name = 'linear'), currentDatabase() || '.weights', [[1, 2, 3], [4, 5, 6]]::Tensor(Float32, [2, 3])).1;

SELECT 'Rows of different shapes';
CREATE TABLE inputs (id UInt32, x Tensor(Float32), fixed Tensor(Float32, [3])) ENGINE = MergeTree ORDER BY id;
INSERT INTO inputs VALUES
(1, ([3], [1, 2, 3]), [1, 1, 1]), (2, ([3], [4, 5, 6]), [2, 2, 2]), (3, ([2, 3], [1, 2, 3, 4, 5, 6]), [3, 3, 3]),
(4, ([0, 3], []), [4, 4, 4]), (5, ([3], [7, 8, 9]), [5, 5, 5]);
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph
SELECT id, tensor_run(graph, 'weights', x) AS y, y.1.shape FROM inputs WHERE id != 4 ORDER BY id;
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph
SELECT id, tensor_run(graph, 'weights', fixed).1 FROM inputs ORDER BY id;
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph
SELECT id, tensor_run(graph, 'weights', fixed::Nullable(Tensor(Float32, [3]))).1 FROM inputs WHERE id = 1;
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph
SELECT count() FROM (SELECT tensor_run(graph, 'weights', x) AS y FROM inputs WHERE id > 100);

SELECT 'Constants for many rows';
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph
SELECT number, tensor_run(graph, 'weights', ([3], [1, 2, 3])::Tensor(Float32)).1 FROM numbers(3) ORDER BY number;
-- Nothing is computed during planning, so the wrong input is not noticed.
SELECT count() > 0 FROM (EXPLAIN WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', ([3], [1, 2])::Tensor(Float32)));

SELECT 'Growing state in a recursive query';
WITH RECURSIVE
    (SELECT graph FROM graphs WHERE name = 'concat') AS graph,
    r AS
    (
        SELECT 0::UInt32 AS step, ([0], [])::Tensor(UInt32) AS state
        UNION ALL
        SELECT step + 1, tensor_run(graph, 'weights', state, ([1], [step * 10])::Tensor(UInt32)).1 FROM r WHERE step < 4
    )
SELECT step, state FROM r ORDER BY step;

SELECT 'The cache follows the table';
CREATE VIEW result AS
SELECT tensor_run('
(graph
  (per_row x Float32)
  (shared weights Float32 (3 2))
  (shared bias Float32 (2))
  (output (add (matmul x weights) bias)))', 'weights', ([3], [1, 1, 1])::Tensor(Float32)).1 AS y;
SELECT * FROM result;
SELECT * FROM result SETTINGS log_comment = '06414_cached';
ALTER TABLE weights UPDATE tensor = ([2], [100, 200])::Tensor(Float32) WHERE position = 1 SETTINGS mutations_sync = 2;
SELECT * FROM result SETTINGS log_comment = '06414_changed';
SYSTEM FLUSH LOGS query_log;
SELECT log_comment, ProfileEvents['TensorWeightCacheHits'] > 0, ProfileEvents['TensorWeightCacheMisses'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06414_cached', '06414_changed')
ORDER BY log_comment;

SELECT 'Weights of 8-bit numbers';
-- `matmul` rounds `x` to 8 bits too. With 127 as the largest element, integers stay as they are.
CREATE TABLE weights_int8 (position UInt32, tensor Variant(Tensor(Float32), Tensor(Int8))) ENGINE = MergeTree ORDER BY position SETTINGS allow_suspicious_variant_types = 1;
INSERT INTO weights_int8 SELECT 0, ([2, 3], [1, 2, 3, -128, 127, 0])::Tensor(Int8);
INSERT INTO weights_int8 SELECT 1, ([3], [1, 0.5, 2])::Tensor(Float32);
SELECT tensor_run('
(graph
  (shared weights Int8 (2 3))
  (shared scales Float32 (3))
  (per_row x Float32)
  (output (mul (matmul x weights) scales)
          (transpose weights 1 0)))', 'weights_int8', ([2], [127, -64])::Tensor(Float32)) AS y, toTypeName(y);
DROP TABLE weights_int8;
-- The scale is 1 in the first column and 2 in the second one, and the numbers are 0, 1, ..., 31.
CREATE TABLE weights_q8 (position UInt32, tensor Variant(Tensor(Float32), Tensor(Q8_0))) ENGINE = MergeTree ORDER BY position SETTINGS allow_suspicious_variant_types = 1;
INSERT INTO weights_q8 SELECT 1, ([2], [10, 20])::Tensor(Float32);
INSERT INTO weights_q8 SELECT 0, ([32, 2], arrayConcat([0, 60], range(32), [0, 64], range(32)))::Tensor(Q8_0);
CREATE VIEW result_q8 AS
SELECT tensor_run('
(graph
  (per_row x Float32)
  (per_row columns UInt32)
  (shared weights Q8_0 (32 2))
  (shared bias Float32 (2))
  (let* ((chosen (gather weights columns 1)))
    (output (add (matmul x weights) bias) chosen (dequantize chosen))))', 'weights_q8', ([32], arrayMap(i -> i = 3, range(32)))::Tensor(Float32), ([1], [1])::Tensor(UInt32)) AS y;
SELECT y.1, y.2, y.3, toTypeName(y) FROM result_q8 FORMAT Vertical;
SELECT tensor_run('
(graph
  (per_row x Q8_0)
  (shared weights Q8_0 (32 2))
  (shared bias Float32 (2))
  (output (dequantize x)))', 'weights_q8', ([32, 1], range(33))::Tensor(Q8_0)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
INSERT INTO weights_q8 VALUES (2, NULL);
SELECT * FROM result_q8; -- { serverError BAD_ARGUMENTS }
DROP VIEW result_q8;
DROP TABLE weights_q8;

SELECT 'Errors';
SELECT tensor_run('(graph)'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT tensor_run('nonsense', 'weights'); -- { serverError BAD_ARGUMENTS }
SELECT tensor_run('nonsense', 'no_such_table'); -- { serverError UNKNOWN_TABLE }
SELECT tensor_run(name, 'weights') FROM graphs; -- { serverError ILLEGAL_COLUMN }
SELECT tensor_run((SELECT graph FROM graphs WHERE name = 'none'), 'weights'); -- { serverError BAD_ARGUMENTS }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', if(id = 1, NULL, fixed)) FROM inputs; -- { serverError BAD_ARGUMENTS }
SELECT tensor_run(1, 'weights'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT tensor_run('nonsense', 'graphs'); -- { serverError NO_SUCH_COLUMN_IN_TABLE }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights'); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', [1, 2, 3]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', NULL); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', ([3], [1, 2, 3])::Tensor(Float64)); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', ([2], [1, 2])::Tensor(Float32)); -- { serverError BAD_ARGUMENTS }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', ([3], [1, 2])::Tensor(Float32)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', ([4294967296, 4294967296], [])::Tensor(Float32)); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
WITH (SELECT graph FROM graphs WHERE name = 'linear') AS graph SELECT tensor_run(graph, 'weights', ([3], [1, 2, 3])::Tensor(Float32)) SETTINGS allow_experimental_tensor_type = 0; -- { serverError SUPPORT_IS_DISABLED, ILLEGAL_COLUMN }
INSERT INTO weights VALUES (1, ([2], [10, 20]));
SELECT * FROM result; -- { serverError BAD_ARGUMENTS }
DROP TABLE weights;
CREATE TABLE weights (position UInt32, tensor Tensor(Float32)) ENGINE = Memory;
SELECT * FROM result; -- { serverError BAD_ARGUMENTS }
DROP TABLE weights;
CREATE TABLE weights (position UInt32, tensor Tensor(Float32, [2])) ENGINE = MergeTree ORDER BY position;
SELECT * FROM result; -- { serverError BAD_ARGUMENTS }

DROP VIEW result;
DROP TABLE weights;
DROP TABLE graphs;
DROP TABLE inputs;
