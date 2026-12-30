-- Tags: no-fasttest
-- no-fasttest: needs Tensor Engine

-- `EXPLAIN` shows the calls of Tensor Engine with their operators, and does not run it.

SET allow_experimental_fixed_array_type = 1, enable_analyzer = 1, fuse_tensor_functions = 1, optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0, log_queries = 1, allow_experimental_gpu_aggregation = 0, make_distributed_plan = 0;

DROP TABLE IF EXISTS tensors;
CREATE TABLE tensors (k UInt8, a FixedArray(300, Float32), b FixedArray(300, Float32), s FixedArray(4, Float32)) ENGINE = MergeTree ORDER BY k;
INSERT INTO tensors SELECT number, arrayMap(x -> x % 7, range(300)), arrayMap(x -> x % 5, range(300)), [1, 2, 3, number] FROM numbers(3);

SET log_comment = '06525_explain';

SELECT 'A chain of operators in one node';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT L2Norm(arraySlice(a * 2, 1, 256)) FROM tensors))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT 'The other formats';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN actions = 1, compact = 0, pretty = 0 SELECT L2Distance(a, b * 2) FROM tensors))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT countSubstrings(arrayStringConcat(groupArray(explain)), '"Operators": "mul × 2 → add') FROM (EXPLAIN actions = 1, json = 1 SELECT L2Distance(a, b * 2) FROM tensors);
SELECT 'Without a graph of several functions, and in a filter';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT softmax(a + b) FROM tensors))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%' SETTINGS fuse_tensor_functions = 0;
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT k FROM tensors WHERE L2Distance(a + b, b * 2) < 100))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT 'No calls';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT L2Distance(a, b) FROM tensors))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT 'A constant expression is not computed';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT softmax([1, 2, 3, 4]::FixedArray(4, Float32))))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT arrayMap(x -> softmax(x), [[1, 2], [3, 4]]::FixedArray(2, 2, Float32))))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT einsum('ij,jk->ik', [[1, 2], [3, 4]]::FixedArray(2, 2, Float32), [[1, 2], [3, 4]]::FixedArray(2, 2, Float32))))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT 'A loop with repeated operators';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT arrayFold((acc, x) -> (softmax(softmax(softmax(acc.1 * 2) * 2) * 2)::FixedArray(4, Float32), arrayPushBack(acc.2, acc.1)::Array(FixedArray(4, Float32))), materialize([1, 2, 3]::Array(UInt32)), (s, []::Array(FixedArray(4, Float32)))) FROM tensors))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT 'A scalar subquery is not executed';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN WITH (SELECT s * 2 AS x FROM tensors WHERE k = 1) AS doubled SELECT softmax(s + doubled) FROM tensors))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT (SELECT arraySum(softmax(s)) FROM tensors WHERE k = 1) + 1))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT 'Nor are the sets and `EXISTS`';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT k FROM tensors WHERE k IN (SELECT toUInt8(arraySum(softmax(s))) FROM tensors)))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';
SELECT replaceRegexpAll(line, '\\d{15,}_\\d{15,}', 'HASH') FROM (SELECT explain AS line, lagInFrame(explain) OVER (ORDER BY n) AS previous FROM (SELECT explain, rowNumberInAllBlocks() AS n FROM (EXPLAIN SELECT k FROM tensors WHERE EXISTS (SELECT softmax(s) FROM tensors)))) WHERE line LIKE '%Tensor Engine:%' OR previous LIKE '%Tensor Engine:%' OR line LIKE 'Scalar subquery%';

SELECT count() > 0 FROM (EXPLAIN PIPELINE SELECT softmax([1, 2, 3, 4]::FixedArray(4, Float32)), (SELECT s * 2 FROM tensors WHERE k = 1));
SELECT count() > 0 FROM (EXPLAIN SYNTAX SELECT softmax([1, 2, 3, 4]::FixedArray(4, Float32)), (SELECT s * 2 FROM tensors WHERE k = 1));
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT softmax([1, 2, 3, 4]::FixedArray(4, Float32)), (SELECT s * 2 FROM tensors WHERE k = 1));
SELECT count() > 0 FROM (EXPLAIN ESTIMATE SELECT softmax(s), (SELECT s * 2 FROM tensors WHERE k = 1) FROM tensors);

SET log_comment = '06525_analyze';
SELECT 'EXPLAIN ANALYZE runs the query';
SELECT count() > 0 FROM (EXPLAIN ANALYZE SELECT softmax(s), (SELECT s * 2 FROM tensors WHERE k = 1) FROM tensors);
SET log_comment = '';

SYSTEM FLUSH LOGS query_log;
SELECT log_comment, sum(ProfileEvents['TensorEngineCalls']) > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('06525_explain', '06525_analyze')
GROUP BY log_comment ORDER BY log_comment;

DROP TABLE tensors;
