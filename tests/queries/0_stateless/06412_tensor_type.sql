SELECT 'The setting';
SET allow_experimental_tensor_type = 0;
CREATE TABLE tensors (x Tensor(Float32, [2])) ENGINE = Memory; -- { serverError ILLEGAL_COLUMN }
SELECT [1, 2]::Tensor(Float32, [2]); -- { serverError ILLEGAL_COLUMN }
SELECT [[1, 2]::Tensor(Float32, [2])]; -- { serverError ILLEGAL_COLUMN }
SET allow_experimental_tensor_type = 1;

SELECT 'The type';
SELECT [1, 2]::Tensor(Float32, [2]) AS x, toTypeName(x);
SELECT [[1, 2, 3], [4, 5, 6]]::Tensor(Float64, [2, 3]) AS x, toTypeName(x);
SELECT [[[1], [2]]]::Tensor(Float32, [1, 2, 1]) AS x, toTypeName(x);
SELECT CAST([1, 2] AS Tensor(Float32)); -- { serverError NOT_IMPLEMENTED }
SELECT CAST([1, 2] AS Tensor); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT CAST([1, 2] AS Tensor(Int32, [2])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST([1, 2], 'Tensor(Float32, [])'); -- { serverError SYNTAX_ERROR }
SELECT CAST([1, 2] AS Tensor(Float32, [0])); -- { serverError BAD_ARGUMENTS }
SELECT CAST([1, 2] AS Tensor(Float32, [-2])); -- { serverError UNEXPECTED_AST_STRUCTURE }
SELECT CAST([1, 2], 'Tensor(Float32, 2)'); -- { serverError SYNTAX_ERROR }
SELECT CAST([1, 2] AS Tensor(Float32, [1000000000])); -- { serverError TOO_LARGE_ARRAY_SIZE }
SELECT CAST([1, 2] AS Tensor(Float32, [4294967296, 4294967296])); -- { serverError TOO_LARGE_ARRAY_SIZE }

SELECT 'Casts';
SELECT [0.5, 1e10, -0.0]::Tensor(Float32, [3])::Array(Float32);
SELECT [[1, 2], [3, 4]]::Tensor(Float32, [2, 2])::Array(Array(Float64));
SELECT '[[1,2],[3,4]]'::Tensor(Float32, [2, 2]);
SELECT [[1, 2], [3, 4]]::Tensor(Float32, [2, 2])::String;
SELECT [nan, inf, -inf]::Tensor(Float64, [3]);
SELECT [1, 2, 3]::Tensor(Float32, [2]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT []::Tensor(Float32, [2]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT [[1, 2], [3]]::Tensor(Float32, [2, 2]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT '[1,2,3]'::Tensor(Float32, [2]); -- { serverError SIZES_OF_ARRAYS_DONT_MATCH }
SELECT materialize([1, 2])::Tensor(Float32, [1, 2]); -- { serverError TYPE_MISMATCH }
SELECT materialize(1)::Tensor(Float32, [1]); -- { serverError TYPE_MISMATCH }
SELECT [1, NULL]::Tensor(Float32, [2]); -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT [1, 2]::Tensor(Float32, [2])::Tensor(Float64, [2]); -- { serverError TYPE_MISMATCH }
SELECT [1, 2]::Tensor(Float32, [2])::Tensor(Float32, [2, 1]); -- { serverError TYPE_MISMATCH }
SELECT accurateCastOrNull([1, 2], 'Tensor(Float32, [2])'), accurateCastOrNull([1, 2, 3], 'Tensor(Float32, [2])');
SELECT accurateCastOrNull(arrayJoin([['1', '2'], ['1', 'x'], ['3', '4']]), 'Tensor(Float32, [2])');
SELECT accurateCastOrNull('[1,2,3]', 'Tensor(Float32, [2])'), accurateCastOrNull('[1,2]', 'Tensor(Float32, [2])'), accurateCastOrNull(1, 'Tensor(Float32, [2])');
SELECT CAST(if(number = 1, NULL, '[1,2]') AS Nullable(Tensor(Float32, [2]))) FROM numbers(3);

SELECT 'Tables';
DROP TABLE IF EXISTS tensors;
CREATE TABLE tensors (id UInt64, x Tensor(Float32, [2, 2]), y Nullable(Tensor(Float64, [2]))) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = 0;
INSERT INTO tensors VALUES (1, [[1, 2], [3, 4]], [5, 6]), (2, [[5, 6], [7, 8]], NULL);
INSERT INTO tensors (id) VALUES (3);
INSERT INTO tensors SELECT number, [[number, 1], [2, 3]], [number, number] FROM numbers(4, 2);
INSERT INTO tensors VALUES (6, [[1, 2], [3]], NULL); -- { error SIZES_OF_ARRAYS_DONT_MATCH }
INSERT INTO tensors FORMAT JSONEachRow {"id": 7, "x": [[1, 2], [3, 4]], "y": [0.5, 1.5]} {"id": 8, "x": [[1, 1], [1, 1]], "y": null};

SELECT * FROM tensors ORDER BY id;
OPTIMIZE TABLE tensors FINAL;
SELECT * FROM tensors ORDER BY id;
SELECT id FROM tensors WHERE y IS NULL ORDER BY id;
SELECT * FROM tensors WHERE id = 1 FORMAT JSONEachRow;
SELECT * FROM tensors WHERE id = 1 FORMAT CSV;
SELECT * FROM tensors WHERE id <= 2 ORDER BY id FORMAT Values;
SELECT '';
SELECT hex(x) FROM (SELECT x FROM tensors WHERE id = 1) FORMAT Null; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT argMin(x, id), argMax(y, id) FROM tensors;
SELECT groupArray(y) FROM (SELECT y FROM tensors ORDER BY id);
SELECT x FROM tensors ORDER BY x; -- { serverError ILLEGAL_COLUMN }
SELECT count() FROM (SELECT x FROM tensors GROUP BY x);
SELECT x = x FROM tensors; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE tensors_key (x Tensor(Float32, [2])) ENGINE = MergeTree ORDER BY x; -- { serverError DATA_TYPE_CANNOT_BE_USED_IN_KEY }
DROP TABLE tensors;

SELECT 'Inside of other types';
SELECT [[1, 2]::Tensor(Float32, [2]), [3, 4]::Tensor(Float32, [2])] AS x, toTypeName(x);
SELECT ([1, 2]::Tensor(Float32, [2]), 'a') AS x, toTypeName(x);
SELECT [1, 2]::Tensor(Float32, [2])::Dynamic AS x, dynamicType(x);
SELECT map('a', [1, 2]::Tensor(Float32, [2])) AS x;
SELECT [1, 2]::Tensor(Float32, [2])::LowCardinality(Tensor(Float32, [2])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'ALTER';
CREATE TABLE tensors (id UInt64, x Array(Float32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tensors VALUES (1, [1, 2]), (2, [3, 4]);
ALTER TABLE tensors MODIFY COLUMN x Tensor(Float32, [2]);
ALTER TABLE tensors ADD COLUMN y Tensor(Float64, [1, 2]) DEFAULT [[id, 1]];
SELECT *, toTypeName(x) FROM tensors ORDER BY id;
ALTER TABLE tensors MODIFY COLUMN x Array(Float32);
SELECT *, toTypeName(x) FROM tensors ORDER BY id;
DROP TABLE tensors;

SELECT 'Joins and extremes';
SELECT a.number, x FROM numbers(3) AS a LEFT JOIN (SELECT number, [number, 1]::Tensor(Float32, [2]) AS x FROM numbers(1, 1)) AS b USING (number) ORDER BY number;
SELECT [number, 1]::Tensor(Float32, [2]) AS x FROM numbers(2) SETTINGS extremes = 1 FORMAT TSV;
SELECT arrayJoin([1, 2]), x FROM (SELECT [number, 1]::Tensor(Float32, [2]) AS x FROM numbers(2)) ORDER BY ALL; -- { serverError ILLEGAL_COLUMN }
SELECT 'x', x FROM (SELECT [number, 1]::Tensor(Float32, [2]) AS x FROM numbers(2) ORDER BY number) ARRAY JOIN [1, 2] AS i;

SELECT 'Compact parts and Memory';
CREATE TABLE tensors (id UInt64, x Tensor(Float32, [3])) ENGINE = MergeTree ORDER BY id SETTINGS min_bytes_for_wide_part = '1G';
INSERT INTO tensors SELECT number, [number, number + 1, number + 2] FROM numbers(1000);
SELECT count(), sum(arraySum(x::Array(Float32))) FROM tensors WHERE id % 2;
CREATE TABLE tensors_memory (x Tensor(Float32, [3])) ENGINE = Memory SETTINGS compress = 1;
INSERT INTO tensors_memory SELECT x FROM tensors;
SELECT sum(arraySum(x::Array(Float32))) FROM tensors_memory;
DROP TABLE tensors_memory;
DROP TABLE tensors;

SELECT 'Query parameters';
SET param_t = '[1,2]';
SELECT {t:Tensor(Float32, [2])} AS x, toTypeName(x);
