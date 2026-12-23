-- Tags: no-fasttest
-- no-fasttest: needs Tensor Engine

SET allow_experimental_tensor_type = 1;

SELECT 'Constants';
SELECT matmul([1, 2, 3]::Tensor(Float32, [3]), [[1, 0], [0, 1], [1, 1]]::Tensor(Float32, [3, 2])) AS x, toTypeName(x);
SELECT matmul([[1, 2], [3, 4]]::Tensor(Float64, [2, 2]), [[5, 6], [7, 8]]::Tensor(Float64, [2, 2])) AS x, toTypeName(x);

SELECT 'Inference with shared weights';
DROP TABLE IF EXISTS inference_data;
DROP TABLE IF EXISTS model;
CREATE TABLE inference_data (id UInt64, features Tensor(Float32, [3])) ENGINE = MergeTree ORDER BY id;
CREATE TABLE model (version UInt32, weights Tensor(Float32, [3, 2])) ENGINE = MergeTree ORDER BY version;
INSERT INTO inference_data SELECT number, [number, 1, 2] FROM numbers(5);
INSERT INTO model VALUES (1, [[1, 0], [0, 1], [1, 1]]), (2, [[2, 0], [0, 2], [2, 2]]);

SELECT id, matmul(features, (SELECT weights FROM model WHERE version = 1)) AS prediction FROM inference_data ORDER BY id;
WITH (SELECT weights FROM model WHERE version = 2) AS weights SELECT id, matmul(features, weights) AS prediction FROM inference_data ORDER BY id;

SELECT 'Weights in every row';
SELECT id, version, matmul(features, weights) FROM inference_data CROSS JOIN model WHERE id < 2 ORDER BY id, version;

SELECT 'Constant features';
SELECT version, matmul([1, 1, 1]::Tensor(Float32, [3]), weights) FROM model ORDER BY version;

SELECT 'NULL';
SELECT number, matmul(if(number = 1, NULL, [number, 1])::Nullable(Tensor(Float32, [2])), [[1], [10]]::Tensor(Float32, [2, 1])) AS x, toTypeName(x)
FROM numbers(3) ORDER BY number;
SELECT number, matmul(if(number = 1, NULL, '[' || number || ',1]')::Nullable(Tensor(Float32, [2])), [[1], [10]]::Tensor(Float32, [2, 1])) AS x, toTypeName(x)
FROM numbers(3) ORDER BY number;
SELECT id, matmul(features, (SELECT weights FROM model WHERE version = 3)) AS x, toTypeName(x) FROM inference_data ORDER BY id LIMIT 2;
SELECT matmul(NULL, [[1], [10]]::Tensor(Float32, [2, 1]));

SELECT 'The old analyzer';
SELECT id, matmul(features, (SELECT weights FROM model WHERE version = 1)) AS prediction FROM inference_data ORDER BY id SETTINGS enable_analyzer = 0;

SELECT 'No rows';
SELECT matmul(features, (SELECT weights FROM model WHERE version = 1)) FROM inference_data WHERE id > 100;

SELECT 'Errors';
SELECT matmul([1, 2]::Tensor(Float32, [2]), [[1], [2], [3]]::Tensor(Float32, [3, 1])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT matmul([1, 2]::Tensor(Float32, [2]), [[1], [2]]::Tensor(Float64, [2, 1])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT matmul([1, 2]::Tensor(Float32, [2]), [1, 2]::Tensor(Float32, [2])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT matmul([1, 2], [[1], [2]]::Tensor(Float32, [2, 1])); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT matmul(features, [[1], [2]]::Tensor(Float32, [2, 1])) FROM inference_data WHERE id > 100; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'Many rows, compared with a computation on arrays';
WITH [[1, 0.5], [2, -1], [0.25, 4]] AS w
SELECT count(), countIf(matmul([number, number % 7, 3]::Tensor(Float64, [3]), w::Tensor(Float64, [3, 2]))::Array(Float64)
    = [number * 1 + (number % 7) * 2 + 3 * 0.25, number * 0.5 - (number % 7) + 3 * 4])
FROM numbers(200000);

SELECT 'Distributed';
SELECT id, matmul(features, (SELECT weights FROM model WHERE version = 1)) AS prediction FROM remote('127.0.0.{1,2}', currentDatabase(), inference_data) WHERE id < 2 ORDER BY id;
SELECT DISTINCT matmul([1, 2]::Tensor(Float32, [2]), [[1.1], [2.7]]::Tensor(Float32, [2, 1]))::Array(Float32) FROM remote('127.0.0.{2,3}', system.one);

SELECT 'JOIN, without copying the repeated tensors and with it';
CREATE TABLE layers (layer UInt8, w Tensor(Float32, [2, 2])) ENGINE = MergeTree ORDER BY layer;
INSERT INTO layers VALUES (1, [[1, 0], [0, 1]]), (2, [[0, 1], [1, 0]]), (3, [[1, 1], [1, 1]]);
CREATE TABLE tokens (t UInt8, layer UInt8, x Tensor(Float32, [2])) ENGINE = MergeTree ORDER BY t;
INSERT INTO tokens VALUES (0, 1, [1, 2]), (1, 2, [3, 4]), (2, 1, [5, 6]), (3, 3, [7, 8]), (4, 1, [9, 10]), (5, 2, [11, 12]), (6, 4, [13, 14]);
SELECT t, matmul(x, w) FROM layers INNER JOIN tokens ON layers.layer = tokens.layer ORDER BY t SETTINGS enable_lazy_columns_replication = 1;
SELECT t, matmul(x, w) FROM layers INNER JOIN tokens ON layers.layer = tokens.layer ORDER BY t SETTINGS enable_lazy_columns_replication = 0;
SELECT t, matmul(x, w) FROM tokens INNER JOIN layers ON layers.layer = tokens.layer ORDER BY t;
SELECT t, matmul(x, w) FROM layers RIGHT JOIN tokens ON layers.layer = tokens.layer ORDER BY t SETTINGS join_use_nulls = 1;
-- Both arguments are repeated by the same rows, and one of them is constant.
SELECT t, matmul(w, w), matmul([1, 2]::Tensor(Float32, [2]), w) FROM layers INNER JOIN tokens ON layers.layer = tokens.layer ORDER BY t;
SELECT n, matmul(x, w) FROM (SELECT x, w, arrayJoin([1, 2]) AS n FROM tokens INNER JOIN layers ON layers.layer = tokens.layer WHERE t < 2) ORDER BY n, x::String;
DROP TABLE layers;
DROP TABLE tokens;

DROP TABLE inference_data;
DROP TABLE model;
