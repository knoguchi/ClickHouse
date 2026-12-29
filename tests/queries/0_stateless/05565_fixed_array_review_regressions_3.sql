-- Regressions for `FixedArray`: a constant `FixedArray` captured by a lambda function,
-- and dynamic subcolumns of `FixedArray(N, JSON)` and `FixedArray(N, Dynamic)`.

SET allow_experimental_fixed_array_type = 1;

SELECT '-- captured constant FixedArray';
SELECT arrayMap(r -> defaultValueOfArgumentType(r), CAST('[[1, 2], [3, 4]]', 'FixedArray(2, 2, UInt8)')) AS r, toTypeName(r);
SELECT arrayMap(r -> defaultValueOfArgumentType(r), materialize(CAST('[[1, 2], [3, 4]]', 'FixedArray(2, 2, UInt8)'))) AS r;
SELECT arrayMap(r -> defaultValueOfArgumentType(r), CAST('[[1, 2], [3, 4]]', 'FixedArray(2, 2, UInt8)')) AS mm GROUP BY 1 WITH ROLLUP ORDER BY ALL;

SELECT '-- dynamic subcolumns';
SELECT getSubcolumn(CAST(['{"x":1}', '{"x":2}'], 'FixedArray(2, JSON)'), 'x') AS r, toTypeName(r);
SELECT CAST(['{"x":1}', '{"x":2}'], 'FixedArray(2, JSON)') AS a, a.x;

DROP TABLE IF EXISTS t_fixed_array_json;
CREATE TABLE t_fixed_array_json (a FixedArray(2, JSON), d FixedArray(2, Dynamic)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_fixed_array_json VALUES (['{"x":1,"y":"a"}', '{"x":2}'], [1, 'a']);
SELECT a.x, a.y, toTypeName(a.x), d.Int64, d.String, toTypeName(d.Int64) FROM t_fixed_array_json;
SELECT a.x FROM t_fixed_array_json;
DROP TABLE t_fixed_array_json;
