SET allow_experimental_fixed_array_type = 1;

-- A called function aliases a scalar identifier to the name of a function: the analyzer still calls the outer function `g`.
WITH x -> a[i] AS g, x -> ((x AS g) + g(0)) AS f SELECT arrayMap(i -> a[i] + f(0), [1, 2]) FROM (SELECT [1, 2] AS a, 1 AS i);
-- The same alias directly inside a lambda function.
WITH x -> a[i] AS g SELECT arrayMap(i -> a[i] + arraySum(arrayMap(x -> (x AS g) + g(0), [0])), [1, 2]) FROM (SELECT [1, 2] AS a, 1 AS i);
-- A function passed as the argument with the alias still hides the outer function.
WITH x -> a[i] AS g, (h, y) -> (length(arrayMap(h AS g, [y])) + g(y)) AS f SELECT arrayMap(i -> a[i] + f((z -> 7), 5), [1, 2]) FROM (SELECT [1, 2] AS a, 1 AS i);

-- `arrayFold` with a `FixedArray` accumulator.
SELECT arrayFold((acc, x) -> [1, 2]::FixedArray(2, UInt8), [1], [0, 0]::FixedArray(2, UInt8)) AS r, toTypeName(r);
SELECT arrayFold((acc, x) -> [1, 2]::Array(UInt8), [1], [0, 0]::Array(UInt8)) AS r, toTypeName(r);
SELECT arrayFold((acc, x) -> arrayMap(y -> y + x, acc), [1, 2]::FixedArray(2, UInt64), materialize([0, 10]::FixedArray(2, UInt64))) AS r, toTypeName(r);
SELECT arrayFold((acc, x) -> acc + x, [1, 2, 3]::FixedArray(3, UInt64), 0::UInt64);
SELECT arrayFold((acc, x, y) -> acc + x * y, [1, 2]::FixedArray(2, UInt64), materialize([3, 4]::FixedArray(2, UInt64)), 0::UInt64);
-- The elements of a multidimensional `FixedArray` keep their type.
SELECT arrayFold((acc, x) -> toTypeName(x), [[1, 2]]::FixedArray(1, FixedArray(2, UInt8)), '');
SELECT arrayFold((acc, x) -> acc + length(x), materialize([[1, 2], [3, 4]]::FixedArray(2, FixedArray(2, UInt8))), 0::UInt64);
