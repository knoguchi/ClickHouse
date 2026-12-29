SET allow_experimental_fixed_array_type = 1;

-- The probes of `IN` that convert to an array in other ways than from `Array` or `FixedArray` (`Map`, `QBit`, a tuple of
-- arrays converting to a `Map`) and whose array sizes do not fit the `FixedArray` of the key are not members.
SELECT (0, map('a', toUInt8(1))) IN (SELECT (0, [('a', toUInt8(1)), ('b', toUInt8(2))]::FixedArray(2, Tuple(String, UInt8))));
SELECT (0, map('a', toUInt8(1), 'b', toUInt8(2))) IN (SELECT (0, [('a', toUInt8(1)), ('b', toUInt8(2))]::FixedArray(2, Tuple(String, UInt8))));
SELECT (0, tuple(['a'], [[1]])) IN (SELECT (0, CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))')));
SELECT (0, tuple(['a'], [[1, 2]])) IN (SELECT (0, CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))')));
SELECT (0, CAST([1], 'QBit(Float32, 1)')) IN (SELECT (0, [1, 2]::FixedArray(2, Float32)));
SELECT (0, CAST([1, 2], 'QBit(Float32, 2)')) IN (SELECT (0, [1, 2]::FixedArray(2, Float32)));
SELECT (0, CAST([1, 2], 'QBit(Float32, 2)')) NOT IN (SELECT (0, [1, 2]::FixedArray(2, Float32)));

-- A column mixing the values that fit and that do not.
SELECT m, (0, m) IN (SELECT (0, [('a', toUInt8(1)), ('b', toUInt8(2))]::FixedArray(2, Tuple(String, UInt8))))
FROM (SELECT arrayJoin([map('a', toUInt8(1)), map('a', 1, 'b', 2), map(), map('a', 1, 'b', 2, 'c', 3)]) AS m)
ORDER BY length(m);
