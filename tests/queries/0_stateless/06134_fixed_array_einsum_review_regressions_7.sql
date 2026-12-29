SET allow_experimental_fixed_array_type = 1;

-- A tuple in a `FixedArray` of NULLs, like in an `Array` of NULLs.
SELECT (toUInt8(1), toUInt8(2)) IN CAST([NULL, NULL], 'FixedArray(2, Nullable(UInt8))');
SELECT (toUInt8(1), toUInt8(2)) IN CAST([NULL, NULL], 'Array(Nullable(UInt8))');

-- The default of the elements is the default of their type.
SELECT emptyArrayToSingle(materialize(CAST([], 'Array(FixedArray(2, Enum8(''a'' = 1)))')));
SELECT emptyArrayToSingle(materialize(CAST([], 'Array(FixedArray(2, UInt8))')));

-- The elements are converted from their own type: a `Date` is the number of days.
DROP TABLE IF EXISTS t_fixed_array_date_elements;
CREATE TABLE t_fixed_array_date_elements (x FixedArray(1, DateTime('UTC')), y Array(DateTime('UTC'))) ENGINE = Memory;
INSERT INTO t_fixed_array_date_elements VALUES ([toDate('1970-01-02')], [toDate('1970-01-02')]);
SELECT * FROM t_fixed_array_date_elements;
DROP TABLE t_fixed_array_date_elements;

-- An array of tuples of a key and a value with another size of the array is not a member of a set of maps.
SELECT [('a', [1])] IN (SELECT CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))'));
SELECT [('a', [1, 2])] IN (SELECT CAST(map('a', [1, 2]), 'Map(String, FixedArray(2, UInt8))'));

-- Subscripts in the operand of `.*` and `.COLUMNS`.
SELECT formatQuery('SELECT ([[1, 2]][1, 1]).*, ([[(1, 2)]][][1]).COLUMNS(\'a\')');

-- An explicit call of `arrayElement` does not continue the chain of subscripts.
SELECT arrayElement([[1, 2], [3, 4]][], 1), [[1, 2], [3, 4]][][1];

-- A deep expression in a list of subscripts is checked at its own depth, like in the chain of subscripts.
-- The depth leaves room for the debug build check, which parses the formatted query `((((a[1])[1])[1])[1])[...]` again.
SELECT [[[[[1, 2]]]]][1][1][1][1][abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(1))))))))))] SETTINGS max_parser_depth = 34;
SELECT [[[[[1, 2]]]]][1, 1, 1, 1, abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(1))))))))))] SETTINGS max_parser_depth = 34;

-- A column named `array` is quoted to be subscripted, unquoted `array[...]` is the array constructor.
SELECT `array`[1, 2], `array`[], array[1, 2] FROM (SELECT [[1, 2], [3, 4]] AS `array`);
