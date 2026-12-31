# Tensors

How `FixedArray` and the functions of arrays are computed with [Tensor Engine](https://github.com/knoguchi/tensor-engine) (TE) on the CPU
and the GPU, what of the [RFC](https://github.com/ClickHouse/ClickHouse/issues/105705) is implemented, and what is left.

State of the branch `fixed-array-gpu` on 2026-12-30. It is based on https://github.com/ClickHouse/ClickHouse/pull/128450, which adds the
data type, the subscripts and `einsum`.

## Principles

1. There is no second language for tensors in SQL. Queries use the existing functions and operators of arrays.
2. The same query runs on the CPU and the GPU.
3. ClickHouse translates SQL to a graph at the beginning and makes columns of the result at the end. TE computes everything between.
4. A function belongs in the graph if it can occur in the middle of a pipeline. One function in the middle that runs on the CPU costs a
   transfer in both directions, however fast it is.
5. Tensors of floats keep the type of their elements. `Float32` does not become `Float64`. This includes the values in a graph for which
   the functions of `Array` have elements of `Float64`, so the sum of `arraySum` is rounded to `Float32` in a graph of `Float32`.
6. A tensor of `UInt8` or `Int8`, for example, an image, is used in the same functions as a tensor of floats. The conversion is not visible
   in SQL. See "Integers" below.

`tensorGraphEvaluate` and `matmul` are for experiments, and are exceptions to the first principle.

## Who does what

| ClickHouse | Tensor Engine |
| --- | --- |
| Finds the expressions that can be a graph | Computes the graph on the CPU or the GPU |
| Positions from 1, `Nullable`, default values, empty arrays | Positions from 0, plain numbers |
| Checks that all rows have the same shape | Knows all shapes before it starts |
| Translates a function to one or several operators | Has general operators, not one for each SQL function |
| Keeps constant tensors for the next query | Keeps weights and states in the memory of the device |

## What is a graph today

- **Nested functions** (`fuseTensorFunctions.cpp`): `einsum`, `matmul`, `softmax`, `arrayMap`, `exp`, `sqrt`, `negate`, `+ - * /` and the
  functions of arrays that are marked as done [below](#translated-to-the-operators-that-te-has) become one function. `arrayFold` over
  constant arrays is unrolled into it. Positions, lengths and numbers of repetitions must be constant.
- **Loops** (`TensorLoop.cpp`): `arrayFold` with a tuple as the accumulator. The states, for example a KV cache, stay on the GPU from step
  to step. `TensorLoopBatches.cpp` computes several steps at once, for example all tokens of a prompt.
- **Between `WHERE` and `GROUP BY`** (`GPUTensorStep.cpp`): graphs of `Float32` tensors are computed without a copy to the host.
- **Columns for the GPU** (`GPUDecompression.cpp`): blocks of the codecs `ALP` and `T64` are sent to the GPU as they are in the part, and TE
  decodes them there. ClickHouse passes the type of the column, and TE checks that the block has values of this width.

The setting `fuse_tensor_functions` controls the first two. The server setting `enable_tensor_engine_gpu` enables the GPU. Without a GPU,
the graphs run on the CPU.

A loop also accepts these functions, only in the given forms:

| Function | Form |
| --- | --- |
| `arrayConcat`, `arrayPushBack` | Appends to a state |
| `arrayElement` | A row of a tensor, or `arrayMap((name, ...) -> ..., [value], ...)[1]` to give names to values |
| `arrayTopK` | Positions of the largest elements: `arrayTopK((i, x) -> x, k, range(1, n + 1), tensor)` |
| `indexOf`, `arrayMax` | Position of the largest element: `indexOf(x, arrayMax(x))` |
| `arrayMap` | Rows at positions: `arrayMap(i -> tensor[i], positions)` |
| `arrayMaxIndex`, `arrayMinIndex` | Position of the largest or smallest element |

The other functions of the graphs outside of loops can also be used, for tensors of known shapes.

## Coverage of the RFC

| Proposal | State |
| --- | --- |
| `FixedArray(N, M, T)`, also nested | Done |
| `arr[i, j]`, `arr[i][j]` | Done |
| `arr[][1]`, `image[][][1]` | Done, the result is a `FixedArray` |
| `einsum` with a lambda of indices | Done |
| `einsum('ik,kj->ij', a, b)` | Done, also the trace `einsum('ii', a)` |
| Regular `Array` with a check of the dimensions | Done |
| An optimized kernel | Done with TE for floats. Integers have loops in ClickHouse |
| `FixedArray` in all functions that work on `Array` | Done. Those that are a part of a graph are listed below |
| Strides: separate streams for groups of coordinates, reading a part of a tensor | Done: `FixedArray(1536, Float32, 128)`, and `arraySlice(v, 1, 512)` reads four groups |
| Named dimensions | Done: in the type, in subscripts, in `dotProduct`; `arrayMap` and `einsum` keep the names |
| `...` in the subscripts of `einsum` | Done |
| `FixedArray` in `-ForEach` | Done, the result is an `Array` |
| Blocks and sliding windows | Done: `arrayBlocks(arr, sizes)`, `arraySlidingWindows(arr, sizes[, steps])` |

## Shapes instead of types

The type matters only where a value returns to a column. Inside of the graph everything is a tensor. So the fusion goes by the shapes, which
it derives from those of the inputs, and not by the types. For example, `a - b` of two `FixedArray` is an `Array(Float64)`, and
`arraySum(x -> x * x, a - b)` is still one graph.

- The types that the functions of arrays return do not change. The result of a graph is converted to the type of the function.
- A constant `Array` has a known shape. Its elements can be any numbers, and are converted to the type of the graph.
- If something outside of the graph uses an `Array(Float64)` that a graph would compute in `Float32`, it is computed as usual, so that it
  does not lose digits. For the same reason, a `FixedArray(N, Float64)`, for example, the result of `arrayMap(r -> arraySum(r), m)` with
  a `FixedArray` of `Float32`, is not an input of a graph of `Float32`.
- Loops go by the types, where the size of an `Array` is not known.

A column of `Array(Float32)` or `Array(Float64)` can be an input as well, with the setting `fuse_tensor_functions_of_arrays`, which is
disabled by default because the elements of a graph of `Float32` are rounded to `Float32`. The sizes are known only for each block
(`FunctionTensorGraphOfArrays`): if they are the same in all rows, the block is computed as a graph, which is kept for the next block of the
same sizes. Otherwise it is computed as usual. Such functions are not computed between `WHERE` and `GROUP BY` on the GPU, and not in loops.

## Integers

A `FixedArray` or an `Array` of `UInt8` or `Int8` is an input of a graph as it is, with one byte for each element, also on the GPU.

- Functions that only move elements, such as `image[][][1]`, `arraySlice` and `arrayReverse`, move the integers. The other functions convert
  them with the operator `convert` of TE: `0.299 * image[][][1]` is `slice → reshape → convert → mul`.
- The type of the graph is the one of the result in ClickHouse. `image / 255` is a `Float64`, so the graph computes `Float64`. TE does this
  on the CPU and with CUDA, but ClickHouse sends only graphs of `Float32` to the GPU between `WHERE` and `GROUP BY`.
  `image::FixedArray(720, 1280, 3, Float32) / 255` and `arrayMap(x -> toFloat32(x / 255), v)` are graphs of `Float32`.
- `plus`, `minus`, `multiply` and `negate` of integers are in a graph if the type of the result is larger than those of the arguments, so
  that it does not overflow, and the graph has all its numbers: `(x - 128) / 128` for `UInt8`.
- If the result is an integer too, for example, `arraySum(x -> x * x, v)` or `arraySort(v)`, the function is computed without a graph,
  because the loops of ClickHouse for integers are faster than a conversion to `Float64`.
- Wider integers are not inputs of a graph.

## Functions of arrays

The build has 124 functions in the category `Arrays`, without aliases. The operators in the tables are those that `EXPLAIN` shows. `reshape`, and `mul` with a constant, are left out where they only prepare the arguments.

### Translated to the operators that TE has

These need no change in TE.

| Functions | Operators | State |
| --- | --- | --- |
| `arraySum`, `arrayDotProduct` | `reduce_sum`, `mul` | Done |
| `arrayAvg` | `reduce_sum`, `reciprocal`, `mul` | Done |
| `L2Norm`, `L2SquaredNorm`, `L2Distance`, `L2SquaredDistance`, `L2Normalize`, `cosineDistance` | `reduce_sum`, `mul`, `add`, `sqrt`, `reciprocal` | Done |
| `arrayDifference` | `slice`, `add`, `mul`, `concat` | Done |
| `arraySlice`, `arrayPopBack`, `arrayPopFront`, `arrayPushBack`, `arrayPushFront`, `arrayConcat`, `arrayResize`, `arrayShiftLeft`, `arrayShiftRight`, `arrayElement` | `slice`, `concat` | Done |
| `arrayReverse`, `reverse`, `arrayRotateLeft`, `arrayRotateRight`, `arrayRemoveAt`, `arrayShingles`, `arrayCombinations`, `arrayPermutations`, `arrayPartialPermutations` | `gather` | Done, up to 65536 positions |
| `arrayTranspose`, `arrayFlatten` | `transpose`, `reshape` | Done |
| `arrayBlocks` | `reshape`, `transpose` | Done |
| `arraySlidingWindows` | `gather` or `slice`, `reshape`, `transpose` | Done, up to 65536 positions in a dimension |
| `arrayTopK`, `arrayBottomK` | `top_k_values` | Done without a lambda. With one, only in loops |
| `arrayWithConstant`, `replicate`, `arrayEnumerate` | Constants | Done |
| `length`, `arrayFlattenedLength`, `empty`, `notEmpty` | Constants | Done in lambda functions |
| `arrayReduce`, `arrayReduceInRanges` | Those of the aggregate function, and `slice`, `concat` for the ranges | Done for `sum`, `avg`, and with the new operators for `min`, `max` |

These are computed as usual: an empty result, the position 0 or one outside of the array, a position or length that is not constant, the
padding of nested arrays without a given element, and `arrayDifference` of one element.

### Translated to the new operators

These operators were added to TE for the functions of arrays, on the CPU, CUDA and Metal, in
[knoguchi/tensor-engine#123](https://github.com/knoguchi/tensor-engine/pull/123). A function is in every row whose operators it needs.

| Operators | Functions |
| --- | --- |
| `less`, `equal`, `keep` (a value where a mask is not zero, otherwise zero) | `arrayCount`, `arrayExists`, `arrayAll`, `has`, `hasAll`, `hasAny`, `countEqual`, `indexOf`, `arrayFirst`, `arrayLast`, `arrayFirstIndex`, `arrayLastIndex`, `arrayMaxIndex`, `arrayMinIndex`, `arrayFill`, `arrayReverseFill`, and comparisons, `and`, `or`, `not`, `if`, `multiIf` in lambda functions |
| `max`, `min`, `abs` | `greatest`, `least`, `abs` in lambda functions, `L1Norm`, `L1Distance`, `L1Normalize`, `LinfNorm`, `LinfDistance`, `LinfNormalize`, `arrayMaxIndex`, `arrayMinIndex`, `arrayFill`, `arrayReverseFill` |
| `reduce_max`, `reduce_min` | `arrayMax`, `arrayMin`, `arrayMaxIndex`, `arrayMinIndex`, `LinfNorm`, `LinfDistance`, `LinfNormalize`, `arrayExists`, `arrayAll`, `has`, `hasAll`, `hasAny`, `indexOf`, `arrayFirst`, `arrayLast`, `arrayFirstIndex`, `arrayLastIndex` |
| `reduce_prod` | `arrayProduct` |
| `cumulative_sum` | `arrayCumSum` |
| `convert` | A tensor of `UInt8` or `Int8` in a function that computes, `CAST` of it to `Float32` or `Float64` |
| `cumulative_max`, `to_uint32` (positions for `gather`) | `arrayFill`, `arrayReverseFill` |
| `cumulative_min` | Not used yet |
| `top_k_values` of all elements, with a lambda `top_k_indices` and `gather` | `arraySort`, `arrayReverseSort`, `arrayPartialSort`, `arrayPartialReverseSort` |

`arrayFilter` is a part of a graph under `arraySum`, `arrayAvg`, `arrayMax`, `arrayMin`, `arrayProduct`, `length`, `empty` and `notEmpty`. The
tensor keeps its size, and the reduction ignores the elements that the mask excludes.

A constant that is not a number of the type of the graph, such as `0.1` in `x < 0.1` for `Float32`, is rounded so that the comparison has the same
result as in `Float64`. If this is not possible, for example, because the other side is also rounded, the function is computed as usual.

A sum of integers, such as `arraySum(arrayMap(x -> x > 0, a))`, is in a graph only if it cannot be rounded.

### On the CPU

They are at the end of a pipeline, or the size of the result depends on the data in a way that a mask does not express.

- The size depends on the data: `arrayDistinct`, `arrayCompact`, `arrayRemove`, `arrayUnion`, `arrayIntersect`, `arrayExcept`,
  `arraySymmetricDifference`, `arraySplit`, `arrayReverseSplit`.
- The number of rows changes: `arrayJoin`.
- Numbers of duplicates: `arrayUniq`, `arrayEnumerateUniq`, `arrayEnumerateDense`, `arrayEnumerateUniqRanked`,
  `arrayEnumerateDenseRanked`.
- Algorithms of their own: `arrayROCAUC`, `arrayAUCPR`, `arrayNormalizedGini`, `arrayAutocorrelation`, `arrayJaccardIndex`,
  `arraySimilarity`, `arrayLevenshteinDistance`, `arrayLevenshteinDistanceWeighted`, `arrayTreePreorder`.
- Bits: `arrayPackBitsTo...`, `arrayPackBitGroupsTo...`.
- Empty arrays: `emptyArray...`, and `range`.
- Results with `Nullable`: `arrayFirstOrNull`, `arrayLastOrNull`, `arrayElementOrNull`, `array_position`.
- Tuples as elements: `arrayZip`, `arrayZipUnaligned`.
- Random numbers: `arrayShuffle`, `arrayPartialShuffle`, `arrayRandomSample`, `randomHadamardTransform`. The result for a seed is defined by the
  generator of ClickHouse, and a generator of TE would give another one.
- `arrayCumSumNonNegative`: the sum starts again at zero, so its rounding depends on every step. As a difference of cumulative operators, it
  loses more than the last digits.
- `hasSubstr`, `LpNorm`, `LpDistance` and `LpNormalize`.
- Sorting and filling by the results of a lambda function inside another lambda function, and the new operators in loops.
- A count or a position as the argument of an aggregate function on the GPU: the tensors between `WHERE` and `GROUP BY` have floats.

### Order of the work

1. ClickHouse: derive shapes in the fusion instead of looking at the types, and `arraySum`. Done.
2. ClickHouse: the `L2` distances and `cosineDistance`, `arraySlice`. Done.
3. ClickHouse: the rest of the first table. Done.
4. TE: comparison and selection. Done, also in ClickHouse.
5. TE: `reduce_max` and `reduce_min`, cumulative operators, sort, `reduce_prod`, `abs`. Done, also in ClickHouse.
6. TE: execution plans, see [EXPLAIN](#explain).

## EXPLAIN

`EXPLAIN` shows every node that calls TE, and the operators of its graph in the order in which they are computed. They are taken from the text
of the graph that TE gets (`TensorOperators.h`).

```sql
EXPLAIN SELECT L2Norm(arraySlice(a * 2, 1, 256)) FROM tensors
```

```text
Expression ((Project names + (Projection + Change column names to column identifiers)))
│  Tensor Engine: L2Norm(arraySlice(multiply(a, 2_UInt8), 1_UInt8, 256_UInt16))
│    mul → slice → mul → reshape → reduce_sum → reshape → sqrt
└──ReadFromMergeTree (tensors)
```

Repeated operators are written once, as `(matmul → add) × 40`, and those of a loop are in `loop(...)`.

`EXPLAIN` does not run TE (`ExplainedTensorFunctions.h`). ClickHouse computes constant expressions and scalar subqueries while it analyzes a
query, also for `EXPLAIN`, so with tensors it would be a long computation. Instead, for `EXPLAIN` such functions stay in the plan, and a scalar
subquery with them is described after the main plan. Its value is not known then, so the plan has a default value in its place, and
the index is not used for a set or a constant that TE would compute. Subqueries without such functions, for example, those that read weights,
are executed as before. `EXPLAIN ANALYZE` runs everything.

The operators are those that ClickHouse asks for. TE decides how they are computed, and does not tell it before it runs: `te_model_resolve`
gives only types and shapes, and `te_model_check_on_device` only whether the GPU supports the whole graph. So TE needs a function that returns
the plan of a graph for given shapes and a number of rows, without running it: the operators after its optimizations, the device of each one,
the transfers, the memory, and later the node of a cluster. `EXPLAIN` would show it in the node that calls TE.

The profile event `TensorEngineCalls` is the number of calls of TE.

## Measurements

Granite 3.1 1B-A400M, written with functions of arrays only (`arrayFold`, `arrayMap`, `einsum`, ...), with `Int8` weights in a table. RTX 4070 Ti SUPER,
i7-14700KF, 2026-12-30. The time of the whole query from `clickhouse-client`, once the weights are in memory, for a prompt of 50 tokens.

| | CPU | GPU |
| --- | --- | --- |
| Prompt and the first token | 2.75 s | 0.47 s |
| Answer of 64 tokens | 6.68 s | 0.80 s |
| Each further token | 62.5 ms | 5.2 ms |

The 40 tokens that were compared are equal to those of a NumPy implementation.

For a short prompt on the GPU, most of the time before the first token is the analysis and the planning of the query, which gives names to
values with nested lambdas.

Tensors of `UInt8` on the CPU, 2026-12-30, one thread, tables of the engine `Memory`:

| | Separate functions | Graph |
| --- | --- | --- |
| Grayscale of 16 images of 720 × 1280 × 3, `Float64` | 140 ms | 55 ms |
| Two channels of them, `Float32` | 101 ms | 31 ms |
| `arraySum(arrayMap(x -> x / 255, v))`, 100 000 vectors of 1024 | 271 ms | 53 ms |

`sum(arraySum(v * 0.5))` in `Float32` with `GROUP BY` of 200 000 vectors of 1024 in `MergeTree`, 8 threads, 2026-12-30:

| Stored as | Separate functions | Graph, CPU | Graph, GPU |
| --- | --- | --- | --- |
| `UInt8` | 214 ms | 32 ms | 20 ms |
| `Float32` | 61 ms | 33 ms | 16 ms |

## When a graph is slower

On the CPU, TE calls every operation for every row, so a graph of short vectors can be slower than the functions of ClickHouse. For the norms
and distances this is so below about 256 elements, so shorter ones are computed as usual, except in lambda functions, loops and on the GPU.
Graphs of other functions, such as `arraySum`, can be slower for vectors of about 8 elements, and are not excluded.

A graph of overlapping windows copies the elements several times. A 3 × 3 convolution written as `einsum` of `arraySlidingWindows` over
8 images of 720 × 1280 takes 12 ms on the GPU instead of 90 ms with a separate `arraySlidingWindows`. On one CPU thread it takes 193 ms,
and 178 ms with the separate function.

TE stores the result of every operation, so a value that is larger than the cache of the CPU, such as an image, is written to memory once for
each of them. With blocks of one image, as `MergeTree` reads them, the grayscale in `Float64` takes 145 ms for 40 images, and 131 ms with
separate functions.

A graph without products of matrices is computed in batches of rows that fit in the cache of the CPU.

## Tests

`06502` to `06539` in `tests/queries/0_stateless`. `06503`, `06509`, `06511`, `06520`, `06522`, `06524`, `06533`, `06537` and `06538` need a GPU.
