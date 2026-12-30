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

`tensor_run` and `matmul` are for experiments, and are exceptions to the first principle.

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
| **`FixedArray` in all functions that work on `Array`** | **Partly. Many accept it, but few are a part of a graph, see below** |
| Strides: separate streams for groups of coordinates, reading a part of a tensor | Not done |
| Named dimensions | Not done |
| `...` in the subscripts of `einsum` | Not done |
| `FixedArray` in `-ForEach` | Not done |
| Blocks and sliding windows | Not done, the RFC calls them unnecessary for now |

`einsum` alone is not enough for much, so the functions of arrays are the main work that is left.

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

Not done: a column of `Array` as an input, with a check at run time that all rows have the same sizes. `einsum` alone does this.

## Functions of arrays

The build has 124 functions in the category `Arrays`, without aliases. The lists below are a plan, derived from the operators of TE.

### Translated to the operators that TE has

These need no change in TE.

| Functions | Operators | State |
| --- | --- | --- |
| `arraySum`, `arrayAvg`, `arrayDotProduct` | `reduce_sum`, `mul` | Done |
| `L2Norm`, `L2SquaredNorm`, `L2Distance`, `L2SquaredDistance`, `L2Normalize`, `cosineDistance` | `reduce_sum`, `mul`, `sqrt`, `reciprocal` | Done |
| `arrayDifference` | `slice`, `add`, `mul`, `concat` | Done |
| `arraySlice`, `arrayPopBack`, `arrayPopFront`, `arrayPushBack`, `arrayPushFront`, `arrayConcat`, `arrayResize`, `arrayShiftLeft`, `arrayShiftRight`, `arrayRotateLeft`, `arrayRotateRight`, `arrayElement` | `slice`, `concat` | Done |
| `arrayReverse`, `reverse`, `arrayRemoveAt`, `arrayShingles`, `arrayCombinations`, `arrayPermutations`, `arrayPartialPermutations` | `gather` | Done, up to 65536 positions |
| `arrayTranspose`, `arrayFlatten` | `transpose`, `reshape` | Done |
| `arrayTopK`, `arrayBottomK` | `top_k_values` | Done without a lambda. With one, only in loops |
| `arrayMaxIndex`, `arrayMinIndex` | `top_k_indices` | Only in loops: the result of a graph outside of them is always a tensor of floats |
| `arrayWithConstant`, `replicate`, `arrayEnumerate` | Constants | Done |
| `length`, `arrayFlattenedLength` | Constants | Done in lambda functions |
| `empty`, `notEmpty`, `range` | Constants | Not done |
| `arrayZip`, `arrayZipUnaligned` | None: several tensors in ClickHouse | Not done |
| `arrayReduce`, `arrayReduceInRanges` | Those of the aggregate function, if it has any | Not done |

These are computed as usual: an empty result, the position 0 or one outside of the array, a position or length that is not constant, the
padding of nested arrays without a given element, and `arrayDifference` of one element.

### New operators in TE

| Operators | Functions |
| --- | --- |
| Comparison and selection (`equal`, `less`, `where`) | `arrayCount`, `arrayExists`, `arrayAll`, `has`, `notHas`, `hasAll`, `hasAny`, `hasSubstr`, `countEqual`, `indexOf`, `indexOfAssumeSorted`, `array_position`, `arrayFirst`, `arrayLast`, `arrayFirstOrNull`, `arrayLastOrNull`, `arrayFirstIndex`, `arrayLastIndex`, `arrayElementOrNull` |
| The same, with a mask that goes on with the tensor | `arrayFilter` |
| `reduce_max`, `reduce_min` | `arrayMax`, `arrayMin`, `LinfNorm`, `LinfDistance`, `LinfNormalize` |
| `abs` | `L1Norm`, `L1Distance`, `L1Normalize` and those of `Linf` |
| Cumulative sum and maximum | `arrayCumSum`, `arrayCumSumNonNegative`, `arrayFill`, `arrayReverseFill` |
| Sort of values and positions | `arraySort`, `arrayReverseSort`, `arrayPartialSort`, `arrayPartialReverseSort` |
| `reduce_prod` | `arrayProduct` |
| Random numbers with a seed as an input | `arrayShuffle`, `arrayPartialShuffle`, `arrayRandomSample`, `randomHadamardTransform`, and the choice of a token by its probability |

`arrayFilter` keeps the size of the tensor in the graph. The elements are removed when the result becomes a column, and a reduction ignores
those that the mask excludes.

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
- Empty arrays: `emptyArray...`.

### Order of the work

1. ClickHouse: derive shapes in the fusion instead of looking at the types, and `arraySum`. Done.
2. ClickHouse: the `L2` distances and `cosineDistance`, `arraySlice`. Done.
3. ClickHouse: the rest of the first table. Done, except for the functions that it lists as not done.
4. TE: comparison and selection, which most of the functions in the second table need. ClickHouse then translates them.
5. TE: `reduce_max` and `reduce_min`, cumulative operators, sort, random numbers, `reduce_prod`, `abs`.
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
i7-14700KF, 2026-12-30. The time of the whole query with one generated token, and of each further token.

| | GPU |
| --- | --- |
| Prompt of 1 token | 0.25 s |
| Prompt of 50 tokens | 0.27 s |
| Prompt of 256 tokens | 0.35 s |
| Further token | 5.1 ms |

The 40 tokens that were compared are equal to those of a NumPy implementation.

Most of the 0.25 s is the analysis and the planning of the query, which gives names to values with nested lambdas.

## When a graph is slower

On the CPU, TE calls every operation for every row, so a graph of short vectors can be slower than the functions of ClickHouse. For the norms
and distances this is so below about 256 elements, so shorter ones are computed as usual, except in lambda functions, loops and on the GPU.
Graphs of other functions, such as `arraySum`, can be slower for vectors of about 8 elements, and are not excluded.

A graph without products of matrices is computed in batches of rows that fit in the cache of the CPU.

## Tests

`06502` to `06525` in `tests/queries/0_stateless`. `06503`, `06509`, `06511`, `06520`, `06522` and `06524` need a GPU.
