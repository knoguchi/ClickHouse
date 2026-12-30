#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/IColumn_fwd.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <Functions/EinsumSpec.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/noncopyable.hpp>

#include <algorithm>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>


namespace DB
{

class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;
class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

struct TensorLayout;
using TensorLayoutPtr = std::shared_ptr<const TensorLayout>;

/// The subscripts of `einsum` with the sizes of the indices.
struct EinsumOperation;

/// The tensor in the row `index` of a column.
struct TensorConstant
{
    ColumnPtr column;
    size_t index = 0;
    TensorLayoutPtr layout;
};

/// What the `expression` of an operation in a loop computes, so that it can also be computed for several steps at once.
struct TensorLoopExpression
{
    enum class Kind : uint8_t
    {
        /// The element of the array with the number `number` for the current step.
        Element,
        /// The row of the first operand with the position in the second one.
        Row,
        /// The row of the first operand with the position `number` plus the size of the second one, an array.
        RowAtLength,
        /// The position of the largest element.
        LargestPosition,
        /// The positions of the `number` largest elements.
        LargestPositions,
        /// The rows of the first operand with the positions in the second one.
        Selection,
        /// `number` rows to append to an array. `shape` is the one of a row.
        Rows,
        /// The first operand, an array, and after it the rows in the second one.
        Append,
        /// The first operand if the third one, which is 0 or 1, is 1, and otherwise the second one.
        Choice,
        /// Whether the first operand, a list of numbers, has the second one.
        Contains,
        /// `Int8` converted to the type of the elements.
        Dequantize,
        /// The elements of the operands in another order or shape. `with_steps` is the same expression for operands with one more dimension
        /// at the front, except for lists of positions. `number` is the number of dimensions of the result, without that one.
        Rearrangement,
    };

    Kind kind;
    Int64 number = 0;
    VectorWithMemoryTracking<UInt64> shape = {};
    String with_steps = {};
};

/// An operation in a graph of Tensor Engine.
struct TensorOperation
{
    /// In the text format of Tensor Engine, for example, `matmul`, or one of `scalar`, `sub`, `neg` and `div`, which are translated to it.
    /// Not used for `einsum`, which takes several operations of the engine, and for `constant`.
    std::string_view name;
    std::shared_ptr<const EinsumOperation> einsum;
    /// The number `i` is the argument `i` of the function if there is one, and otherwise the result of the operation `i - number of arguments`.
    VectorWithMemoryTracking<size_t> operands;
    /// The value of `scalar`.
    Float64 number = 0;
    /// If it is set, the result is this tensor. It becomes a shared input of the graph.
    std::optional<TensorConstant> constant = std::nullopt;
    /// If it is not empty, the result is this expression in the text format of Tensor Engine, with `$0`, `$1`, ... for the operands.
    String expression = {};
    std::optional<TensorLoopExpression> loop_expression = std::nullopt;
    /// If it is not empty, the result is this shared input of `UInt32`.
    VectorWithMemoryTracking<UInt32> indices = {};
    /// If it is set, the result is the state of a loop with this number, see `TensorLoop`.
    std::optional<size_t> state = std::nullopt;
};

using TensorOperations = VectorWithMemoryTracking<TensorOperation>;

/// Equal for operations with equal results. Not for `constant` and `state`.
String getTensorOperationKey(const TensorOperation & operation);

/// A shared input that belongs to an operation: a constant tensor, or numbers, for example, the positions of a diagonal for `einsum`.
struct TensorOperationInput
{
    std::optional<TensorConstant> constant;
    VectorWithMemoryTracking<UInt32> indices;

    bool operator==(const TensorOperationInput & other) const
    {
        if (constant.has_value() != other.constant.has_value() || indices != other.indices)
            return false;
        return !constant || (constant->column == other.constant->column && constant->index == other.constant->index);
    }
};

/// Parts of a graph in the text format of Tensor Engine.
struct TensorGraphText
{
    String declarations;
    /// For `let*`.
    String bindings;
    /// The names of the arguments and of the results of the operations.
    VectorWithMemoryTracking<String> values;
    /// They are declared after the arguments.
    VectorWithMemoryTracking<TensorOperationInput> inputs;
};

/// Appends the operations to `text`, which has the arguments. `element_type` is the type that the graph computes with. The arguments and
/// constants can have integers as elements: operations only move them, and `convert` makes them numbers of `element_type`.
void formatTensorOperations(const TensorOperations & operations, TypeIndex element_type, TensorGraphText & text);

/// Whether the values are tensors that Tensor Engine computes with: a (multidimensional) `FixedArray` of `Float32` or `Float64`.
bool isTensorType(const DataTypePtr & type);

/// The same, or a `FixedArray` of integers that a graph converts, see `TensorLayout::isConvertedElementType`.
bool isTensorInputType(const DataTypePtr & type);

/// The layout of such a type. Null for other types.
TensorLayoutPtr tryGetTensorInputLayout(const DataTypePtr & type);

/// A (multidimensional) `FixedArray` or `Array` of numbers.
struct TensorShape
{
    static constexpr UInt64 UNKNOWN_SIZE = std::numeric_limits<UInt64>::max();

    TypeIndex element_type;
    /// `UNKNOWN_SIZE` for an `Array`.
    VectorWithMemoryTracking<UInt64> sizes;

    bool hasUnknownSizes() const { return std::ranges::contains(sizes, UNKNOWN_SIZE); }
};

/// Null if the elements are not `Float32`, `Float64`, `Int8` or `UInt8`, if there are no dimensions, or if there are too many or too large ones.
std::optional<TensorShape> tryGetTensorShape(const DataTypePtr & type);

/// A `FixedArray` of the shape, or a number if there are no dimensions. All sizes must be known.
DataTypePtr makeTensorType(const TensorShape & shape);

/// The sum over the last of the dimensions, without the operand. Null if Tensor Engine does not support it with the unknown sizes.
std::optional<TensorOperation> tryGetTensorSum(const VectorWithMemoryTracking<UInt64> & sizes);

/// The operation, without operands, that a function computes, for example, `add` for `plus` with a tensor as the result.
/// Its operands are the arguments, except for the subscripts of `einsum`, the first one.
/// With `allow_arrays`, the dimensions can also be an `Array`, whose size is not known.
std::optional<TensorOperation>
tryGetTensorOperation(
    const String & function_name, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, bool allow_arrays = false);

const EinsumSpec & getEinsumSpec(const TensorOperation & operation);

/// The same `einsum`, without operands, with one more index at the front of the tensors for which `has_steps` is true, and of the result.
/// Its size is not known. `sizes` can tell more sizes of the indices than the types of the tensors. Null if Tensor Engine does not support it.
std::optional<TensorOperation>
addStepsToEinsum(const TensorOperation & operation, const VectorWithMemoryTracking<bool> & has_steps, EinsumSpec::Indices sizes);

const EinsumSpec::Indices & getEinsumSizes(const TensorOperation & operation);

/// The operation for a function of numbers that can be computed for all elements of tensors at once, or an empty string.
std::string_view tryGetElementwiseTensorOperation(std::string_view function_name);

/// `plus` or `multiply` of two tensors with elements of the same type, or of a tensor and a number, which gives a tensor.
/// Null for other arguments: they are processed as `Array`.
FunctionOverloadResolverPtr tryGetTensorArithmetic(std::string_view function_name, const ColumnsWithTypeAndName & arguments);

/// A function that computes all operations at once. Its result is the result of the last one.
/// The graph takes arguments of `tensor_types` and gives a result of `tensor_result_type`. The arguments and `result_type` can also be an
/// `Array` with the same sizes in all rows, and have elements of another type.
FunctionBasePtr createTensorGraphFunction(
    TensorOperations operations, const ColumnsWithTypeAndName & arguments, const DataTypes & tensor_types,
    const DataTypePtr & tensor_result_type, const DataTypePtr & result_type);

/// Computes all operations at once for tensors and numbers of `Float32` in the memory of the GPU.
class TensorGraphOnGPU : private boost::noncopyable
{
public:
    /// The arguments with constant columns become a part of the graph.
    /// Null if the GPU does not support the types or an operation, or if there is no GPU.
    static std::shared_ptr<const TensorGraphOnGPU>
    tryCreate(const TensorOperations & operations, const ColumnsWithTypeAndName & arguments, bool has_number_as_result);

    ~TensorGraphOnGPU();

    /// The addresses are of the columns of the arguments that are not constant. The result is ready for the work that is put in `cu_stream` later.
    void execute(const VectorWithMemoryTracking<const char *> & arguments, char * result, size_t rows, void * cu_stream) const;

    /// A number is a tensor of the shape `[1]`.
    const TensorLayoutPtr & getResultLayout() const;

    size_t getNumberOfOperations() const;

    /// See `describeTensorOperators`.
    String getOperators() const;

    /// Whether it gives the same results for the same arguments.
    bool isEqualTo(const TensorGraphOnGPU & other) const;

private:
    struct Impl;
    explicit TensorGraphOnGPU(std::unique_ptr<const Impl> impl_);

    std::unique_ptr<const Impl> impl;
};

}

#endif
