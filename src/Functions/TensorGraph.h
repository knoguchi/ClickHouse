#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <optional>
#include <string_view>


namespace DB
{

class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;
class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

/// The subscripts of `einsum` with the sizes of the indices.
struct EinsumOperation;

/// An operation in a graph of Tensor Engine.
struct TensorOperation
{
    /// In the text format of Tensor Engine, for example, `matmul`, or one of `scalar`, `sub`, `neg` and `div`, which are translated to it.
    /// Not used for `einsum`, which takes several operations of the engine.
    std::string_view name;
    std::shared_ptr<const EinsumOperation> einsum;
    /// The number `i` is the argument `i` of the function if there is one, and otherwise the result of the operation `i - number of arguments`.
    VectorWithMemoryTracking<size_t> operands;
    /// The value of `scalar`.
    Float64 number = 0;
};

using TensorOperations = VectorWithMemoryTracking<TensorOperation>;

/// Whether the values are tensors that Tensor Engine computes with: a (multidimensional) `FixedArray` of `Float32` or `Float64`.
bool isTensorType(const DataTypePtr & type);

/// The operation, without operands, that a function computes, for example, `add` for `plus` with a tensor as the result.
/// Its operands are the arguments, except for the subscripts of `einsum`, the first one.
std::optional<TensorOperation>
tryGetTensorOperation(const String & function_name, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type);

/// The operation for a function of numbers that can be computed for all elements of tensors at once, or an empty string.
std::string_view tryGetElementwiseTensorOperation(std::string_view function_name);

/// `plus` or `multiply` of two tensors with elements of the same type, or of a tensor and a number, which gives a tensor.
/// Null for other arguments: they are processed as `Array`.
FunctionOverloadResolverPtr tryGetTensorArithmetic(std::string_view function_name, const ColumnsWithTypeAndName & arguments);

/// A function that computes all operations at once. Its result is the result of the last one.
FunctionBasePtr createTensorGraphFunction(TensorOperations operations, const ColumnsWithTypeAndName & arguments);

}

#endif
