#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/IDataType.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>
#include <string_view>


namespace DB
{

class IFunctionBase;
using FunctionBasePtr = std::shared_ptr<const IFunctionBase>;

/// An operation in a graph of Tensor Engine.
struct TensorOperation
{
    /// In the text format of Tensor Engine, for example, `matmul`.
    std::string_view name;
    /// The number `i` is the argument `i` of the function if there is one, and otherwise the result of the operation `i - number of arguments`.
    VectorWithMemoryTracking<size_t> operands;
};

using TensorOperations = VectorWithMemoryTracking<TensorOperation>;

/// The operation that a function with these arguments computes, for example, `add` for `plus` of tensors. Empty if there is none.
std::string_view tryGetTensorOperation(const String & function_name, const DataTypes & argument_types);

/// A function that computes all operations at once. Its result is the result of the last one.
FunctionBasePtr createTensorGraphFunction(TensorOperations operations, const ColumnsWithTypeAndName & arguments);

}

#endif
