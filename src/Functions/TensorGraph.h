#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/IColumn_fwd.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <Common/VectorWithMemoryTracking.h>

#include <boost/noncopyable.hpp>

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

/// Computes all operations at once for tensors and numbers of `Float32` in the memory of the GPU.
class TensorGraphOnGPU : private boost::noncopyable
{
public:
    /// The arguments with constant columns become a part of the graph.
    /// Null if the GPU does not support the types or an operation, or if there is no GPU.
    static std::shared_ptr<const TensorGraphOnGPU> tryCreate(const TensorOperations & operations, const ColumnsWithTypeAndName & arguments);

    ~TensorGraphOnGPU();

    /// The addresses are of the columns of the arguments that are not constant. The result is ready for the work that is put in `cu_stream` later.
    void execute(const VectorWithMemoryTracking<const char *> & arguments, char * result, size_t rows, void * cu_stream) const;

    /// A number is a tensor of the shape `[1]`.
    const TensorLayoutPtr & getResultLayout() const;

    size_t getNumberOfOperations() const;

    /// Whether it gives the same results for the same arguments.
    bool isEqualTo(const TensorGraphOnGPU & other) const;

private:
    struct Impl;
    explicit TensorGraphOnGPU(std::unique_ptr<const Impl> impl_);

    std::unique_ptr<const Impl> impl;
};

}

#endif
