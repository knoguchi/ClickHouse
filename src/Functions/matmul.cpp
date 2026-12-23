#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/ColumnConst.h>
#include <Columns/ColumnTensor.h>
#include <DataTypes/DataTypeTensor.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Common/assert_cast.h>

#include <tensor_engine.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{

/// `matmul(lhs, rhs)` multiplies, in every row, the tensor `lhs` by the matrix `rhs`.
/// The types and the shapes are checked, and the product is computed, by Tensor Engine (see `tensor_engine.h`).
class FunctionMatmul final : public IFunction
{
public:
    static constexpr auto name = "matmul";

    static FunctionPtr create(ContextPtr)
    {
        if (te_abi_version() != TE_ABI_VERSION)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected version of the ABI of Tensor Engine: {}, expected {}", te_abi_version(), TE_ABI_VERSION);
        return std::make_shared<FunctionMatmul>();
    }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 2; }
    bool useDefaultImplementationForConstants() const override { return true; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        for (size_t i = 0; i < arguments.size(); ++i)
            if (!isTensor(arguments[i]))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument {} of function {}, expected Tensor",
                    arguments[i]->getName(), i + 1, name);

        const auto & lhs = assert_cast<const DataTypeTensor &>(*arguments[0]);
        const auto & rhs = assert_cast<const DataTypeTensor &>(*arguments[1]);

        /// Without rows, it only checks the types.
        const auto result = resolve(*lhs.getLayout(), *rhs.getLayout(), 0);
        return make_intrusive<DataTypeTensor>(std::make_shared<const TensorLayout>(
            result.dtype == TE_FLOAT32 ? TypeIndex::Float32 : TypeIndex::Float64,
            VectorWithMemoryTracking<UInt64>(result.shape, result.shape + result.rank)));
    }

    /// The NULLs are handled by the default implementation: a row with a NULL argument gives NULL, whatever is computed for it.
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto & result_layout = assert_cast<const DataTypeTensor &>(*result_type).getLayout();
        auto result = ColumnTensor::create(result_layout);
        if (input_rows_count == 0)
            return result;

        const te_batch lhs = makeBatch(*arguments[0].column, input_rows_count);
        const te_batch rhs = makeBatch(*arguments[1].column, input_rows_count);

        const auto resolved = resolve(getLayout(*arguments[0].column), getLayout(*arguments[1].column), input_rows_count);
        if (resolved.byte_len / input_rows_count != result_layout->value_bytes)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected size of the result of function {}: {} bytes for {} rows of {}",
                name, resolved.byte_len, input_rows_count, result_type->getName());

        auto & chars = result->getData().getChars();
        chars.resize(resolved.byte_len);

        const te_batch_output output{makeDescriptor(*result_layout), chars.data(), resolved.byte_len, input_rows_count};
        te_error error;
        checkError(te_matmul(&lhs, &rhs, &output, &error), error);
        return result;
    }

private:
    static te_descriptor makeDescriptor(const TensorLayout & layout)
    {
        return {
            .dtype = layout.element_type == TypeIndex::Float32 ? static_cast<uint32_t>(TE_FLOAT32) : static_cast<uint32_t>(TE_FLOAT64),
            .rank = static_cast<uint32_t>(layout.getRank()),
            .shape = layout.shape.data()};
    }

    static const TensorLayout & getLayout(const IColumn & column)
    {
        const auto * column_const = checkAndGetColumn<ColumnConst>(&column);
        return *assert_cast<const ColumnTensor &>(column_const ? column_const->getDataColumn() : column).getLayout();
    }

    /// The batch refers to the data of the column. A constant is passed as one tensor and is not repeated for every row.
    static te_batch makeBatch(const IColumn & column, size_t rows)
    {
        const auto * column_const = checkAndGetColumn<ColumnConst>(&column);
        const auto & tensors = assert_cast<const ColumnTensor &>(column_const ? column_const->getDataColumn() : column);
        const auto data = tensors.getData().getRawData();
        return {
            .descriptor = makeDescriptor(*tensors.getLayout()),
            .data = data.data(),
            .byte_len = data.size(),
            .rows = rows,
            .is_constant = column_const != nullptr};
    }

    static te_matmul_result resolve(const TensorLayout & lhs, const TensorLayout & rhs, size_t rows)
    {
        const te_descriptor lhs_descriptor = makeDescriptor(lhs);
        const te_descriptor rhs_descriptor = makeDescriptor(rhs);
        te_matmul_result result;
        te_error error;
        checkError(te_matmul_resolve(&lhs_descriptor, &rhs_descriptor, rows, &result, &error), error);
        return result;
    }

    static void checkError(int32_t code, const te_error & error)
    {
        if (code == TE_OK)
            return;

        int error_code = ErrorCodes::LOGICAL_ERROR;
        switch (code)
        {
            case TE_UNSUPPORTED_DTYPE:
            case TE_DTYPE_MISMATCH:
            case TE_UNSUPPORTED_RANK:
            case TE_SHAPE_MISMATCH:
                error_code = ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT;
                break;
            case TE_SIZE_OVERFLOW:
                error_code = ErrorCodes::TOO_LARGE_ARRAY_SIZE;
                break;
            case TE_RESOURCE_EXHAUSTED:
                error_code = ErrorCodes::CANNOT_ALLOCATE_MEMORY;
                break;
            default:
                break;
        }
        throw Exception(error_code, "Cannot execute function {}: {}", name, std::string_view(error.message));
    }
};

}

REGISTER_FUNCTION(Matmul)
{
    FunctionDocumentation::Description description = R"(
Computes the matrix product of two tensors in every row.

The first argument is a vector of `n` elements or a matrix of `k` rows and `n` columns, and the second one is a matrix of `n` rows and `m` columns.
The result is a vector of `m` elements or a matrix of `k` rows and `m` columns, respectively.
Both arguments must have the same element type.

If one of the arguments is `NULL`, the result is `NULL`.
    )";
    FunctionDocumentation::Syntax syntax = "matmul(lhs, rhs)";
    FunctionDocumentation::Arguments arguments = {
        {"lhs", "A vector or a matrix.", {"Tensor(T, [n])", "Tensor(T, [k, n])"}},
        {"rhs", "A matrix.", {"Tensor(T, [n, m])"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The matrix product.", {"Tensor(T, [m])", "Tensor(T, [k, m])"}};
    FunctionDocumentation::Examples examples = {
    {
        "Vector by matrix",
        R"(
SET allow_experimental_tensor_type = 1;
SELECT matmul([1, 2, 3]::Tensor(Float32, [3]), [[1, 0], [0, 1], [1, 1]]::Tensor(Float32, [3, 2])) AS res
        )",
        R"(
┌─res───┐
│ [4,5] │
└───────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::MachineLearning;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionMatmul>(documentation);
}

}

#endif
