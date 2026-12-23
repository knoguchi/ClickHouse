#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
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
    /// A matrix that `JOIN` repeats for many rows is multiplied by all of them at once, without copying it for every row.
    bool useDefaultImplementationForReplicatedColumns() const override { return false; }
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

        const Argument lhs(*arguments[0].column);
        const Argument rhs(*arguments[1].column);

        const auto resolved = resolve(*lhs.tensors->getLayout(), *rhs.tensors->getLayout(), input_rows_count);
        if (resolved.byte_len / input_rows_count != result_layout->value_bytes)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected size of the result of function {}: {} bytes for {} rows of {}",
                name, resolved.byte_len, input_rows_count, result_type->getName());

        auto & chars = result->getData().getChars();
        chars.resize(resolved.byte_len);

        /// Within a range, each replicated argument is the same tensor, so it is passed as a constant.
        for (size_t begin = 0; begin < input_rows_count;)
        {
            const size_t end = std::min(lhs.findRangeEnd(begin, input_rows_count), rhs.findRangeEnd(begin, input_rows_count));
            const te_batch lhs_batch = lhs.makeBatch(begin, end);
            const te_batch rhs_batch = rhs.makeBatch(begin, end);
            const te_batch_output output{
                .descriptor = makeDescriptor(*result_layout),
                .data = chars.data() + begin * result_layout->value_bytes,
                .byte_len = (end - begin) * result_layout->value_bytes,
                .rows = end - begin};
            te_error error;
            checkError(te_matmul(&lhs_batch, &rhs_batch, &output, &error), error);
            begin = end;
        }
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

    /// The tensors of an argument. The batches refer to the data of the column.
    struct Argument
    {
        const ColumnTensor * tensors;
        bool is_constant = false;
        /// If not null, the row `i` is the tensor number `indexes->getIndexAt(i)`.
        const ColumnIndex * indexes = nullptr;

        explicit Argument(const IColumn & column)
        {
            const IColumn * nested = &column;
            if (const auto * column_const = checkAndGetColumn<ColumnConst>(&column))
            {
                nested = &column_const->getDataColumn();
                is_constant = true;
            }
            else if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(&column))
            {
                nested = column_replicated->getNestedColumn().get();
                indexes = &column_replicated->getIndexes();
            }
            tensors = &assert_cast<const ColumnTensor &>(*nested);
        }

        /// The end of the range of rows starting from `begin` that can be one batch.
        size_t findRangeEnd(size_t begin, size_t rows) const
        {
            if (!indexes)
                return rows;
            const size_t index = indexes->getIndexAt(begin);
            size_t end = begin + 1;
            while (end < rows && indexes->getIndexAt(end) == index)
                ++end;
            return end;
        }

        te_batch makeBatch(size_t begin, size_t end) const
        {
            const bool is_one_tensor = is_constant || indexes;
            const size_t value_bytes = tensors->getLayout()->value_bytes;
            size_t first = 0;
            if (indexes)
                first = indexes->getIndexAt(begin);
            else if (!is_constant)
                first = begin;
            return {
                .descriptor = makeDescriptor(*tensors->getLayout()),
                .data = tensors->getData().getRawData().data() + first * value_bytes,
                .byte_len = (is_one_tensor ? 1 : end - begin) * value_bytes,
                .rows = end - begin,
                .is_constant = is_one_tensor};
        }
    };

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
