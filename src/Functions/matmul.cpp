#include <Functions/TensorArgument.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnTensor.h>
#include <DataTypes/DataTypeTensor.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Common/assert_cast.h>
#include <array>
#include <cstring>
#include <atomic>
#include <mutex>
#include <unordered_map>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The identities of the constants that the GPU keeps copies of. They are unique in the process, since the GPU keeps
/// its copies for the whole process.
std::atomic<UInt64> last_constant_identity{0};

/// `matmul(lhs, rhs)` multiplies, in every row, the tensor `lhs` by the matrix `rhs`.
/// The types and the shapes are checked, and the product is computed, by Tensor Engine (see `tensor_engine.h`).
class FunctionMatmul final : public IFunction
{
public:
    static constexpr auto name = "matmul";

    static FunctionPtr create(ContextPtr)
    {
        TensorEngine::checkVersion();
        return std::make_shared<FunctionMatmul>();
    }

    ~FunctionMatmul() override
    {
        /// The GPU copies are needed only by the query of this function, so they are dropped with the function.
        for (const auto & [column, identity] : identities)
            TensorEngine::forgetConstant(identity.second.data());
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
                    "Illegal type {} of argument {} of function {}, expected Tensor with a shape",
                    arguments[i]->getName(), i + 1, name);

        const auto & lhs = assert_cast<const DataTypeTensor &>(*arguments[0]);
        const auto & rhs = assert_cast<const DataTypeTensor &>(*arguments[1]);

        /// Without rows, it only checks the types.
        const auto result = resolve(*lhs.getLayout(), *rhs.getLayout(), 0);
        return make_intrusive<DataTypeTensor>(std::make_shared<const TensorLayout>(
            TensorEngine::getElementType(result.dtype),
            VectorWithMemoryTracking<UInt64>(result.shape, result.shape + result.rank)));
    }

    /// The NULLs are handled by the default implementation: a row with a NULL argument gives NULL, whatever is computed for it.
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto & result_layout = assert_cast<const DataTypeTensor &>(*result_type).getLayout();
        auto result = ColumnTensor::create(result_layout);
        if (input_rows_count == 0)
            return result;

        const TensorArgument lhs(*arguments[0].column);
        const TensorArgument rhs(*arguments[1].column);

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
            te_batch rhs_batch = rhs.makeBatch(begin, end);
            /// A constant that many rows use gets an identity, so that the GPU keeps its copy for the products of the query.
            /// A constant of one row is not kept, since its copy would not be used again.
            if (rhs.is_constant && end - begin > 1)
                rhs_batch.cache_key = constantIdentity(*arguments[1].column).data();
            const te_batch_output output{
                .descriptor = TensorEngine::makeDescriptor(*result_layout),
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
    /// The identity of the constant column `column` (see `TensorArgument::is_constant`). It is kept until the function is destroyed, and the map keeps the
    /// column, so that no other column gets its address while the identity is in use.
    const std::array<uint8_t, 16> & constantIdentity(const IColumn & column) const
    {
        const auto & constant = assert_cast<const ColumnConst &>(column);
        const std::lock_guard lock(identities_mutex);
        auto [it, inserted] = identities.try_emplace(constant.getDataColumnPtr().get());
        if (inserted)
        {
            it->second.first = constant.getDataColumnPtr();
            it->second.second = {};
            const UInt64 number = ++last_constant_identity;
            std::memcpy(it->second.second.data(), &number, sizeof(number));
        }
        return it->second.second;
    }

    /// The identities by the data column of the constants. Guarded by `identities_mutex`, since the function is used by all threads of the query.
    mutable std::mutex identities_mutex;
    mutable std::unordered_map<const IColumn *, std::pair<ColumnPtr, std::array<uint8_t, 16>>> identities;

    static te_matmul_result resolve(const TensorLayout & lhs, const TensorLayout & rhs, size_t rows)
    {
        const te_descriptor lhs_descriptor = TensorEngine::makeDescriptor(lhs);
        const te_descriptor rhs_descriptor = TensorEngine::makeDescriptor(rhs);
        te_matmul_result result;
        te_error error;
        checkError(te_matmul_resolve(&lhs_descriptor, &rhs_descriptor, rows, &result, &error), error);
        return result;
    }

    static void checkError(int32_t code, const te_error & error)
    {
        TensorEngine::checkError(code, error, name, ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);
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
