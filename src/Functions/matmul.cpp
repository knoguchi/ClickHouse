#include <Functions/TensorArgument.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The shape of a (multidimensional) `FixedArray` type. Null if it is another type.
TensorLayoutPtr tryGetLayout(const DataTypePtr & type)
{
    VectorWithMemoryTracking<UInt64> shape;
    const IDataType * element_type = type.get();
    while (const auto * array_type = typeid_cast<const DataTypeFixedArray *>(element_type))
    {
        shape.push_back(array_type->getArraySize());
        element_type = array_type->getNestedType().get();
    }
    if (shape.empty())
        return nullptr;
    return std::make_shared<const TensorLayout>(element_type->getTypeId(), std::move(shape));
}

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

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return 2; }
    bool useDefaultImplementationForConstants() const override { return true; }
    /// A matrix that `JOIN` repeats for many rows is multiplied by all of them at once, without copying it for every row.
    bool useDefaultImplementationForReplicatedColumns() const override { return false; }
    /// The shapes are in the types, so the arguments must not be converted to `Array`.
    bool useDefaultImplementationForFixedArray() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        TensorLayoutPtr layouts[2];
        for (size_t i = 0; i < 2; ++i)
        {
            layouts[i] = tryGetLayout(arguments[i]);
            if (!layouts[i])
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument {} of function {}, expected FixedArray",
                    arguments[i]->getName(), i + 1, name);
        }

        /// Without rows, it only checks the types.
        const auto result = resolve(*layouts[0], *layouts[1], 0);

        DataTypePtr type;
        if (TensorEngine::getElementType(result.dtype) == TypeIndex::Float32)
            type = make_intrusive<DataTypeFloat32>();
        else
            type = make_intrusive<DataTypeFloat64>();
        for (size_t i = result.rank; i > 0; --i)
            type = make_intrusive<DataTypeFixedArray>(result.shape[i - 1], type);
        return type;
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        const auto result_layout = tryGetLayout(result_type);
        const TensorArgument lhs(*arguments[0].column, tryGetLayout(arguments[0].type));
        const TensorArgument rhs(*arguments[1].column, tryGetLayout(arguments[1].type));

        const auto resolved = resolve(*lhs.layout, *rhs.layout, input_rows_count);
        if (resolved.byte_len / input_rows_count != result_layout->value_bytes)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected size of the result of function {}: {} bytes for {} rows of {}",
                name, resolved.byte_len, input_rows_count, result_type->getName());

        ColumnPtr result;
        char * result_data = nullptr;
        result_layout->dispatchByElementType([&](auto element)
        {
            auto elements = ColumnVector<decltype(element)>::create(input_rows_count * result_layout->num_elements);
            result_data = reinterpret_cast<char *>(elements->getData().data());
            result = std::move(elements);
        });

        /// Within a range, each replicated argument is the same tensor, so it is passed as a constant.
        for (size_t begin = 0; begin < input_rows_count;)
        {
            const size_t end = std::min(lhs.findRangeEnd(begin, input_rows_count), rhs.findRangeEnd(begin, input_rows_count));
            const te_batch lhs_batch = lhs.makeBatch(begin, end);
            const te_batch rhs_batch = rhs.makeBatch(begin, end);
            const te_batch_output output{
                .descriptor = TensorEngine::makeDescriptor(*result_layout),
                .data = result_data + begin * result_layout->value_bytes,
                .byte_len = (end - begin) * result_layout->value_bytes,
                .rows = end - begin};
            te_error error;
            checkError(te_matmul(&lhs_batch, &rhs_batch, &output, &error), error);
            begin = end;
        }

        for (size_t i = result_layout->getRank(); i > 0; --i)
            result = ColumnFixedArray::create(result, result_layout->shape[i - 1]);
        return result;
    }

private:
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
Both arguments must have the same element type, `Float32` or `Float64`.
    )";
    FunctionDocumentation::Syntax syntax = "matmul(lhs, rhs)";
    FunctionDocumentation::Arguments arguments = {
        {"lhs", "A vector or a matrix.", {"FixedArray(n, T)", "FixedArray(k, n, T)"}},
        {"rhs", "A matrix.", {"FixedArray(n, m, T)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The matrix product.", {"FixedArray(m, T)", "FixedArray(k, m, T)"}};
    FunctionDocumentation::Examples examples = {
    {
        "Vector by matrix",
        R"(
SELECT matmul([1, 2, 3]::FixedArray(3, Float32), [[1, 0], [0, 1], [1, 1]]::FixedArray(3, 2, Float32)) AS res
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
