#include <Functions/TensorGraph.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnTensor.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTensor.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/TensorArgument.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/castColumn.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

namespace
{

constexpr size_t min_batch_rows = 64;
constexpr size_t max_batch_rows_of_graph = 4096;
constexpr size_t max_batch_bytes = 64 << 20;

/// Computes a graph of operations on tensors with fixed shapes in every row.
/// An argument is a tensor, or a number, which is converted to the type of the elements and used for all of them.
class FunctionTensorGraph final : public IFunction
{
public:
    FunctionTensorGraph(String name_, size_t num_arguments_, TensorOperations operations_)
        : name(std::move(name_)), num_arguments(num_arguments_), operations(std::move(operations_))
    {
    }

    String getName() const override { return name; }
    size_t getNumberOfArguments() const override { return num_arguments; }
    bool useDefaultImplementationForConstants() const override { return true; }
    /// A matrix that `JOIN` repeats for many rows is used for all of them at once, without copying it for every row.
    bool useDefaultImplementationForReplicatedColumns() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto first_tensor = std::ranges::find_if(arguments, [](const auto & type) { return isTensor(type); });
        for (size_t i = 0; i < arguments.size(); ++i)
            if (!isTensor(arguments[i]) && (first_tensor == arguments.end() || !isNativeNumber(arguments[i])))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument {} of function {}, expected Tensor with a shape",
                    arguments[i]->getName(), i + 1, name);

        const TypeIndex element_type = assert_cast<const DataTypeTensor &>(**first_tensor).getLayout()->element_type;
        VectorWithMemoryTracking<te_descriptor> descriptors;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            const auto * tensor_type = typeid_cast<const DataTypeTensor *>(arguments[i].get());
            if (tensor_type && tensor_type->getLayout()->element_type != element_type)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument {} of function {}, expected elements of the same type as in {}",
                    arguments[i]->getName(), i + 1, name, (*first_tensor)->getName());
            descriptors.push_back(tensor_type ? TensorEngine::makeDescriptor(*tensor_type->getLayout()) : makeNumberDescriptor(element_type));
        }

        /// Without rows, it only checks the types.
        te_model_result result;
        te_error error;
        const Graph graph(*this, element_type);
        checkError(te_model_resolve(graph.model, descriptors.data(), descriptors.size(), 0, &result, 1, &error), error);
        return make_intrusive<DataTypeTensor>(std::make_shared<const TensorLayout>(
            TensorEngine::getElementType(result.dtype), VectorWithMemoryTracking<UInt64>(result.shape, result.shape + result.rank)));
    }

    /// The NULLs are handled by the default implementation: a row with a NULL argument gives NULL, whatever is computed for it.
    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        const auto & result_layout = assert_cast<const DataTypeTensor &>(*result_type).getLayout();
        auto result = ColumnTensor::create(result_layout);
        if (input_rows_count == 0)
            return result;

        const TypeIndex element_type = result_layout->element_type;
        Columns columns;
        VectorWithMemoryTracking<Argument> inputs;
        size_t max_value_bytes = result_layout->value_bytes;
        for (const auto & argument : arguments)
        {
            ColumnPtr column = argument.column;
            if (const auto * tensor_type = typeid_cast<const DataTypeTensor *>(argument.type.get()))
            {
                /// It is better to copy repeated vectors than to compute every one of them on its own.
                if (tensor_type->getLayout()->getRank() < 2)
                    column = column->convertToFullColumnIfReplicated();
                inputs.push_back({.tensor = TensorArgument(*column)});
                if (!inputs.back().tensor->is_constant)
                    max_value_bytes = std::max(max_value_bytes, tensor_type->getLayout()->value_bytes);
            }
            else
            {
                const auto number_type = element_type == TypeIndex::Float32 ? DataTypePtr(make_intrusive<DataTypeFloat32>())
                                                                            : DataTypePtr(make_intrusive<DataTypeFloat64>());
                column = castColumn({column->convertToFullColumnIfReplicated(), argument.type, argument.name}, number_type);
                inputs.push_back({.numbers = column.get()});
            }
            columns.push_back(std::move(column));
        }

        auto & chars = result->getData().getChars();
        chars.resize(input_rows_count * result_layout->value_bytes);

        /// The results of the operations are stored for all rows of a batch, so large batches do not fit in the cache of the CPU.
        /// For small ones, the preparation of `matmul`, which copies the matrix, takes longer than the computation.
        size_t max_batch_rows = input_rows_count;
        if (operations.size() > 1)
            max_batch_rows = std::clamp<size_t>(max_batch_bytes / std::max<size_t>(max_value_bytes, 1), min_batch_rows, max_batch_rows_of_graph);

        const Graph graph(*this, element_type);
        VectorWithMemoryTracking<te_batch> batches(inputs.size());
        for (size_t begin = 0; begin < input_rows_count;)
        {
            size_t end = std::min(input_rows_count, begin + max_batch_rows);
            for (const auto & input : inputs)
                if (input.tensor)
                    end = input.tensor->findRangeEnd(begin, end);
            for (size_t i = 0; i < inputs.size(); ++i)
                batches[i] = inputs[i].makeBatch(element_type, begin, end);

            const te_batch_output output{
                .descriptor = TensorEngine::makeDescriptor(*result_layout),
                .data = chars.data() + begin * result_layout->value_bytes,
                .byte_len = (end - begin) * result_layout->value_bytes,
                .rows = end - begin};
            te_error error;
            checkError(te_model_execute(graph.model, batches.data(), batches.size(), &output, 1, &error), error);
            begin = end;
        }
        return result;
    }

private:
    /// Either tensors or numbers. The batches refer to the data of the column.
    struct Argument
    {
        std::optional<TensorArgument> tensor = std::nullopt;
        const IColumn * numbers = nullptr;

        te_batch makeBatch(TypeIndex element_type, size_t begin, size_t end) const
        {
            if (tensor)
                return tensor->makeBatch(begin, end);

            const auto * column_const = typeid_cast<const ColumnConst *>(numbers);
            const auto & column = column_const ? column_const->getDataColumn() : *numbers;
            const size_t number_bytes = column.sizeOfValueIfFixed();
            return {
                .descriptor = makeNumberDescriptor(element_type),
                .data = column.getRawData().data() + (column_const ? 0 : begin * number_bytes),
                .byte_len = (column_const ? 1 : end - begin) * number_bytes,
                .rows = end - begin,
                .is_constant = column_const != nullptr,
                .cache_key = nullptr};
        }
    };

    struct Graph
    {
        te_model * model = nullptr;

        Graph(const FunctionTensorGraph & function, TypeIndex element_type)
        {
            const String text = function.formatGraph(element_type);
            te_error error;
            function.checkError(te_model_load(text.data(), text.size(), nullptr, 0, &model, &error), error);
        }

        ~Graph() { te_model_release(model); }

        Graph(const Graph &) = delete;
        Graph & operator=(const Graph &) = delete;
    };

    /// All elements have the same type, because there are no operations that change it.
    String formatGraph(TypeIndex element_type) const
    {
        WriteBufferFromOwnString out;
        out << "(graph";
        for (size_t i = 0; i < num_arguments; ++i)
            out << " (per_row v" << i << (element_type == TypeIndex::Float32 ? " Float32)" : " Float64)");
        out << " (let* (";
        for (size_t i = 0; i < operations.size(); ++i)
        {
            out << "(v" << num_arguments + i << " (" << operations[i].name;
            for (size_t operand : operations[i].operands)
                out << " v" << operand;
            out << "))";
        }
        out << ") (output v" << num_arguments + operations.size() - 1 << ")))";
        return out.str();
    }

    static te_descriptor makeNumberDescriptor(TypeIndex element_type)
    {
        return {.dtype = TensorEngine::getDType(element_type), .rank = 0, .shape = nullptr};
    }

    void checkError(int32_t code, const te_error & error) const
    {
        TensorEngine::checkError(code, error, name, ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);
    }

    const String name;
    const size_t num_arguments;
    const TensorOperations operations;
};

FunctionPtr createTensorFunction(const char * name, std::string_view operation, size_t num_arguments)
{
    TensorEngine::checkVersion();
    TensorOperation result{.name = operation, .operands = {}};
    for (size_t i = 0; i < num_arguments; ++i)
        result.operands.push_back(i);
    return std::make_shared<FunctionTensorGraph>(name, num_arguments, TensorOperations{std::move(result)});
}

}

std::string_view tryGetTensorOperation(const String & function_name, const DataTypes & argument_types)
{
    bool has_tensor = false;
    for (const auto & argument_type : argument_types)
    {
        const auto type = removeNullable(argument_type);
        if (isTensor(type))
            has_tensor = true;
        else if (!isNativeNumber(type))
            return {};
    }
    if (!has_tensor)
        return {};

    if (function_name == "matmul" || function_name == "softmax")
        return function_name == "matmul" ? "matmul" : "softmax";
    if (function_name == "plus" || function_name == "tensorPlus")
        return "add";
    if (function_name == "multiply" || function_name == "tensorMultiply")
        return "mul";
    return {};
}

FunctionBasePtr createTensorGraphFunction(TensorOperations operations, const ColumnsWithTypeAndName & arguments)
{
    if (operations.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A graph of tensors has no operations");
    TensorEngine::checkVersion();
    return FunctionToOverloadResolverAdaptor(std::make_shared<FunctionTensorGraph>("tensorGraph", arguments.size(), std::move(operations)))
        .build(arguments);
}

REGISTER_FUNCTION(TensorGraph)
{
    const FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    const auto category = FunctionDocumentation::Category::MachineLearning;

    factory.registerFunction(
        "softmax",
        [](ContextPtr) { return createTensorFunction("softmax", "softmax", 1); },
        FunctionDocumentation{
            .description = R"(
Turns the numbers of a tensor into probabilities: the exponent of each number, divided by the sum of the exponents along the last axis.
In a matrix, every row adds up to 1.
)",
            .syntax = "softmax(tensor)",
            .arguments = {{"tensor", "A tensor.", {"Tensor(T, shape)"}}},
            .returned_value = {"A tensor of the same type.", {"Tensor(T, shape)"}},
            .examples = {{"Probabilities of two classes", R"(
SET allow_experimental_tensor_type = 1;
SELECT softmax([0, 0]::Tensor(Float32, [2])) AS res
)", R"(
┌─res───────┐
│ [0.5,0.5] │
└───────────┘
)"}},
            .introduced_in = introduced_in,
            .category = category});

    factory.registerFunction(
        "tensorPlus",
        [](ContextPtr) { return createTensorFunction("tensorPlus", "add", 2); },
        FunctionDocumentation{
            .description = R"(
Adds two tensors, or a tensor and a number, element by element. The operator `+` does the same.
The shapes are aligned at the last axis. An axis that has size 1 or is missing in one tensor is repeated to fit the other one.
)",
            .syntax = "tensorPlus(lhs, rhs)",
            .arguments = {
                {"lhs", "A tensor or a number.", {"Tensor(T, shape)", "(U)Int*", "Float*"}},
                {"rhs", "A tensor or a number.", {"Tensor(T, shape)", "(U)Int*", "Float*"}}},
            .returned_value = {"The sum.", {"Tensor(T, shape)"}},
            .examples = {{"Vectors", R"(
SET allow_experimental_tensor_type = 1;
SELECT [1, 2]::Tensor(Float32, [2]) + [10, 20]::Tensor(Float32, [2]) AS res
)", R"(
┌─res─────┐
│ [11,22] │
└─────────┘
)"}},
            .introduced_in = introduced_in,
            .category = category});

    factory.registerFunction(
        "tensorMultiply",
        [](ContextPtr) { return createTensorFunction("tensorMultiply", "mul", 2); },
        FunctionDocumentation{
            .description = R"(
Multiplies two tensors, or a tensor and a number, element by element. The operator `*` does the same. See `matmul` for the matrix product.
The shapes are aligned at the last axis. An axis that has size 1 or is missing in one tensor is repeated to fit the other one.
)",
            .syntax = "tensorMultiply(lhs, rhs)",
            .arguments = {
                {"lhs", "A tensor or a number.", {"Tensor(T, shape)", "(U)Int*", "Float*"}},
                {"rhs", "A tensor or a number.", {"Tensor(T, shape)", "(U)Int*", "Float*"}}},
            .returned_value = {"The product of the elements.", {"Tensor(T, shape)"}},
            .examples = {{"Vector by number", R"(
SET allow_experimental_tensor_type = 1;
SELECT [1, 2]::Tensor(Float32, [2]) * 10 AS res
)", R"(
┌─res─────┐
│ [10,20] │
└─────────┘
)"}},
            .introduced_in = introduced_in,
            .category = category});
}

}

#endif
