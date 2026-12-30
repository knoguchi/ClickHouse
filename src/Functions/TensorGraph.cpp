#include <Functions/TensorGraph.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/EinsumModel.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/TensorArgument.h>
#include <Interpreters/CancellationBudget.h>
#include <Interpreters/castColumn.h>
#include <Common/assert_cast.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <cmath>
#include <mutex>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

struct EinsumOperation
{
    EinsumSpec spec;
    EinsumSpec::Indices sizes;
};

namespace
{

constexpr size_t min_batch_rows = 64;
constexpr size_t max_batch_rows_of_graph = 4096;
constexpr size_t max_batch_bytes = 64 << 20;
constexpr size_t max_cached_models = 4;

DataTypePtr getNumberType(TypeIndex element_type)
{
    if (element_type == TypeIndex::Float32)
        return make_intrusive<DataTypeFloat32>();
    return make_intrusive<DataTypeFloat64>();
}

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
    /// The shapes are in the types, so the arguments must not be converted to `Array`.
    bool useDefaultImplementationForFixedArray() const override { return false; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        const auto first_tensor = std::ranges::find_if(arguments, isTensorType);
        for (size_t i = 0; i < arguments.size(); ++i)
            if (!isTensorType(arguments[i]) && (first_tensor == arguments.end() || !isNativeNumber(arguments[i])))
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument {} of function {}, expected FixedArray of Float32 or Float64",
                    arguments[i]->getName(), i + 1, name);

        const TypeIndex element_type = tryGetTensorLayout(*first_tensor)->element_type;
        VectorWithMemoryTracking<TensorLayoutPtr> layouts;
        VectorWithMemoryTracking<te_descriptor> descriptors;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            const auto & layout = layouts.emplace_back(tryGetTensorLayout(arguments[i]));
            if (layout && layout->element_type != element_type)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
                    "Illegal type {} of argument {} of function {}, expected elements of the same type as in {}",
                    arguments[i]->getName(), i + 1, name, (*first_tensor)->getName());
            descriptors.push_back(layout ? TensorEngine::makeDescriptor(*layout) : makeNumberDescriptor(element_type));
        }

        /// Without rows, it only checks the types.
        te_model_result result;
        te_error error;
        const Model model(*this, element_type, VectorWithMemoryTracking<Argument>(arguments.size()));
        checkError(te_model_resolve(model.model, descriptors.data(), descriptors.size(), 0, &result, 1, &error), error);

        DataTypePtr type = getNumberType(TensorEngine::getElementType(result.dtype));
        if (hasNumberAsResult())
            return type;
        for (size_t i = result.rank; i > 0; --i)
            type = make_intrusive<DataTypeFixedArray>(result.shape[i - 1], type);
        return type;
    }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        const auto result_layout = hasNumberAsResult()
            ? std::make_shared<const TensorLayout>(result_type->getTypeId(), VectorWithMemoryTracking<UInt64>{1})
            : tryGetTensorLayout(result_type);
        const TypeIndex element_type = result_layout->element_type;
        Columns columns;
        VectorWithMemoryTracking<Argument> inputs;
        size_t max_value_bytes = result_layout->value_bytes;
        for (const auto & argument : arguments)
        {
            ColumnPtr column = argument.column;
            if (auto layout = tryGetTensorLayout(argument.type))
            {
                /// It is better to copy repeated vectors than to compute every one of them on its own.
                if (layout->getRank() < 2)
                    column = column->convertToFullColumnIfReplicated();
                auto & input = inputs.emplace_back(Argument{.tensor = TensorArgument(*column, layout)});
                if (!input.tensor->is_constant)
                    max_value_bytes = std::max(max_value_bytes, layout->value_bytes);
                else if (input_rows_count > 1)
                    input.shared = assert_cast<const ColumnConst &>(*column).getDataColumnPtr();
            }
            else
            {
                column = castColumn({column->convertToFullColumnIfReplicated(), argument.type, argument.name}, getNumberType(element_type));
                inputs.push_back({.numbers = column.get()});
            }
            columns.push_back(std::move(column));
        }

        ColumnPtr result;
        char * result_data = nullptr;
        result_layout->dispatchByElementType([&](auto element)
        {
            auto elements = ColumnVector<decltype(element)>::create(input_rows_count * result_layout->num_elements);
            result_data = reinterpret_cast<char *>(elements->getData().data());
            result = std::move(elements);
        });

        /// The results of the operations are stored for all rows of a batch, so large batches do not fit in the cache of the CPU.
        /// For small ones, the preparation of `matmul`, which copies the matrix, takes longer than the computation.
        size_t max_batch_rows = input_rows_count;
        if (operations.size() > 1)
            max_batch_rows = std::clamp<size_t>(max_batch_bytes / std::max<size_t>(max_value_bytes, 1), min_batch_rows, max_batch_rows_of_graph);

        const auto model = getModel(element_type, inputs);
        VectorWithMemoryTracking<te_batch> batches;
        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        for (size_t begin = 0; begin < input_rows_count;)
        {
            check_cancellation();
            size_t end = std::min(input_rows_count, begin + max_batch_rows);
            for (const auto & input : inputs)
                if (input.tensor)
                    end = input.tensor->findRangeEnd(begin, end);
            batches.clear();
            for (const auto & input : inputs)
                if (!input.shared)
                    batches.push_back(input.makeBatch(element_type, begin, end));

            const te_batch_output output{
                .descriptor = TensorEngine::makeDescriptor(*result_layout),
                .data = result_data + begin * result_layout->value_bytes,
                .byte_len = (end - begin) * result_layout->value_bytes,
                .rows = end - begin};
            te_error error;
            checkError(TensorEngine::recordMemory(te_model_execute(model->model, batches.data(), batches.size(), &output, 1, &error)), error);
            begin = end;
        }

        if (hasNumberAsResult())
            return result;
        for (size_t i = result_layout->getRank(); i > 0; --i)
            result = ColumnFixedArray::create(result, result_layout->shape[i - 1]);
        return result;
    }

    /// In the graph, it is a tensor of the shape `[1]`.
    bool hasNumberAsResult() const { return operations.back().einsum && operations.back().einsum->spec.output.empty(); }

    /// Either tensors or numbers. The batches refer to the data of the column.
    struct Argument
    {
        std::optional<TensorArgument> tensor = std::nullopt;
        const IColumn * numbers = nullptr;
        /// The column with the tensor if it is the same for all rows. It is then a part of the model, and has no batches.
        ColumnPtr shared = nullptr;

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

    /// A shared input that belongs to an operation: a constant tensor, or the positions of a diagonal for `einsum`.
    struct OperationInput
    {
        std::optional<TensorConstant> constant;
        VectorWithMemoryTracking<UInt32> diagonal;

        bool operator==(const OperationInput & other) const
        {
            if (constant.has_value() != other.constant.has_value() || diagonal != other.diagonal)
                return false;
            return !constant || (constant->column == other.constant->column && constant->index == other.constant->index);
        }
    };

    struct Model
    {
        te_model * model = nullptr;
        String text;
        /// For each argument, `Argument::shared`. The model refers to the data.
        Columns shared;
        /// They follow the shared arguments.
        VectorWithMemoryTracking<OperationInput> operation_inputs;

        Model(const FunctionTensorGraph & function, TypeIndex element_type, const VectorWithMemoryTracking<Argument> & arguments)
        {
            VectorWithMemoryTracking<te_shared> shared_inputs;
            for (const auto & argument : arguments)
            {
                shared.push_back(argument.shared);
                if (argument.shared)
                    shared_inputs.push_back({
                        .descriptor = TensorEngine::makeDescriptor(*argument.tensor->layout),
                        .data = argument.tensor->data.data(),
                        .byte_len = argument.tensor->layout->value_bytes});
            }
            text = function.formatGraph(element_type, arguments, operation_inputs);
            VectorWithMemoryTracking<UInt64> diagonal_sizes;
            diagonal_sizes.reserve(operation_inputs.size());
            for (const auto & input : operation_inputs)
            {
                if (input.constant)
                {
                    const auto & layout = *input.constant->layout;
                    const TensorArgument tensors(*input.constant->column, input.constant->layout);
                    shared_inputs.push_back({
                        .descriptor = TensorEngine::makeDescriptor(layout),
                        .data = tensors.data.data() + input.constant->index * layout.value_bytes,
                        .byte_len = layout.value_bytes});
                    continue;
                }
                diagonal_sizes.push_back(input.diagonal.size());
                shared_inputs.push_back({
                    .descriptor = {.dtype = TE_UINT32, .rank = 1, .shape = &diagonal_sizes.back()},
                    .data = input.diagonal.data(),
                    .byte_len = input.diagonal.size() * sizeof(UInt32)});
            }
            te_error error;
            function.checkError(te_model_load(text.data(), text.size(), shared_inputs.data(), shared_inputs.size(), &model, &error), error);
        }

        ~Model()
        {
            te_model_release(model);
            TensorEngine::updateGPUWeightBytes();
        }

        Model(const Model &) = delete;
        Model & operator=(const Model &) = delete;
    };

private:
    using ModelPtr = std::shared_ptr<const Model>;

    /// The blocks of a query share the models, since Tensor Engine keeps what it prepares for the shared tensors, also on the GPU.
    ModelPtr getModel(TypeIndex element_type, const VectorWithMemoryTracking<Argument> & arguments) const
    {
        const std::lock_guard lock(models_mutex);
        for (const auto & model : models)
            if (std::ranges::equal(model->shared, arguments, {}, {}, &Argument::shared))
                return model;

        auto model = std::make_shared<const Model>(*this, element_type, arguments);
        if (models.size() == max_cached_models)
            models.erase(models.begin());
        models.push_back(model);
        return model;
    }

    /// All elements have the same type, because there are no operations that change it. `operation_inputs` are declared after the arguments.
    String formatGraph(
        TypeIndex element_type,
        const VectorWithMemoryTracking<Argument> & arguments,
        VectorWithMemoryTracking<OperationInput> & operation_inputs) const
    {
        const std::string_view type_name = element_type == TypeIndex::Float32 ? "Float32" : "Float64";
        String declarations;
        VectorWithMemoryTracking<String> values;
        for (size_t i = 0; i < num_arguments; ++i)
        {
            values.push_back(fmt::format("v{}", i));
            if (arguments[i].shared)
                declarations += fmt::format("(shared {} {} ({}))", values[i], type_name, fmt::join(arguments[i].tensor->layout->shape, " "));
            else
                declarations += fmt::format("(per_row {} {})", values[i], type_name);
        }

        String bindings;
        for (const auto & operation : operations)
        {
            VectorWithMemoryTracking<String> operands;
            for (size_t operand : operation.operands)
                operands.push_back(values[operand]);

            String value = fmt::format("v{}", values.size());
            if (operation.einsum)
            {
                auto graph = makeEinsumGraph(operation.einsum->spec, operation.einsum->sizes, operands, value + "_");
                bindings += graph.bindings;
                value = std::move(graph.output);
                for (auto & diagonal : graph.diagonals)
                {
                    declarations += fmt::format("(shared {} UInt32 ({}))", diagonal.name, diagonal.positions.size());
                    operation_inputs.push_back({.constant = std::nullopt, .diagonal = std::move(diagonal.positions)});
                }
            }
            else if (operation.constant)
            {
                declarations += fmt::format("(shared {} {} ({}))", value, type_name, fmt::join(operation.constant->layout->shape, " "));
                operation_inputs.push_back({.constant = operation.constant, .diagonal = {}});
            }
            else if (operation.name == "scalar")
                bindings += fmt::format("({} (scalar {} {}))", value, type_name, operation.number);
            else if (operation.name == "sub")
                bindings += fmt::format("({} (add {} (mul {} -1)))", value, operands.at(0), operands.at(1));
            else if (operation.name == "neg")
                bindings += fmt::format("({} (mul {} -1))", value, operands.at(0));
            else if (operation.name == "div")
                bindings += fmt::format("({} (mul {} (reciprocal {})))", value, operands.at(0), operands.at(1));
            else
                bindings += fmt::format("({} ({} {}))", value, operation.name, fmt::join(operands, " "));
            values.push_back(std::move(value));
        }
        return fmt::format("(graph {} (let* ({}) (output {})))", declarations, bindings, values.back());
    }

public:
    static te_descriptor makeNumberDescriptor(TypeIndex element_type)
    {
        return {.dtype = TensorEngine::getDType(element_type), .rank = 0, .shape = nullptr};
    }

    void checkError(int32_t code, const te_error & error) const
    {
        TensorEngine::checkError(code, error, name, ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);
    }

private:
    const String name;
    const size_t num_arguments;
    const TensorOperations operations;

    /// The types of the arguments are the same for all calls. Guarded by `models_mutex`, since all threads of the query use the function.
    mutable std::mutex models_mutex;
    mutable VectorWithMemoryTracking<ModelPtr> models;
};

FunctionPtr createTensorFunction(String name, std::string_view operation, size_t num_arguments)
{
    TensorEngine::checkVersion();
    TensorOperation result{.name = operation, .einsum = nullptr, .operands = {}, .number = 0};
    for (size_t i = 0; i < num_arguments; ++i)
        result.operands.push_back(i);
    return std::make_shared<FunctionTensorGraph>(std::move(name), num_arguments, TensorOperations{std::move(result)});
}

}

bool isTensorType(const DataTypePtr & type)
{
    size_t rank = 0;
    size_t num_elements = 1;
    const IDataType * element_type = type.get();
    while (const auto * array_type = typeid_cast<const DataTypeFixedArray *>(element_type))
    {
        ++rank;
        const size_t size = array_type->getArraySize();
        if (size == 0 || size > TensorLayout::MAX_VALUE_BYTES / sizeof(Float64) / num_elements)
            return false;
        num_elements *= size;
        element_type = array_type->getNestedType().get();
    }
    return rank > 0 && rank <= TE_MAX_RANK && TensorLayout::isSupportedElementType(element_type->getTypeId());
}

namespace
{

/// Null if the function is not a sum of products of tensors with elements of the type of the result, or if Tensor Engine does not support it.
std::shared_ptr<const EinsumOperation> tryGetEinsumOperation(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
{
    const auto * subscripts = arguments[0].column ? checkAndGetColumnConst<ColumnString>(arguments[0].column.get()) : nullptr;
    if (!subscripts)
        return nullptr;

    const TypeIndex element_type = isTensorType(result_type) ? tryGetTensorLayout(result_type)->element_type : result_type->getTypeId();
    auto operation = std::make_shared<EinsumOperation>();
    operation->spec = parseEinsumSpec(subscripts->getValue<String>());
    const auto & inputs = operation->spec.inputs;
    operation->sizes.assign(operation->spec.numIndices(), 0);
    for (size_t i = 1; i < arguments.size(); ++i)
    {
        /// It is also not a tensor if it is a lambda function.
        if (!isTensorType(arguments[i].type))
            return nullptr;
        const auto layout = tryGetTensorLayout(arguments[i].type);
        if (layout->element_type != element_type)
            return nullptr;
        for (size_t dim = 0; dim < layout->getRank(); ++dim)
            operation->sizes[inputs[i - 1][dim]] = layout->shape[dim];
    }

    /// It returns its argument, so there is nothing to compute.
    if (inputs.size() == 1 && inputs[0] == operation->spec.output)
        return nullptr;
    if (!isEinsumSupported(operation->spec, operation->sizes))
        return nullptr;
    return operation;
}

}

std::optional<TensorOperation>
tryGetTensorOperation(const String & function_name, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
{
    TensorOperation operation;
    if (function_name == "einsum")
    {
        operation.einsum = tryGetEinsumOperation(arguments, result_type);
        if (!operation.einsum)
            return {};
        return operation;
    }

    if (!isTensorType(result_type))
        return {};
    if (function_name == "matmul")
        operation.name = "matmul";
    else if (function_name == "softmax")
        operation.name = "softmax";
    else if (function_name == "plus")
        operation.name = "add";
    else if (function_name == "multiply")
        operation.name = "mul";
    else
        return {};
    return operation;
}

std::string_view tryGetElementwiseTensorOperation(std::string_view function_name)
{
    static constexpr std::pair<std::string_view, std::string_view> operations[]
        = {{"plus", "add"}, {"minus", "sub"}, {"multiply", "mul"}, {"divide", "div"}, {"negate", "neg"}, {"exp", "exp"}, {"sqrt", "sqrt"}};
    const auto * it = std::ranges::find(operations, function_name, [](const auto & operation) { return operation.first; });
    return it == std::end(operations) ? std::string_view{} : it->second;
}

FunctionOverloadResolverPtr tryGetTensorArithmetic(std::string_view function_name, const ColumnsWithTypeAndName & arguments)
{
    if (arguments.size() != 2)
        return {};

    std::optional<TypeIndex> element_type;
    for (const auto & argument : arguments)
    {
        if (isTensorType(argument.type))
        {
            const TypeIndex type = tryGetTensorLayout(argument.type)->element_type;
            if (element_type && *element_type != type)
                return {};
            element_type = type;
        }
        else if (!isNativeNumber(removeLowCardinality(argument.type)))
            return {};
    }
    if (!element_type)
        return {};

    const std::string_view operation = function_name == "plus" ? "add" : "mul";
    return std::make_shared<FunctionToOverloadResolverAdaptor>(createTensorFunction(String(function_name), operation, 2));
}

FunctionBasePtr createTensorGraphFunction(TensorOperations operations, const ColumnsWithTypeAndName & arguments)
{
    if (operations.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A graph of tensors has no operations");
    TensorEngine::checkVersion();
    return FunctionToOverloadResolverAdaptor(std::make_shared<FunctionTensorGraph>("tensorGraph", arguments.size(), std::move(operations)))
        .build(arguments);
}

struct TensorGraphOnGPU::Impl
{
    FunctionTensorGraph function;
    FunctionTensorGraph::Model model;
    /// Of the arguments that are not constant. Null for numbers.
    VectorWithMemoryTracking<TensorLayoutPtr> layouts;
    TensorLayoutPtr result;
    size_t num_operations;

    Impl(TensorOperations operations, const VectorWithMemoryTracking<FunctionTensorGraph::Argument> & arguments, VectorWithMemoryTracking<TensorLayoutPtr> layouts_, size_t num_operations_)
        : function("tensorGraph", arguments.size(), std::move(operations))
        , model(function, TypeIndex::Float32, arguments)
        , layouts(std::move(layouts_))
        , num_operations(num_operations_)
    {
    }

    te_descriptor makeDescriptor(size_t i) const
    {
        return layouts[i] ? TensorEngine::makeDescriptor(*layouts[i]) : FunctionTensorGraph::makeNumberDescriptor(TypeIndex::Float32);
    }
};

TensorGraphOnGPU::TensorGraphOnGPU(std::unique_ptr<const Impl> impl_) : impl(std::move(impl_)) { }

TensorGraphOnGPU::~TensorGraphOnGPU() = default;

std::shared_ptr<const TensorGraphOnGPU>
TensorGraphOnGPU::tryCreate(const TensorOperations & operations, const ColumnsWithTypeAndName & arguments)
{
    if (!TensorEngine::shares_gpu)
        return nullptr;
    TensorEngine::checkVersion();

    /// The constant numbers become operations, before the others.
    TensorOperations scalars;
    VectorWithMemoryTracking<std::pair<bool, size_t>> positions;
    VectorWithMemoryTracking<FunctionTensorGraph::Argument> inputs;
    VectorWithMemoryTracking<TensorLayoutPtr> layouts;
    DataTypes types;
    for (const auto & argument : arguments)
    {
        const auto * constant = argument.column ? typeid_cast<const ColumnConst *>(argument.column.get()) : nullptr;
        if (argument.column && !constant)
            return nullptr;
        const auto layout = isTensorType(argument.type) ? tryGetTensorLayout(argument.type) : nullptr;
        if (layout ? layout->element_type != TypeIndex::Float32 : !constant && !WhichDataType(argument.type).isFloat32())
            return nullptr;

        if (constant && !layout)
        {
            if (!isNativeNumber(argument.type))
                return nullptr;
            const Float64 number = constant->getFloat64(0);
            /// The format of graphs has no such numbers.
            if (!std::isfinite(static_cast<Float32>(number)))
                return nullptr;
            positions.emplace_back(true, scalars.size());
            scalars.push_back({.name = "scalar", .einsum = nullptr, .operands = {}, .number = number});
            continue;
        }

        positions.emplace_back(false, inputs.size());
        types.push_back(argument.type);
        auto & input = inputs.emplace_back();
        if (constant)
        {
            input.tensor = TensorArgument(*argument.column, layout);
            input.shared = constant->getDataColumnPtr();
        }
        else
            layouts.push_back(layout);
    }
    if (layouts.empty())
        return nullptr;

    TensorOperations all_operations = scalars;
    for (auto operation : operations)
    {
        for (auto & operand : operation.operands)
        {
            if (operand >= arguments.size())
                operand = operand - arguments.size() + inputs.size() + scalars.size();
            else
                operand = positions[operand].second + (positions[operand].first ? inputs.size() : 0);
        }
        all_operations.push_back(std::move(operation));
    }

    auto impl = std::make_unique<Impl>(std::move(all_operations), inputs, std::move(layouts), operations.size());
    const DataTypePtr result_type = impl->function.getReturnTypeImpl(types);
    impl->result = impl->function.hasNumberAsResult()
        ? std::make_shared<const TensorLayout>(result_type->getTypeId(), VectorWithMemoryTracking<UInt64>{1})
        : tryGetTensorLayout(result_type);

    VectorWithMemoryTracking<te_descriptor> descriptors;
    for (size_t i = 0; i < impl->layouts.size(); ++i)
        descriptors.push_back(impl->makeDescriptor(i));
    te_error error;
    if (te_model_check_on_device(impl->model.model, descriptors.data(), descriptors.size(), &error) != TE_OK)
    {
        LOG_DEBUG(getLogger("TensorEngine"), "A graph is not computed on the GPU: {}: {}", std::string_view(error.message), impl->model.text);
        return nullptr;
    }
    return std::shared_ptr<const TensorGraphOnGPU>(new TensorGraphOnGPU(std::move(impl)));
}

void TensorGraphOnGPU::execute(const VectorWithMemoryTracking<const char *> & arguments, char * result, size_t rows, void * cu_stream) const
{
    if (arguments.size() != impl->layouts.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A graph of tensors on the GPU has {} arguments, expected {}", arguments.size(), impl->layouts.size());

    VectorWithMemoryTracking<te_batch> batches;
    for (size_t i = 0; i < arguments.size(); ++i)
        batches.push_back({
            .descriptor = impl->makeDescriptor(i),
            .data = arguments[i],
            .byte_len = rows * (impl->layouts[i] ? impl->layouts[i]->value_bytes : sizeof(Float32)),
            .rows = rows,
            .is_constant = false,
            .cache_key = nullptr});
    const te_batch_output output{
        .descriptor = TensorEngine::makeDescriptor(*impl->result), .data = result, .byte_len = rows * impl->result->value_bytes, .rows = rows};
    te_error error;
    const int32_t code = TensorEngine::recordMemory(
        te_model_execute_on_device(impl->model.model, batches.data(), batches.size(), &output, 1, cu_stream, &error));
    impl->function.checkError(code, error);
}

const TensorLayoutPtr & TensorGraphOnGPU::getResultLayout() const
{
    return impl->result;
}

size_t TensorGraphOnGPU::getNumberOfOperations() const
{
    return impl->num_operations;
}

bool TensorGraphOnGPU::isEqualTo(const TensorGraphOnGPU & other) const
{
    /// The text has the subscripts of `einsum` as operations, and the shapes of the constants. The shapes of the arguments follow from the columns.
    return impl->model.text == other.impl->model.text && impl->model.shared == other.impl->model.shared
        && impl->model.operation_inputs == other.impl->model.operation_inputs;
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
            .arguments = {{"tensor", "A tensor of `Float32` or `Float64`.", {"FixedArray(N, T)"}}},
            .returned_value = {"A tensor of the same type.", {"FixedArray(N, T)"}},
            .examples = {{"Probabilities of two classes", R"(
SELECT softmax([0, 0]::FixedArray(2, Float32)) AS res
)", R"(
┌─res───────┐
│ [0.5,0.5] │
└───────────┘
)"}},
            .introduced_in = introduced_in,
            .category = category});
}

}

#endif
