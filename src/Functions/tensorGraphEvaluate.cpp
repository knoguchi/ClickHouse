#include <Functions/TensorEngine.h>

#if USE_TENSOR_GRAPH

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/QualifiedTableName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/TensorModel.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TensorWeightCache.h>
#include <Common/CurrentThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <exception>
#include <memory>
#include <optional>
#include <utility>

#include <fmt/ranges.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_experimental_fixed_array_type;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

constexpr auto tensor_graph_evaluate_name = "tensorGraphEvaluate";
/// The graph and the table with the weights.
constexpr size_t num_constant_arguments = 2;

using Shape = VectorWithMemoryTracking<UInt64>;

void checkError(std::string_view function_name, int32_t code, const te_error & error)
{
    TensorEngine::checkError(code, error, function_name, ErrorCodes::BAD_ARGUMENTS);
}

}

TensorModel::TensorModel(std::string_view function_name_, std::string_view graph, const TensorWeights & weights)
    : function_name(function_name_)
{
    te_error error;
    uint64_t count = 0;
    checkError(function_name, te_graph_shared_inputs(graph.data(), graph.size(), nullptr, 0, &count, &error), error);
    if (count != weights.weights.size())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The graph in function {} has {} shared inputs, but there are {} weights in the table",
            function_name, count, weights.weights.size());

    VectorWithMemoryTracking<te_model_result> declared(count);
    if (count)
        checkError(function_name, te_graph_shared_inputs(graph.data(), graph.size(), declared.data(), count, &count, &error), error);

    VectorWithMemoryTracking<te_shared> shared;
    shared.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        const auto & weight = weights.weights[i];
        const auto & type = declared[i];
        /// The blocks of `Q8_0` are bytes in the query.
        const auto stored_type = type.encoding == TE_PLAIN ? TensorEngine::getElementType(type.dtype) : TypeIndex::UInt8;
        if (stored_type != weight.element_type)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The weight {} in function {} has elements of another type than the shared input of the graph",
                i, function_name);
        if (weight.byte_len != type.byte_len)
            throw Exception(
                ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "The weight {} in function {} has {} bytes, but the shape [{}] of the shared input of the graph needs {}",
                i, function_name, weight.byte_len, fmt::join(type.shape, type.shape + type.rank, ","), type.byte_len);
        shared.push_back({
            .descriptor = {.dtype = type.dtype, .encoding = type.encoding, .rank = type.rank, .shape = type.shape},
            .data = weight.data,
            .byte_len = weight.byte_len});
    }
    checkError(function_name, te_model_load(graph.data(), graph.size(), shared.data(), shared.size(), &model, &error), error);
}

TensorModel::~TensorModel()
{
    te_model_release(model);
    TensorEngine::updateGPUWeightBytes();
}

namespace
{

/// The types of the inputs and outputs. The weights can also be blocks of 8-bit numbers.
template <typename F>
void dispatchByElementType(TypeIndex element_type, F && f)
{
    switch (element_type)
    {
        case TypeIndex::Float32: return f(Float32{});
        case TypeIndex::Float64: return f(Float64{});
        case TypeIndex::UInt32: return f(UInt32{});
        case TypeIndex::Int8: return f(Int8{});
        case TypeIndex::Int16: return f(Int16{});
        case TypeIndex::Int32: return f(Int32{});
        case TypeIndex::Int64: return f(Int64{});
        case TypeIndex::UInt8: return f(UInt8{});
        case TypeIndex::UInt16: return f(UInt16{});
        case TypeIndex::UInt64: return f(UInt64{});
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the elements of a tensor: {}", element_type);
    }
}

String getElementTypeName(TypeIndex element_type)
{
    String name;
    dispatchByElementType(element_type, [&]<typename T>(T) { name = DataTypeNumber<T>().getName(); });
    return name;
}

/// The type of a tensor: a number inside of a `FixedArray` for every dimension of a known size, and an `Array` for the others.
struct TensorType
{
    TypeIndex element_type;
    /// `TE_UNKNOWN_DIM` for an `Array`.
    Shape shape;

    static TensorType of(const DataTypePtr & type)
    {
        Shape shape;
        DataTypePtr element = type;
        while (true)
        {
            if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element.get()))
            {
                shape.push_back(fixed_array->getArraySize());
                element = fixed_array->getNestedType();
            }
            else if (const auto * array = typeid_cast<const DataTypeArray *>(element.get()))
            {
                shape.push_back(TE_UNKNOWN_DIM);
                element = array->getNestedType();
            }
            else
                return {element->getTypeId(), std::move(shape)};
        }
    }

    /// The size of a `FixedArray` is positive.
    static bool isFixed(UInt64 dimension) { return dimension != 0 && dimension != TE_UNKNOWN_DIM; }

    DataTypePtr getDataType() const
    {
        DataTypePtr type;
        dispatchByElementType(element_type, [&]<typename T>(T) { type = make_intrusive<DataTypeNumber<T>>(); });
        for (size_t dim = shape.size(); dim > 0; --dim)
        {
            if (isFixed(shape[dim - 1]))
                type = make_intrusive<DataTypeFixedArray>(shape[dim - 1], type);
            else
                type = make_intrusive<DataTypeArray>(type);
        }
        return type;
    }
};

/// Holds the weights as well.
using ModelPtr = std::shared_ptr<const TensorModel>;

ModelPtr getModel(std::string_view graph, TensorWeightsPtr weights)
{
    struct ModelWithWeights
    {
        TensorWeightsPtr weights;
        ModelPtr model;
    };
    auto result = std::make_shared<ModelWithWeights>(std::move(weights));

    /// On the CPU, a model has rearranged copies of the weights, which the size of the cache of the weights does not include.
    /// They are released with the query.
    if (!TensorEngine::uses_gpu)
        result->model = std::make_shared<const TensorModel>(tensor_graph_evaluate_name, graph, *result->weights);
    else
    {
        /// The memory belongs to the server, like the weights.
        ServerOwnedMemoryScope model_not_charged_to_the_query;
        auto & last = *result->weights->last_model;
        /// Released after the lock.
        ModelPtr previous;
        const std::lock_guard lock(last.mutex);
        if (!last.model || last.graph != graph)
        {
            auto model = makeServerOwned<const TensorModel>(tensor_graph_evaluate_name, graph, *result->weights);
            last.graph = graph;
            previous = std::exchange(last.model, std::move(model));
        }
        result->model = last.model;
    }
    return ModelPtr(result, result->model.get());
}

struct TensorDeleter
{
    void operator()(te_tensor * tensor) const { te_tensor_release(tensor); }
};
using TensorPtr = std::unique_ptr<te_tensor, TensorDeleter>;

/// Lets a query be cancelled between the steps of a loop.
class CancellationCheck
{
public:
    explicit CancellationCheck(std::string_view function_name_)
        : function_name(function_name_)
    {
        if (auto query_context = CurrentThread::tryGetQueryContext())
            query_status = query_context->getProcessListElementSafe();
    }

    /// Is called by Tensor Engine, so it must not throw.
    static int32_t isCancelled(void * context) noexcept
    {
        auto & self = *static_cast<CancellationCheck *>(context);
        try
        {
            /// Returns false if `timeout_overflow_mode` is `break`. A part of the result would be a wrong one.
            if (self.query_status && !self.query_status->checkTimeLimit())
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded in function {}", self.function_name);
            return 0;
        }
        catch (...)
        {
            self.exception = std::current_exception();
            return 1;
        }
    }

    void rethrowIfCancelled() const
    {
        if (exception)
            std::rethrow_exception(exception);
    }

private:
    const std::string_view function_name;
    QueryStatusPtr query_status;
    std::exception_ptr exception;
};

/// The tensors of an argument. The batches refer to the data of the column, where the elements of consecutive rows are adjacent.
class Input
{
public:
    Input(std::string_view function_name_, const ColumnWithTypeAndName & argument, size_t number_)
        : function_name(function_name_)
        , number(number_)
    {
        const IColumn * column = argument.column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
        {
            is_constant = true;
            column = &column_const->getDataColumn();
        }
        /// For example, a scalar subquery gives a `Nullable` number.
        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column))
        {
            if (const auto null_map = column_nullable->tryGetNullMapData(); null_map && std::ranges::contains(*null_map, 1))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument {} of function {} is NULL", number, function_name);
            column = &column_nullable->getNestedColumn();
        }

        while (true)
        {
            if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(column))
            {
                levels.push_back({.size = fixed_array->getArraySize(), .array = nullptr});
                column = &fixed_array->getData();
            }
            else if (const auto * array = typeid_cast<const ColumnArray *>(column))
            {
                levels.push_back({.size = 0, .array = array});
                has_arrays = true;
                column = &array->getData();
            }
            else
                break;
        }
        dtype = TensorEngine::getDType(column->getDataType());
        element_bytes = column->sizeOfValueIfFixed();
        data = column->getRawData().data();
        shape.resize(levels.size());
    }

    /// The end of the range of rows, starting with `begin`, that have the same shape. The next `makeBatch` is for these rows.
    size_t findRangeEnd(size_t begin, size_t limit)
    {
        readShape(is_constant ? 0 : begin, shape);
        if (is_constant || !has_arrays)
            return limit;

        Shape next(levels.size());
        size_t end = begin + 1;
        for (; end < limit; ++end)
        {
            readShape(end, next);
            if (next != shape)
                break;
        }
        return end;
    }

    te_batch makeBatch(size_t begin, size_t end) const
    {
        const size_t first = is_constant ? 0 : begin;
        const size_t last = is_constant ? 1 : end;
        const size_t elements_begin = getElementsBefore(first);
        return {
            .descriptor = {.dtype = dtype, .encoding = TE_PLAIN, .rank = static_cast<uint32_t>(shape.size()), .shape = shape.data()},
            .data = data + elements_begin * element_bytes,
            .byte_len = (getElementsBefore(last) - elements_begin) * element_bytes,
            .rows = end - begin,
            .is_constant = is_constant,
            .cache_key = nullptr};
    }

private:
    /// A dimension.
    struct Level
    {
        /// Of a `FixedArray`.
        size_t size;
        /// Of an `Array`, otherwise null.
        const ColumnArray * array;
    };

    size_t getElementsBefore(size_t row) const
    {
        for (const auto & level : levels)
            row = level.array ? level.array->getOffsets()[static_cast<ssize_t>(row) - 1] : row * level.size;
        return row;
    }

    /// The arrays of a dimension must have the same size. Otherwise the elements after them would be shifted.
    void readShape(size_t row, Shape & result) const
    {
        size_t begin = row;
        size_t end = row + 1;
        for (size_t dim = 0; dim < levels.size(); ++dim)
        {
            const auto & level = levels[dim];
            if (!level.array)
            {
                result[dim] = level.size;
                begin *= level.size;
                end *= level.size;
                continue;
            }

            const auto offsets = level.array->getOffsets();
            const size_t elements_begin = offsets[static_cast<ssize_t>(begin) - 1];
            const size_t size = begin == end ? 0 : offsets[begin] - elements_begin;
            for (size_t i = begin; i < end; ++i)
                if (offsets[i] - offsets[static_cast<ssize_t>(i) - 1] != size)
                    throw Exception(
                        ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                        "The tensor in argument {} of function {} has arrays of the sizes {} and {} in the dimension {}",
                        number, function_name, size, offsets[i] - offsets[static_cast<ssize_t>(i) - 1], dim + 1);
            result[dim] = size;
            end = begin == end ? elements_begin : offsets[end - 1];
            begin = elements_begin;
        }
    }

    const std::string_view function_name;
    const size_t number;
    bool is_constant = false;
    bool has_arrays = false;
    VectorWithMemoryTracking<Level> levels;
    uint32_t dtype = 0;
    size_t element_bytes = 0;
    const char * data = nullptr;
    /// Of the rows of the current range.
    Shape shape;
};

/// A column of tensors that is being written.
struct Output
{
    Output(std::string_view function_name_, const DataTypePtr & data_type)
        : function_name(function_name_)
        , type(TensorType::of(data_type))
        , offsets(type.shape.size())
    {
        dispatchByElementType(type.element_type, [&]<typename T>(T) { elements = ColumnVector<T>::create(); });
        for (size_t dim = 0; dim < offsets.size(); ++dim)
            if (type.shape[dim] == TE_UNKNOWN_DIM)
                offsets[dim] = ColumnArray::ColumnOffsets::create();
    }

    /// Appends `rows` tensors of one shape. Their elements are to be written to the returned batch.
    te_batch_output append(const te_model_result & result, size_t rows, bool is_last)
    {
        if (result.rank != offsets.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Function {} got a tensor with {} dimensions, expected {}", function_name, result.rank, offsets.size());

        size_t num_arrays = rows;
        for (size_t dim = 0; dim < offsets.size(); ++dim)
        {
            const size_t size = result.shape[dim];
            if (offsets[dim])
            {
                auto & data = offsets[dim]->getData();
                size_t offset = data.empty() ? 0 : data.back();
                for (size_t i = 0; i < num_arrays; ++i)
                    data.push_back(offset += size);
            }
            else if (size != type.shape[dim])
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR, "Function {} got a tensor of the size {} in the dimension {}, expected {}",
                    function_name, size, dim + 1, type.shape[dim]);
            num_arrays *= size;
        }

        te_batch_output batch{
            .descriptor = {.dtype = result.dtype, .encoding = TE_PLAIN, .rank = result.rank, .shape = result.shape},
            .data = nullptr,
            .byte_len = result.byte_len,
            .rows = rows};
        dispatchByElementType(type.element_type, [&]<typename T>(T)
        {
            auto & data = assert_cast<ColumnVector<T> &>(*elements).getData();
            const size_t old_size = data.size();
            const size_t num_elements = result.byte_len / sizeof(T);
            /// Large results usually come at once, so no memory is reserved for more.
            if (is_last)
                data.resize_exact(old_size + num_elements);
            else
                data.resize(old_size + num_elements);
            batch.data = data.data() + old_size;
        });
        return batch;
    }

    ColumnPtr finish()
    {
        ColumnPtr column = std::move(elements);
        for (size_t dim = offsets.size(); dim > 0; --dim)
        {
            if (offsets[dim - 1])
                column = ColumnArray::create(column, std::move(offsets[dim - 1]));
            else
                column = ColumnFixedArray::create(column, type.shape[dim - 1]);
        }
        return column;
    }

    const std::string_view function_name;
    const TensorType type;
    MutableColumnPtr elements;
    /// Null for the dimensions with a `FixedArray`.
    VectorWithMemoryTracking<ColumnArray::ColumnOffsets::MutablePtr> offsets;
};

Columns finish(VectorWithMemoryTracking<Output> & outputs)
{
    Columns columns;
    for (auto & output : outputs)
        columns.push_back(output.finish());
    return columns;
}

/// The sizes of the results are known only after the loop. The values that go from step to step stay in Tensor Engine.
void executeLoop(
    const TensorModel & model, VectorWithMemoryTracking<Input> & inputs, VectorWithMemoryTracking<Output> & outputs, size_t row, bool is_last)
{
    te_error error;
    VectorWithMemoryTracking<TensorPtr> tensors;
    VectorWithMemoryTracking<const te_tensor *> arguments;
    tensors.reserve(inputs.size());
    for (auto & input : inputs)
    {
        /// Checks the shape.
        input.findRangeEnd(row, row + 1);
        const te_batch batch = input.makeBatch(row, row + 1);
        te_tensor * tensor = nullptr;
        checkError(model.getFunctionName(), te_tensor_create(&batch, &tensor, &error), error);
        tensors.emplace_back(tensor);
        arguments.push_back(tensor);
    }

    VectorWithMemoryTracking<te_tensor *> results(outputs.size());
    VectorWithMemoryTracking<TensorPtr> owned_results(outputs.size());
    CancellationCheck check(model.getFunctionName());
    const int32_t code = TensorEngine::recordMemory(te_model_run(
        model.get(), arguments.data(), arguments.size(), results.data(), results.size(),
        CancellationCheck::isCancelled, &check, &error));
    check.rethrowIfCancelled();
    checkError(model.getFunctionName(), code, error);

    for (size_t i = 0; i < results.size(); ++i)
        owned_results[i].reset(results[i]);
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        const te_model_result type = te_tensor_type(results[i]);
        const te_batch_output batch = outputs[i].append(type, 1, is_last);
        checkError(model.getFunctionName(), te_tensor_read(results[i], batch.data, batch.byte_len, &error), error);
    }
}

}

Columns runTensorModel(
    const TensorModel & model, const ColumnsWithTypeAndName & arguments, size_t first_argument, const DataTypes & output_types, size_t num_rows)
{
    VectorWithMemoryTracking<Input> inputs;
    for (size_t i = 0; i < arguments.size(); ++i)
        inputs.emplace_back(model.getFunctionName(), arguments[i], first_argument + i);

    VectorWithMemoryTracking<Output> outputs;
    for (const auto & type : output_types)
        outputs.emplace_back(model.getFunctionName(), type);

    VectorWithMemoryTracking<te_batch> batches(inputs.size());
    VectorWithMemoryTracking<te_descriptor> descriptors(inputs.size());
    VectorWithMemoryTracking<te_model_result> results(outputs.size());
    VectorWithMemoryTracking<te_batch_output> output_batches(outputs.size());

    if (te_model_has_loop(model.get()))
    {
        for (size_t row = 0; row < num_rows; ++row)
            executeLoop(model, inputs, outputs, row, row + 1 == num_rows);
        return finish(outputs);
    }

    /// The rows with the same shapes are computed at once.
    for (size_t begin = 0; begin < num_rows;)
    {
        size_t end = num_rows;
        for (auto & input : inputs)
            end = input.findRangeEnd(begin, end);
        const size_t rows = end - begin;

        for (size_t i = 0; i < inputs.size(); ++i)
        {
            batches[i] = inputs[i].makeBatch(begin, end);
            descriptors[i] = batches[i].descriptor;
        }

        te_error error;
        checkError(
            model.getFunctionName(),
            te_model_resolve(model.get(), descriptors.data(), descriptors.size(), rows, results.data(), results.size(), &error), error);
        for (size_t i = 0; i < outputs.size(); ++i)
            output_batches[i] = outputs[i].append(results[i], rows, end == num_rows);
        checkError(
            model.getFunctionName(),
            TensorEngine::recordMemory(te_model_execute(
                model.get(), batches.data(), batches.size(), output_batches.data(), output_batches.size(), &error)),
            error);
        begin = end;
    }

    return finish(outputs);
}

namespace
{

class ExecutableFunctionTensorGraphEvaluate final : public IExecutableFunction
{
public:
    explicit ExecutableFunctionTensorGraphEvaluate(ModelPtr model_) : model(std::move(model_)) {}

    String getName() const override { return tensor_graph_evaluate_name; }
    bool useDefaultImplementationForNulls() const override { return false; }
    /// The default implementation computes a row even for the header of a block, that is, while the query is being planned.
    bool useDefaultImplementationForConstants() const override { return false; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 1}; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        if (input_rows_count == 0)
            return result_type->createColumn();

        /// Not a constant, because the header, for which nothing is computed, does not have one.
        if (input_rows_count > 1 && std::ranges::all_of(arguments, [](const auto & argument) { return isColumnConst(*argument.column); }))
            return ColumnConst::create(executeImpl(arguments, result_type, 1), input_rows_count)->convertToFullColumnIfConst();

        return ColumnTuple::create(runTensorModel(
            *model, ColumnsWithTypeAndName(arguments.begin() + num_constant_arguments, arguments.end()), num_constant_arguments + 1,
            assert_cast<const DataTypeTuple &>(*result_type).getElements(), input_rows_count));
    }

private:
    const ModelPtr model;
};

class FunctionTensorGraphEvaluate final : public IFunctionBase
{
public:
    FunctionTensorGraphEvaluate(ModelPtr model_, DataTypes argument_types_, DataTypePtr result_type_)
        : model(std::move(model_)), argument_types(std::move(argument_types_)), result_type(std::move(result_type_))
    {
    }

    String getName() const override { return tensor_graph_evaluate_name; }
    const DataTypes & getArgumentTypes() const override { return argument_types; }
    const DataTypePtr & getResultType() const override { return result_type; }

    /// The result depends on the table with the weights. Within a query, they do not change.
    bool isDeterministic() const override { return false; }
    /// The result can be large and take long to compute.
    bool isSuitableForConstantFolding() const override { return false; }
    bool isExpensive() const override { return true; }
    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    ExecutableFunctionPtr prepare(const ColumnsWithTypeAndName &) const override
    {
        return std::make_unique<ExecutableFunctionTensorGraphEvaluate>(model);
    }

private:
    const ModelPtr model;
    const DataTypes argument_types;
    const DataTypePtr result_type;
};

/// `tensorGraphEvaluate(graph, weights_table, inputs...)` computes, in every row, the outputs of a graph from its inputs and the shared weights.
class TensorGraphEvaluateOverloadResolver final : public IFunctionOverloadResolver, WithContext
{
public:
    static constexpr auto name = tensor_graph_evaluate_name;

    static FunctionOverloadResolverPtr create(ContextPtr context_)
    {
        TensorEngine::checkVersion();
        return std::make_unique<TensorGraphEvaluateOverloadResolver>(std::move(context_));
    }

    explicit TensorGraphEvaluateOverloadResolver(ContextPtr context_) : WithContext(context_) {}

    String getName() const override { return name; }
    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 1}; }
    bool isDeterministic() const override { return false; }
    bool isExpensive() const override { return true; }
    bool useDefaultImplementationForNulls() const override { return false; }
    /// The sizes are a part of the types, and an empty `Array` of `FixedArray` has them only there.
    bool useDefaultImplementationForFixedArray() const override { return false; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName &) const override { return {}; } /// Not used, see `buildImpl`.

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &) const override
    {
        const auto context = getContext();
        if (!context->getSettingsRef()[Setting::allow_experimental_fixed_array_type])
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Function {} is experimental. Set setting allow_experimental_fixed_array_type = 1 in order to allow it", name);

        if (arguments.size() < num_constant_arguments)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} needs a graph, a table with weights, and the inputs of the graph. Got {} arguments", name, arguments.size());

        const auto graph = getConstantString(arguments, 0);
        const auto table_name = QualifiedTableName::parseFromString(String(getConstantString(arguments, 1)));
        const auto table_id = context->resolveStorageID({table_name.database, table_name.table});

        auto model = getModel(graph, getTensorWeights(table_id, context));
        /// Resolved on the executing server, like the table of `joinGet`.
        context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::TensorWeights, table_id.getFullTableName());

        const size_t num_inputs = te_model_input_count(model->get());
        if (arguments.size() != num_constant_arguments + num_inputs)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "The graph in function {} has {} inputs, but {} are passed", name, num_inputs, arguments.size() - num_constant_arguments);

        DataTypes argument_types;
        VectorWithMemoryTracking<TensorType> input_types;
        input_types.reserve(num_inputs);
        VectorWithMemoryTracking<te_descriptor> descriptors;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            argument_types.push_back(arguments[i].type);
            if (i < num_constant_arguments)
                continue;

            const uint32_t dtype = te_model_input_dtype(model->get(), i - num_constant_arguments);
            if (te_model_input_encoding(model->get(), i - num_constant_arguments) != TE_PLAIN)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "The graph in function {} has an input of the type Q8_0, which only shared inputs can have", name);
            const auto & type = input_types.emplace_back(TensorType::of(removeNullable(arguments[i].type)));
            const auto expected = TensorEngine::getElementType(dtype);
            if (type.element_type != expected)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument {} of function {}, expected a FixedArray or an Array of {}",
                    arguments[i].type->getName(), i + 1, name, getElementTypeName(expected));
            descriptors.push_back({.dtype = dtype, .encoding = TE_PLAIN, .rank = static_cast<uint32_t>(type.shape.size()), .shape = type.shape.data()});
        }

        VectorWithMemoryTracking<te_model_result> results(te_model_output_count(model->get()));
        te_error error;
        checkError(
            name, te_model_output_shapes(model->get(), descriptors.data(), descriptors.size(), results.data(), results.size(), &error), error);

        DataTypes output_types;
        for (const auto & result : results)
        {
            if (result.encoding != TE_PLAIN)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS, "The graph in function {} has an output of the type Q8_0, use `dequantize`", name);
            output_types.push_back(
                TensorType{TensorEngine::getElementType(result.dtype), Shape(result.shape, result.shape + result.rank)}.getDataType());
        }

        return std::make_unique<FunctionTensorGraphEvaluate>(std::move(model), std::move(argument_types), make_intrusive<DataTypeTuple>(output_types));
    }

private:
    static std::string_view getConstantString(const ColumnsWithTypeAndName & arguments, size_t i)
    {
        if (!isString(removeNullable(arguments[i].type)))
            throw Exception(
                ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument {} of function {}, expected String",
                arguments[i].type->getName(), i + 1, name);
        const auto * column = arguments[i].column ? typeid_cast<const ColumnConst *>(arguments[i].column.get()) : nullptr;
        if (!column)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Argument {} of function {} must be a constant", i + 1, name);

        const IColumn * value = &column->getDataColumn();
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(value))
        {
            if (nullable->isNullAt(0))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument {} of function {} is NULL", i + 1, name);
            value = &nullable->getNestedColumn();
        }
        return value->getDataAt(0);
    }
};

}

REGISTER_FUNCTION(TensorGraphEvaluate)
{
    FunctionDocumentation::Description description = R"(
Computes a graph of tensor operations, for example, a machine learning model, in every row.

The graph is an S-expression in the text format of the tensor library, which is described in its [guide](https://github.com/knoguchi/tensor-engine/blob/e69f298/tensor-engine-ir/docs/graph-language.md).
Its shared inputs, the weights, are read from a table. The other inputs are the arguments of the function.

A graph can have a loop, for example, to generate text token by token. The values that go from step to step stay in the tensor library,
and on a GPU they stay in its memory. The number of steps can depend on the data, so every row is computed on its own.

The table with the weights must have an engine of the `MergeTree` family and the following columns:
- `position` – an unsigned integer, the number of the shared input: 0, 1, and so on.
- `tensor` – `Array(T)`, the elements of the weight, row by row. Its shape is the one that the graph declares for the shared input.
    `T` is `Float32`, `Float64` or an integer of up to 64 bits. The blocks of `Q8_0` are bytes, `UInt8`.
    If the weights have different types, `Variant(Array(T1), Array(T2), ...)`, which can be created with the setting [`allow_suspicious_variant_types`](/reference/settings/session-settings#allow_suspicious_variant_types).

The weights stay in memory for the next queries, up to the server setting [`tensor_weight_cache_size`](/reference/settings/server-settings/settings#tensor_weight_cache_size).
They are read again when the table changes.
On a GPU, a copy of them stays in its memory for the next queries with the same graph. A query uses the weights that the table had when the query was analyzed.

An input is a number, a `FixedArray` or an `Array`, also multidimensional. The sizes of an `Array` can differ between rows.
The dimensions of an output whose sizes follow from the graph and the types of the inputs are a `FixedArray`, and the others are an `Array`,
like the first dimension of an output of a loop.

The types of the outputs depend on the graph, so the graph must be a literal, not a scalar subquery, in the definition of a view and in `CREATE TABLE ... AS SELECT`.

The inputs cannot be `NULL`. The function requires the setting [`allow_experimental_fixed_array_type`](/reference/settings/session-settings#allow_experimental_fixed_array_type).
    )";
    FunctionDocumentation::Syntax syntax = "tensorGraphEvaluate(graph, weights_table, input1, ...)";
    FunctionDocumentation::Arguments arguments = {
        {"graph", "The graph. A constant.", {"String"}},
        {"weights_table", "The name of the table with the weights, optionally with the database: `database.table`. A constant.", {"String"}},
        {"input1, ...", "The inputs of the graph in every row, in the order of the graph.", {"FixedArray(N, T)", "Array(T)", "(U)Int*", "Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The outputs of the graph.", {"Tuple(...)"}};
    FunctionDocumentation::Examples examples = {
    {
        "Vector by matrix",
        R"(
SET allow_experimental_fixed_array_type = 1;
CREATE TABLE weights (position UInt32, tensor Array(Float32)) ENGINE = MergeTree ORDER BY position;
INSERT INTO weights VALUES (0, [1, 0, 0, 1, 1, 1]);

SELECT tensorGraphEvaluate('
(graph
    (per_row x Float32)
    (shared w Float32 (3 2))
    (output (matmul x w)))', 'weights', [1, 2, 3]::FixedArray(3, Float32)).1 AS res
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

    factory.registerFunction<TensorGraphEvaluateOverloadResolver>(documentation);
}

}

#endif
