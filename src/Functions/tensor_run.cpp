#include <Functions/TensorEngine.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTensor.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/QualifiedTableName.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTensor.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TensorWeightCache.h>
#include <Common/CurrentThread.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <exception>
#include <memory>
#include <span>

#include <fmt/ranges.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_experimental_tensor_type;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

constexpr auto function_name = "tensor_run";
/// The graph and the table with the weights.
constexpr size_t num_constant_arguments = 2;

void checkError(int32_t code, const te_error & error)
{
    TensorEngine::checkError(code, error, function_name, ErrorCodes::BAD_ARGUMENTS);
}

template <typename F>
void dispatchByElementType(TypeIndex element_type, F && f)
{
    switch (element_type)
    {
        case TypeIndex::Float32: return f(Float32{});
        case TypeIndex::Float64: return f(Float64{});
        case TypeIndex::UInt32: return f(UInt32{});
        case TypeIndex::Int8: return f(Int8{});
        case TENSOR_Q8_0: return f(UInt8{});
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the elements of a tensor: {}", element_type);
    }
}

/// `Q8_0` has 32 elements in a block of 34 bytes.
constexpr size_t q8_block_elements = 32;
constexpr size_t q8_block_bytes = 34;

/// A graph with the weights of one version of the table. Immutable, used by all threads of a query.
class Model
{
public:
    Model(std::string_view graph, TensorWeightsPtr weights_)
        : weights(std::move(weights_))
    {
        VectorWithMemoryTracking<te_shared> model_weights;
        model_weights.reserve(weights->weights.size());
        for (const auto & weight : weights->weights)
            model_weights.push_back({
                .descriptor = {
                    .dtype = TensorEngine::getDType(weight.element_type),
                    .rank = static_cast<uint32_t>(weight.rank),
                    .shape = weight.shape},
                .data = weight.data,
                .byte_len = weight.byte_len});

        te_error error;
        checkError(te_model_load(graph.data(), graph.size(), model_weights.data(), model_weights.size(), &model, &error), error);
    }

    ~Model() { te_model_release(model); }

    Model(const Model &) = delete;
    Model & operator=(const Model &) = delete;

    const te_model * get() const { return model; }

private:
    /// Not copied by `te_model_load`.
    const TensorWeightsPtr weights;
    te_model * model = nullptr;
};

using ModelPtr = std::shared_ptr<const Model>;

struct TensorDeleter
{
    void operator()(te_tensor * tensor) const { te_tensor_release(tensor); }
};
using TensorPtr = std::unique_ptr<te_tensor, TensorDeleter>;

/// Lets a query be cancelled between the steps of a loop.
class CancellationCheck
{
public:
    CancellationCheck()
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
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded in function {}", function_name);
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
    QueryStatusPtr query_status;
    std::exception_ptr exception;
};

/// The tensors of an argument. The batches refer to the data of the column.
class Input
{
public:
    Input(const ColumnWithTypeAndName & argument, size_t number_)
        : number(number_)
    {
        const IColumn * column = argument.column.get();
        if (const auto * column_const = typeid_cast<const ColumnConst *>(column))
        {
            is_constant = true;
            column = &column_const->getDataColumn();
        }
        /// For example, a scalar subquery gives a `Nullable`.
        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column))
        {
            if (const auto null_map = column_nullable->tryGetNullMapData(); null_map && std::ranges::contains(*null_map, 1))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument {} of function {} is NULL", number, function_name);
            column = &column_nullable->getNestedColumn();
        }

        if (const auto * tensors = typeid_cast<const ColumnTensor *>(column))
        {
            layout = tensors->getLayout().get();
            element_type = layout->element_type;
            element_bytes = layout->element_bytes;
            data = tensors->getData().getRawData().data();
            return;
        }

        const auto & tuple = assert_cast<const ColumnTuple &>(*column);
        shapes = &assert_cast<const ColumnArray &>(tuple.getColumn(0));
        elements = &assert_cast<const ColumnArray &>(tuple.getColumn(1));
        dimensions = assert_cast<const ColumnUInt64 &>(shapes->getData()).getData().data();
        element_type = elements->getData().getDataType();
        element_bytes = elements->getData().sizeOfValueIfFixed();
        data = elements->getData().getRawData().data();
    }

    /// The end of the range of rows, starting with `begin`, that have the same shape.
    size_t findRangeEnd(size_t begin, size_t limit) const
    {
        if (layout)
            return limit;
        checkRow(is_constant ? 0 : begin);
        if (is_constant)
            return limit;

        const auto shape = getShape(begin);
        size_t end = begin + 1;
        for (; end < limit && std::ranges::equal(shape, getShape(end)); ++end)
            checkRow(end);
        return end;
    }

    te_batch makeBatch(size_t begin, size_t end) const
    {
        const size_t first = is_constant ? 0 : begin;
        const size_t rows = is_constant ? 1 : end - begin;
        te_batch batch{.descriptor = {}, .data = nullptr, .byte_len = 0, .rows = end - begin, .is_constant = is_constant, .cache_key = nullptr};
        if (layout)
        {
            batch.descriptor = TensorEngine::makeDescriptor(*layout);
            batch.data = data + first * layout->value_bytes;
            batch.byte_len = rows * layout->value_bytes;
            return batch;
        }

        const auto shape = getShape(first);
        const size_t elements_begin = elements->getOffsets()[static_cast<ssize_t>(first) - 1];
        batch.descriptor = {
            .dtype = TensorEngine::getDType(element_type), .rank = static_cast<uint32_t>(shape.size()), .shape = shape.data()};
        batch.data = data + elements_begin * element_bytes;
        batch.byte_len = (elements->getOffsets()[first + rows - 1] - elements_begin) * element_bytes;
        return batch;
    }

private:
    std::span<const UInt64> getShape(size_t row) const
    {
        const size_t begin = shapes->getOffsets()[static_cast<ssize_t>(row) - 1];
        return {dimensions + begin, shapes->getOffsets()[row] - begin};
    }

    /// The number of elements in every row must match its shape. Otherwise the rows of a batch would be shifted.
    void checkRow(size_t row) const
    {
        const auto shape = getShape(row);
        const size_t num_elements = elements->getOffsets()[row] - elements->getOffsets()[static_cast<ssize_t>(row) - 1];

        size_t expected = 1;
        bool overflow = false;
        for (UInt64 dimension : shape)
            overflow |= __builtin_mul_overflow(expected, dimension, &expected);
        if (std::ranges::contains(shape, 0))
        {
            expected = 0;
            overflow = false;
        }

        const bool is_q8 = element_type == TENSOR_Q8_0;
        if (is_q8)
        {
            overflow |= expected % q8_block_elements != 0;
            overflow |= __builtin_mul_overflow(expected / q8_block_elements, q8_block_bytes, &expected);
        }

        if (overflow || expected != num_elements)
            throw Exception(
                ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "The tensor in argument {} of function {} has {} {}, which does not match its shape [{}]",
                number, function_name, num_elements, is_q8 ? "bytes" : "elements", fmt::join(shape, ","));
    }

    const size_t number;
    bool is_constant = false;
    TypeIndex element_type = TypeIndex::Nothing;
    size_t element_bytes = 0;
    const char * data = nullptr;

    /// Of a tensor with a fixed shape. Otherwise null, and the members below are set.
    const TensorLayout * layout = nullptr;
    const ColumnArray * shapes = nullptr;
    const ColumnArray * elements = nullptr;
    const UInt64 * dimensions = nullptr;
};

/// A column of tensors of any shapes that is being written.
struct Output
{
    explicit Output(TypeIndex element_type_)
        : element_type(element_type_)
    {
        dispatchByElementType(element_type, [&]<typename T>(T) { elements = ColumnVector<T>::create(); });
    }

    /// Appends `rows` tensors of one shape. Their elements are to be written to the returned batch.
    te_batch_output append(const te_model_result & result, size_t rows, bool is_last)
    {
        for (size_t row = 0; row < rows; ++row)
        {
            dimensions->getData().insert(result.shape, result.shape + result.rank);
            shape_offsets->getData().push_back(dimensions->size());
        }

        te_batch_output batch{
            .descriptor = {.dtype = result.dtype, .rank = result.rank, .shape = result.shape},
            .data = nullptr,
            .byte_len = result.byte_len,
            .rows = rows};
        dispatchByElementType(element_type, [&]<typename T>(T)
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

            for (size_t row = 1; row <= rows; ++row)
                offsets->getData().push_back(old_size + num_elements / rows * row);
        });
        return batch;
    }

    ColumnPtr finish()
    {
        MutableColumns columns;
        columns.push_back(ColumnArray::create(std::move(dimensions), std::move(shape_offsets)));
        columns.push_back(ColumnArray::create(std::move(elements), std::move(offsets)));
        return ColumnTuple::create(std::move(columns));
    }

    const TypeIndex element_type;
    ColumnUInt64::MutablePtr dimensions = ColumnUInt64::create();
    ColumnUInt64::MutablePtr shape_offsets = ColumnUInt64::create();
    MutableColumnPtr elements;
    ColumnUInt64::MutablePtr offsets = ColumnUInt64::create();
};

class ExecutableFunctionTensorRun final : public IExecutableFunction
{
public:
    explicit ExecutableFunctionTensorRun(ModelPtr model_) : model(std::move(model_)) {}

    String getName() const override { return function_name; }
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

        VectorWithMemoryTracking<Input> inputs;
        for (size_t i = num_constant_arguments; i < arguments.size(); ++i)
            inputs.emplace_back(arguments[i], i + 1);

        VectorWithMemoryTracking<Output> outputs;
        for (size_t i = 0; i < te_model_output_count(model->get()); ++i)
            outputs.emplace_back(TensorEngine::getElementType(te_model_output_dtype(model->get(), i)));

        VectorWithMemoryTracking<te_batch> batches(inputs.size());
        VectorWithMemoryTracking<te_descriptor> descriptors(inputs.size());
        VectorWithMemoryTracking<te_model_result> results(outputs.size());
        VectorWithMemoryTracking<te_batch_output> output_batches(outputs.size());

        if (te_model_has_loop(model->get()))
        {
            for (size_t row = 0; row < input_rows_count; ++row)
                executeLoop(inputs, outputs, row, row + 1 == input_rows_count);
            return finish(outputs);
        }

        /// The rows with the same shapes are computed at once.
        for (size_t begin = 0; begin < input_rows_count;)
        {
            size_t end = input_rows_count;
            for (const auto & input : inputs)
                end = input.findRangeEnd(begin, end);
            const size_t rows = end - begin;

            for (size_t i = 0; i < inputs.size(); ++i)
            {
                batches[i] = inputs[i].makeBatch(begin, end);
                descriptors[i] = batches[i].descriptor;
            }

            te_error error;
            checkError(
                te_model_resolve(model->get(), descriptors.data(), descriptors.size(), rows, results.data(), results.size(), &error), error);
            for (size_t i = 0; i < outputs.size(); ++i)
                output_batches[i] = outputs[i].append(results[i], rows, end == input_rows_count);
            checkError(
                te_model_execute(model->get(), batches.data(), batches.size(), output_batches.data(), output_batches.size(), &error), error);
            begin = end;
        }

        return finish(outputs);
    }

private:
    static ColumnPtr finish(VectorWithMemoryTracking<Output> & outputs)
    {
        Columns columns;
        for (auto & output : outputs)
            columns.push_back(output.finish());
        return ColumnTuple::create(std::move(columns));
    }

    /// The sizes of the results are known only after the loop. The values that go from step to step stay in Tensor Engine.
    void executeLoop(
        const VectorWithMemoryTracking<Input> & inputs, VectorWithMemoryTracking<Output> & outputs, size_t row, bool is_last) const
    {
        te_error error;
        VectorWithMemoryTracking<TensorPtr> tensors;
        VectorWithMemoryTracking<const te_tensor *> arguments;
        tensors.reserve(inputs.size());
        for (const auto & input : inputs)
        {
            /// Checks the shape.
            input.findRangeEnd(row, row + 1);
            const te_batch batch = input.makeBatch(row, row + 1);
            te_tensor * tensor = nullptr;
            checkError(te_tensor_create(&batch, &tensor, &error), error);
            tensors.emplace_back(tensor);
            arguments.push_back(tensor);
        }

        VectorWithMemoryTracking<te_tensor *> results(outputs.size());
        VectorWithMemoryTracking<TensorPtr> owned_results(outputs.size());
        CancellationCheck check;
        const int32_t code = te_model_run(
            model->get(), arguments.data(), arguments.size(), results.data(), results.size(),
            CancellationCheck::isCancelled, &check, &error);
        check.rethrowIfCancelled();
        checkError(code, error);

        for (size_t i = 0; i < results.size(); ++i)
            owned_results[i].reset(results[i]);
        for (size_t i = 0; i < outputs.size(); ++i)
        {
            const te_model_result type = te_tensor_type(results[i]);
            const te_batch_output batch = outputs[i].append(type, 1, is_last);
            checkError(te_tensor_read(results[i], batch.data, batch.byte_len, &error), error);
        }
    }

    const ModelPtr model;
};

class FunctionTensorRun final : public IFunctionBase
{
public:
    FunctionTensorRun(ModelPtr model_, DataTypes argument_types_, DataTypePtr result_type_)
        : model(std::move(model_)), argument_types(std::move(argument_types_)), result_type(std::move(result_type_))
    {
    }

    String getName() const override { return function_name; }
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
        return std::make_unique<ExecutableFunctionTensorRun>(model);
    }

private:
    const ModelPtr model;
    const DataTypes argument_types;
    const DataTypePtr result_type;
};

/// `tensor_run(graph, weights_table, inputs...)` computes, in every row, the outputs of a graph from its inputs and the shared weights.
class TensorRunOverloadResolver final : public IFunctionOverloadResolver, WithContext
{
public:
    static constexpr auto name = function_name;

    static FunctionOverloadResolverPtr create(ContextPtr context_)
    {
        TensorEngine::checkVersion();
        return std::make_unique<TensorRunOverloadResolver>(std::move(context_));
    }

    explicit TensorRunOverloadResolver(ContextPtr context_) : WithContext(context_) {}

    String getName() const override { return name; }
    bool isVariadic() const override { return true; }
    size_t getNumberOfArguments() const override { return 0; }
    ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {0, 1}; }
    bool isDeterministic() const override { return false; }
    bool isExpensive() const override { return true; }
    bool useDefaultImplementationForNulls() const override { return false; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName &) const override { return {}; } /// Not used, see `buildImpl`.

    FunctionBasePtr buildImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &) const override
    {
        const auto context = getContext();
        if (!context->getSettingsRef()[Setting::allow_experimental_tensor_type])
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Function {} is experimental. Set setting allow_experimental_tensor_type = 1 in order to allow it", name);

        if (arguments.size() < num_constant_arguments)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "Function {} needs a graph, a table with weights, and the inputs of the graph. Got {} arguments", name, arguments.size());

        const auto graph = getConstantString(arguments, 0);
        const auto table_name = QualifiedTableName::parseFromString(String(getConstantString(arguments, 1)));
        const auto table_id = context->resolveStorageID({table_name.database, table_name.table});

        auto model = std::make_shared<const Model>(graph, getTensorWeights(table_id, context));
        /// Resolved on the executing server, like the table of `joinGet`.
        context->addDistributedPlanLocalObject(DistributedPlanLocalObject::Kind::TensorWeights, table_id.getFullTableName());

        const size_t num_inputs = te_model_input_count(model->get());
        if (arguments.size() != num_constant_arguments + num_inputs)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "The graph in function {} has {} inputs, but {} are passed", name, num_inputs, arguments.size() - num_constant_arguments);

        DataTypes argument_types;
        for (size_t i = 0; i < arguments.size(); ++i)
        {
            argument_types.push_back(arguments[i].type);
            if (i < num_constant_arguments)
                continue;

            const auto type = removeNullable(arguments[i].type);
            const auto expected = TensorEngine::getElementType(te_model_input_dtype(model->get(), i - num_constant_arguments));
            std::optional<TypeIndex> element_type;
            if (const auto * tensor_type = typeid_cast<const DataTypeTensor *>(type.get()))
                element_type = tensor_type->getLayout()->element_type;
            else
                element_type = tryGetElementTypeOfDynamicTensor(*type);
            if (element_type != expected)
                throw Exception(
                    ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of argument {} of function {}, expected {}",
                    arguments[i].type->getName(), i + 1, name, getDynamicTensorTypeName(expected));
        }

        DataTypes output_types;
        for (size_t i = 0; i < te_model_output_count(model->get()); ++i)
            output_types.push_back(createDynamicTensorType(TensorEngine::getElementType(te_model_output_dtype(model->get(), i))));

        return std::make_unique<FunctionTensorRun>(std::move(model), std::move(argument_types), make_intrusive<DataTypeTuple>(output_types));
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

REGISTER_FUNCTION(TensorRun)
{
    FunctionDocumentation::Description description = R"(
Computes a graph of tensor operations, for example, a machine learning model, in every row.

The graph is an S-expression in the text format of Tensor Engine, which is described in its [guide](https://github.com/knoguchi/tensor-engine/blob/e69f298/tensor-engine-ir/docs/graph-language.md).
Its shared inputs, the weights, are read from a table. The other inputs are the arguments of the function.

A graph can have a loop, for example, to generate text token by token. The values that go from step to step stay in Tensor Engine,
and on a GPU they stay in its memory. The number of steps can depend on the data, so every row is computed on its own.

The table with the weights must have an engine of the `MergeTree` family and the following columns:
- `position` – an unsigned integer, the number of the shared input: 0, 1, and so on.
- `tensor` – `Tensor(T)`, the weight. If the weights have different types, `Variant(Tensor(T1), Tensor(T2), ...)`,
  which can be created with the setting [`allow_suspicious_variant_types`](/reference/settings/session-settings#allow_suspicious_variant_types).

The weights stay in memory for the next queries, up to the server setting [`tensor_weight_cache_size`](/reference/settings/server-settings/settings#tensor_weight_cache_size).
They are read again when the table changes. A query uses the weights that the table had when the query was analyzed.

The types of the outputs are known from the graph, so the graph must be a literal, not a scalar subquery, in the definition of a view and in `CREATE TABLE ... AS SELECT`.

The inputs cannot be `NULL`. The function requires the setting [`allow_experimental_tensor_type`](/reference/settings/session-settings#allow_experimental_tensor_type).
    )";
    FunctionDocumentation::Syntax syntax = "tensor_run(graph, weights_table, input1, ...)";
    FunctionDocumentation::Arguments arguments = {
        {"graph", "The graph. A constant.", {"String"}},
        {"weights_table", "The name of the table with the weights, optionally with the database: `database.table`. A constant.", {"String"}},
        {"input1, ...", "The inputs of the graph in every row, in the order of the graph.", {"Tensor(T)", "Tensor(T, shape)"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The outputs of the graph.", {"Tuple(Tensor(T), ...)"}};
    FunctionDocumentation::Examples examples = {
    {
        "Vector by matrix",
        R"(
SET allow_experimental_tensor_type = 1;
CREATE TABLE weights (position UInt32, tensor Tensor(Float32)) ENGINE = MergeTree ORDER BY position;
INSERT INTO weights VALUES (0, ([3, 2], [1, 0, 0, 1, 1, 1]));

SELECT tensor_run('
(graph
  (per_row x Float32)
  (shared w Float32 (3 2))
  (output (matmul x w)))', 'weights', ([3], [1, 2, 3])::Tensor(Float32)).1 AS res
        )",
        R"(
┌─res─────────┐
│ ([2],[4,5]) │
└─────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {27, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::MachineLearning;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<TensorRunOverloadResolver>(documentation);
}

}

#endif
