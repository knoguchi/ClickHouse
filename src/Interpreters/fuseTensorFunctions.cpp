#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/TensorGraph.h>
#include <Functions/TensorLayout.h>
#include <Functions/TensorLoop.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/fuseTensorFunctions.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <ranges>
#include <stack>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

using Node = ActionsDAG::Node;
using NodeRawConstPtrs = ActionsDAG::NodeRawConstPtrs;

/// The type of elements if the value is a tensor, and the type itself otherwise.
TypeIndex getElementType(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->element_type : type->getTypeId();
}

size_t getRank(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->sizes.size() : 0;
}

bool hasUnknownSizes(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape && shape->hasUnknownSizes();
}

/// `arrayFold` that has become a loop.
struct TensorLoopFunction
{
    TensorOperations operations;
    TensorLoop loop;
    /// The captured values, the arrays, and the initial accumulator.
    NodeRawConstPtrs operands;
    size_t num_arrays = 0;
};

/// The number of the element, from 0, that `tupleElement` or `getSubcolumn` returns.
std::optional<size_t> tryGetTupleElement(const Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column || node.children.size() != 2
        || (node.function_base->getName() != "tupleElement" && node.function_base->getName() != "getSubcolumn"))
        return {};
    const auto * tuple = typeid_cast<const DataTypeTuple *>(node.children.at(0)->result_type.get());
    const auto * index = node.children.at(1)->getWithoutAlias();
    if (!tuple || !index->column)
        return {};
    /// A constant without rows, as in a header, still has its value.
    const auto * column_const = typeid_cast<const ColumnConst *>(index->column.get());
    const IColumn & column = column_const ? column_const->getDataColumn() : *index->column;
    if (column.empty())
        return {};
    if (isString(index->result_type))
        return tuple->tryGetPositionByName(column.getDataAt(0));
    if (!isUInt8(index->result_type) && !isUInt16(index->result_type) && !isUInt32(index->result_type) && !isUInt64(index->result_type))
        return {};
    const UInt64 number = column.getUInt(0);
    if (number == 0 || number > tuple->getElements().size())
        return {};
    return number - 1;
}

/// Longer loops are left to `arrayFold`.
constexpr size_t max_operations_of_fold = 1000;

/** Translates `arrayMap` and `arrayFold` of tensors.
  *
  * `arrayFold` of constant arrays is a loop with a known number of steps, so the expression of the lambda function is repeated for each of
  * them. The accumulator is a tensor, and the elements of the arrays are constant numbers or tensors, for example, the weights of a layer.
  *
  * If the accumulator is a tuple, `arrayFold` becomes a loop of Tensor Engine, see `tryTranslateLoop`. Only then a tensor can also have
  * dimensions that are an `Array`, whose sizes are not known.
  *
  * For `arrayMap`, the expression of the lambda function is computed for whole tensors instead of single elements.
  * A lambda argument becomes a tensor with one more dimension at the front. Broadcasting aligns the last dimensions,
  * so an operation must not combine it with a value that has more dimensions than the argument, for example, a number with a vector.
  */
class LambdaTranslator
{
public:
    static std::optional<TensorFunction> tryTranslateFold(const Node & node)
    {
        if (!isTensorType(node.result_type))
            return {};
        const auto lambda = tryGetLambda(node.children.at(0), nullptr);
        if (!lambda)
            return {};

        LambdaTranslator translator(getElementType(node.result_type));
        auto & function = translator.function;
        translator.addCapturedOperands(*lambda);
        const Value accumulator{.number = function.operands.size(), .is_mapped = false};
        function.operands.push_back(node.children.back());
        const auto result = translator.translateFold(node, *lambda, accumulator, nullptr);
        if (!result || function.operations.empty() || result->number + 1 != function.operands.size() + function.operations.size())
            return {};
        function.is_loop = true;
        return function;
    }

    static std::optional<TensorFunction> tryTranslateMap(const Node & node)
    {
        /// The type of the result is a tensor only if all arrays are `FixedArray` of the same size.
        if (!isTensorType(node.result_type))
            return {};
        const auto lambda = tryGetLambda(node.children.at(0), nullptr);
        if (!lambda)
            return {};

        LambdaTranslator translator(getElementType(node.result_type));
        translator.addCapturedOperands(*lambda);
        Values arrays;
        for (size_t i = 1; i < node.children.size(); ++i)
        {
            if (!translator.isSupportedType(node.children[i]->result_type))
                return {};
            arrays.push_back({.number = translator.function.operands.size(), .is_mapped = true});
            translator.function.operands.push_back(node.children[i]);
        }
        const auto result = translator.translateLambda(*lambda, arrays, /*is_map=*/ true);

        /// Without operations, the function returns its argument. The result of the last operation is the result of the function.
        const auto & function = translator.function;
        if (!result || function.operations.empty() || result->number + 1 != function.operands.size() + function.operations.size())
            return {};
        return function;
    }

    /** `arrayFold` with a tuple as the accumulator. Its elements are the states: `UInt32`, tensors, and arrays that only grow: every step
      * appends the same number of elements to them. The elements of the arrays that are folded must not be used, only their number is known.
      *
      * `if(condition, accumulator, next)`, where the condition depends only on the accumulator, ends the loop: once the condition is true,
      * the accumulator does not change any more.
      *
      * If `result_state` is set, only this element of the result is needed.
      */
    static std::optional<TensorLoopFunction> tryTranslateLoop(const Node & node, std::optional<size_t> result_state)
    {
        const auto * tuple = typeid_cast<const DataTypeTuple *>(node.result_type.get());
        const auto lambda = tuple ? tryGetLambda(node.children.at(0), nullptr) : std::nullopt;
        if (!lambda)
            return {};

        TensorLoop loop;
        loop.result_state = result_state;
        std::optional<TypeIndex> element_type;
        for (const auto & type : tuple->getElements())
        {
            using Kind = TensorLoop::State::Kind;
            auto & state = loop.states.emplace_back();
            state.type = type;
            const auto shape = tryGetTensorShape(type);
            const auto * array = typeid_cast<const DataTypeArray *>(type.get());
            if (WhichDataType(type).isUInt32())
                state.kind = Kind::Number;
            else if (array && WhichDataType(array->getNestedType()).isUInt32())
                state.kind = Kind::Array;
            else if (shape && (isTensorType(type) || (array && std::ranges::count(shape->sizes, TensorShape::UNKNOWN_SIZE) == 1)))
            {
                state.kind = array ? Kind::Array : Kind::Tensor;
                if (element_type && *element_type != shape->element_type)
                    return {};
                element_type = shape->element_type;
            }
            else
                return {};
        }
        if (!element_type)
            return {};
        loop.element_type = *element_type;

        /// A number in the graph is less than the one of the query by an offset, because positions are from 0 there. The offset is known
        /// after the translation of the step, and has to be the same before it. In the query, a state is usually a position from 0 or from 1.
        for (UInt32 offset : {0, 1})
        {
            for (auto & state : loop.states)
                state.offset = offset;
            if (auto result = tryTranslateLoop(node, *lambda, loop))
                return result;
            /// With the offsets that the first step has found.
            if (auto result = tryTranslateLoop(node, *lambda, loop))
                return result;
        }
        return {};
    }

private:
    struct Lambda;

    /// With the assumed offsets of the states. It fails if they are other ones, which are then in `loop`.
    static std::optional<TensorLoopFunction> tryTranslateLoop(const Node & node, const Lambda & lambda, TensorLoop & loop)
    {
        LambdaTranslator translator(loop.element_type);
        translator.loop = &loop;
        loop.until.reset();
        translator.addCapturedOperands(lambda);
        TensorLoopFunction result;
        result.num_arrays = node.children.size() - 2;
        auto & operands = translator.function.operands;
        operands.insert(operands.end(), node.children.begin() + 1, node.children.end());

        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            TensorOperation operation;
            operation.state = i;
            loop.states[i].current = translator.addOperation(std::move(operation), false).number;
        }
        const auto next = translator.translateStep(lambda);
        if (!next)
            return {};

        bool is_changed = false;
        bool are_offsets_equal = true;
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            auto & state = loop.states[i];
            const auto & value = next->at(i);
            state.next = value.number;
            if (!state.isChanged())
                continue;
            is_changed |= !loop.result_state || *loop.result_state == i;
            if (state.kind == TensorLoop::State::Kind::Array)
            {
                if (value.grown_state != i)
                    return {};
                state.appended = value.appended;
            }
            else if (value.grown_state)
                return {};
            if (state.kind == TensorLoop::State::Kind::Number)
                are_offsets_equal &= state.offset == value.offset;
            state.offset = value.offset;
        }
        if (!is_changed || !are_offsets_equal)
            return {};

        result.operands = std::move(operands);
        result.operations = std::move(translator.function.operations);
        result.loop = loop;
        return result;
    }

    struct Value
    {
        size_t number;
        /// Whether it depends on the arguments of the lambda function, so it has the additional dimensions.
        bool is_mapped;
        /// If it is set, the value is this state of the loop with the value `appended` after it.
        std::optional<size_t> grown_state = std::nullopt;
        size_t appended = 0;
        /// For numbers of `UInt32`: what has to be added to the value of the graph, modulo 2^32.
        UInt32 offset = 0;
    };
    using Values = VectorWithMemoryTracking<Value>;

    struct Constant
    {
        ColumnPtr column;
        DataTypePtr type;
    };

    struct Scope;

    struct Lambda
    {
        const LambdaCapture & capture;
        const ActionsDAG & body;
        /// Either nodes, or constants if the function without other captured values has become a constant.
        NodeRawConstPtrs captured_nodes;
        ColumnsWithTypeAndName captured_constants;
        /// The expression with the captured nodes, or nullptr if they are outside of the translated function.
        Scope * scope;
    };

    struct Scope
    {
        UnorderedMapWithMemoryTracking<String, Value> inputs;
        /// A lambda function that does not depend on the arguments of the outer one is captured by it.
        UnorderedMapWithMemoryTracking<String, Lambda> lambdas;
        /// Captured constants of all types, for example, the subscripts of `einsum`.
        UnorderedMapWithMemoryTracking<String, Constant> constants;
        UnorderedMapWithMemoryTracking<const Node *, Value> values;
        /// The name of the accumulator if it is the lambda function of the loop.
        String accumulator = {};
        /// Like `values`, for integers.
        UnorderedMapWithMemoryTracking<const Node *, Value> numbers = {};
    };

    explicit LambdaTranslator(TypeIndex element_type_) : element_type(element_type_) { }

    static std::optional<Lambda> tryGetLambda(const IColumn & constant)
    {
        const auto * column_const = typeid_cast<const ColumnConst *>(&constant);
        const auto * column = typeid_cast<const ColumnFunction *>(column_const ? &column_const->getDataColumn() : &constant);
        const auto * function = column ? typeid_cast<const FunctionExpression *>(column->getFunction().get()) : nullptr;
        if (!function)
            return {};
        return Lambda{function->getCapture(), function->getActionsDAGForSemanticAnalysis(), {}, column->getCapturedColumns(), nullptr};
    }

    static std::optional<Lambda> tryGetLambda(const Node * node, Scope * scope)
    {
        node = node->getWithoutAlias();
        if (node->column)
            return tryGetLambda(*node->column);
        if (node->type == ActionsDAG::ActionType::INPUT && scope)
        {
            const auto it = scope->lambdas.find(node->result_name);
            if (it != scope->lambdas.end())
                return it->second;
            return {};
        }

        const auto * function = typeid_cast<const FunctionCapture *>(node->function_base.get());
        if (!function)
            return {};
        return Lambda{function->getCapture(), function->getActionsDAGForSemanticAnalysis(), node->children, {}, scope};
    }

    /// Other captured values, for example, the name of the type in a cast, are not operands.
    void addCapturedOperands(const Lambda & lambda)
    {
        checkStackSize();

        for (const auto * captured : lambda.captured_nodes)
        {
            if (isSupportedType(captured->result_type))
            {
                if (captured_operands.emplace(captured, Value{.number = function.operands.size(), .is_mapped = false}).second)
                    function.operands.push_back(captured);
            }
            else if (const auto captured_lambda = tryGetLambda(captured, nullptr))
                addCapturedOperands(*captured_lambda);
        }
    }

    bool isSupportedType(const DataTypePtr & type) const
    {
        if (isTensorType(type) || (loop && tryGetTensorShape(type)))
            return getElementType(type) == element_type;
        return isNativeNumber(type);
    }

    static std::optional<Constant> tryGetConstant(const Node * node, const Scope * scope)
    {
        node = node->getWithoutAlias();
        if (node->column)
            return Constant{node->column, node->result_type};
        if (node->type == ActionsDAG::ActionType::INPUT && scope)
            if (const auto it = scope->constants.find(node->result_name); it != scope->constants.end())
                return it->second;
        return {};
    }

    /// The value is in the first row. A constant without rows, as in a header, still has its value.
    static ColumnPtr getConstantData(const ColumnPtr & column)
    {
        const auto * column_const = typeid_cast<const ColumnConst *>(column.get());
        return column_const ? column_const->getDataColumnPtr() : column;
    }

    std::optional<Value> addConstant(const ColumnPtr & column, const DataTypePtr & type)
    {
        const ColumnPtr data = getConstantData(column);
        return data->empty() ? std::nullopt : addConstant(data, 0, type);
    }

    /// The steps of a loop use the same constants.
    std::optional<Value> addConstant(const ColumnPtr & column, size_t index, const DataTypePtr & type)
    {
        const auto key = std::make_pair(column.get(), index);
        if (const auto it = constant_values.find(key); it != constant_values.end())
            return it->second;
        const auto value = addConstantImpl(column, index, type);
        if (value)
            constant_values.emplace(key, *value);
        return value;
    }

    std::optional<Value> addConstantImpl(const ColumnPtr & column, size_t index, const DataTypePtr & type)
    {
        if (!isSupportedType(type) || hasUnknownSizes(type))
            return {};
        if (isTensorType(type))
        {
            TensorOperation operation;
            operation.constant = TensorConstant{.column = column, .index = index, .layout = tryGetTensorLayout(type)};
            return addOperation(std::move(operation), /*is_mapped=*/ false);
        }
        const Float64 number = column->getFloat64(index);
        /// The format of graphs has no such numbers.
        if (!std::isfinite(number) || (element_type == TypeIndex::Float32 && !std::isfinite(static_cast<Float32>(number))))
            return {};
        return addOperation({.name = "scalar", .einsum = nullptr, .operands = {}, .number = number}, /*is_mapped=*/ false);
    }

    Value addOperation(TensorOperation operation, bool is_mapped)
    {
        function.operations.push_back(std::move(operation));
        return {.number = function.operands.size() + function.operations.size() - 1, .is_mapped = is_mapped};
    }

    /// The arrays are constant, so that the number of steps is known.
    /// `scope` is the one of `node`, or nullptr if it is not in another translated function.
    std::optional<Value> translateFold(const Node & node, const Lambda & lambda, Value accumulator, const Scope * scope)
    {
        struct Array
        {
            ColumnPtr elements;
            DataTypePtr type;
        };
        VectorWithMemoryTracking<Array> arrays;
        std::optional<size_t> num_steps;
        for (size_t i = 1; i + 1 < node.children.size(); ++i)
        {
            const auto constant = tryGetConstant(node.children[i], scope);
            if (!constant)
                return {};
            const ColumnPtr data = getConstantData(constant->column);
            const IColumn & column = *data;
            if (column.empty())
                return {};

            size_t size = 0;
            if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(&column))
            {
                size = assert_cast<const DataTypeFixedArray &>(*constant->type).getArraySize();
                arrays.push_back({fixed_array->getDataPtr(), assert_cast<const DataTypeFixedArray &>(*constant->type).getNestedType()});
            }
            else if (const auto * array = typeid_cast<const ColumnArray *>(&column))
            {
                size = array->getOffsets()[0];
                arrays.push_back({array->getDataPtr(), assert_cast<const DataTypeArray &>(*constant->type).getNestedType()});
            }
            else
                return {};
            /// Different sizes are an error, which the function reports.
            if (num_steps && *num_steps != size)
                return {};
            num_steps = size;
        }

        for (size_t step = 0; step < num_steps.value_or(0); ++step)
        {
            Values arguments{accumulator};
            for (const auto & array : arrays)
            {
                const auto element = addConstant(array.elements, step, array.type);
                if (!element)
                    return {};
                arguments.push_back(*element);
            }
            const auto result = translateLambda(lambda, arguments, /*is_map=*/ false);
            if (!result || function.operations.size() > max_operations_of_fold)
                return {};
            accumulator = *result;
        }
        return accumulator;
    }

    /// Without the arguments of the lambda function.
    Scope makeScope(const Lambda & lambda)
    {
        Scope scope;
        const auto & captured_names = lambda.capture.captured_names;
        for (size_t i = 0; i < lambda.captured_constants.size(); ++i)
        {
            const auto & constant = lambda.captured_constants[i];
            if (auto captured_lambda = tryGetLambda(*constant.column))
                scope.lambdas.emplace(captured_names.at(i), std::move(*captured_lambda));
            else
            {
                scope.constants.emplace(captured_names.at(i), Constant{constant.column, constant.type});
                if (const auto value = addConstant(constant.column, constant.type))
                    scope.inputs.emplace(captured_names.at(i), *value);
            }
        }
        for (size_t i = 0; i < lambda.captured_nodes.size(); ++i)
        {
            const auto * captured = lambda.captured_nodes[i];
            if (auto constant = tryGetConstant(captured, lambda.scope))
                scope.constants.emplace(captured_names.at(i), std::move(*constant));
            if (!isSupportedType(captured->result_type))
            {
                if (auto captured_lambda = tryGetLambda(captured, lambda.scope))
                    scope.lambdas.emplace(captured_names.at(i), std::move(*captured_lambda));
                continue;
            }
            const auto value = lambda.scope ? translate(captured, *lambda.scope) : captured_operands.at(captured);
            /// The dimensions of a value that depends on the arguments of the outer function would not be aligned.
            if (value && !value->is_mapped)
                scope.inputs.emplace(captured_names.at(i), *value);
        }
        return scope;
    }

    static const Node * tryGetResult(const Lambda & lambda)
    {
        for (const auto * output : lambda.body.getOutputs())
            if (output->result_name == lambda.capture.return_name)
                return output->getWithoutAlias();
        return nullptr;
    }

    std::optional<Value> translateLambda(const Lambda & lambda, const Values & arguments, bool is_map)
    {
        Scope scope = makeScope(lambda);
        size_t number = 0;
        for (const auto & argument : lambda.capture.lambda_arguments)
            scope.inputs.insert_or_assign(argument.name, arguments.at(number++));

        const auto * output = tryGetResult(lambda);
        const auto result = output ? translate(output, scope) : std::nullopt;
        /// If the result of `arrayMap` does not depend on the arguments, it has to be repeated, which is not supported.
        if (!result || result->is_mapped != is_map || result->grown_state || getElementType(output->result_type) != element_type)
            return {};
        return result;
    }

    /// The next values of all states.
    std::optional<Values> translateStep(const Lambda & lambda)
    {
        Scope scope = makeScope(lambda);
        for (const auto & argument : lambda.capture.lambda_arguments)
            scope.inputs.erase(argument.name);
        scope.accumulator = lambda.capture.lambda_arguments.front().name;

        const auto is_accumulator = [&](const Node * node)
        {
            node = node->getWithoutAlias();
            return node->type == ActionsDAG::ActionType::INPUT && node->result_name == scope.accumulator;
        };

        const auto * output = tryGetResult(lambda);
        if (!output)
            return {};
        output = skipTupleCast(output);
        if (isFunction(output, "if") && is_accumulator(output->children.at(1)))
        {
            loop->until = translateCondition(*output->children.at(0)->getWithoutAlias(), scope);
            if (!loop->until)
                return {};
            output = skipTupleCast(output->children.at(2)->getWithoutAlias());
        }
        if (!isFunction(output, "tuple"))
            return {};

        Values result;
        for (size_t i = 0; i < loop->states.size(); ++i)
        {
            const auto * element = output->children.at(i);
            const auto & state = loop->states[i];
            const bool has_numbers = state.kind == TensorLoop::State::Kind::Number || isArrayOfUInt32(state.type);
            const auto value = has_numbers ? translateNumbers(element, scope) : translate(element, scope);
            if (!value || value->is_mapped)
                return {};
            /// Its operands have the same dimensions, but a tensor cannot get another shape.
            if (!has_numbers && !isSameShape(element->result_type, state.type))
                return {};
            result.push_back(*value);
        }
        return result;
    }

    static bool isFunction(const Node * node, std::string_view name)
    {
        return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base && node->function_base->getName() == name;
    }

    static bool isCast(const Node * node) { return isFunction(node, "_CAST") || isFunction(node, "CAST"); }

    static bool isArrayOfUInt32(const DataTypePtr & type)
    {
        const auto * array = typeid_cast<const DataTypeArray *>(type.get());
        return array && WhichDataType(array->getNestedType()).isUInt32();
    }

    /// A cast to the type of the accumulator, for example, for the names of the elements. The elements are checked on their own.
    static const Node * skipTupleCast(const Node * node)
    {
        while (isCast(node) && typeid_cast<const DataTypeTuple *>(node->children.at(0)->result_type.get()))
            node = node->children.at(0)->getWithoutAlias();
        return node;
    }

    /// The sizes that are not known are equal to any size.
    static bool isSameShape(const DataTypePtr & lhs, const DataTypePtr & rhs)
    {
        const auto a = tryGetTensorShape(lhs);
        const auto b = tryGetTensorShape(rhs);
        return a && b && a->element_type == b->element_type
            && std::ranges::equal(a->sizes, b->sizes, [](UInt64 x, UInt64 y)
               { return x == y || x == TensorShape::UNKNOWN_SIZE || y == TensorShape::UNKNOWN_SIZE; });
    }

    /// `state.1` or `state.name`
    std::optional<Value> tryGetState(const Node * node, const Scope & scope) const
    {
        node = node->getWithoutAlias();
        const auto index = loop ? tryGetTupleElement(*node) : std::nullopt;
        if (!index)
            return {};
        const auto * tuple = node->children[0]->getWithoutAlias();
        if (tuple->type != ActionsDAG::ActionType::INPUT || scope.accumulator.empty() || tuple->result_name != scope.accumulator)
            return {};
        const auto & state = loop->states.at(*index);
        return Value{.number = state.current, .is_mapped = false, .offset = state.offset};
    }

    /// `UInt32` that depends on the states, or an array to which such numbers are appended.
    std::optional<Value> translateNumbers(const Node * node, Scope & scope)
    {
        checkStackSize();
        node = node->getWithoutAlias();
        if (const auto it = scope.numbers.find(node); it != scope.numbers.end())
            return it->second;
        const auto value = translateNumbersImpl(node, scope);
        if (value)
            scope.numbers.emplace(node, *value);
        return value;
    }

    std::optional<Value> translateNumbersImpl(const Node * node, Scope & scope)
    {
        if (auto state = tryGetState(node, scope))
            return state;
        if (node->type != ActionsDAG::ActionType::FUNCTION || node->column)
            return {};
        const String & name = node->function_base->getName();

        if (isCast(node) || name == "toUInt32" || name == "toUInt64" || name == "toInt64")
        {
            const WhichDataType type(node->result_type);
            if (type.isUInt32() || type.isUInt64() || type.isInt64() || isArrayOfUInt32(node->result_type))
                return translateNumbers(node->children.at(0), scope);
            return {};
        }
        if (name == "arrayConcat" || name == "arrayPushBack")
            return translateAppend(*node, scope, /*has_numbers=*/ true);
        if (name == "plus" || name == "minus")
        {
            const auto number = translateNumbers(node->children.at(0), scope);
            const auto addend = tryGetInteger(node->children.at(1), scope);
            if (!number || !addend || !isInteger(node->children.at(0)->result_type))
                return {};
            auto result = *number;
            result.offset += static_cast<UInt32>(name == "plus" ? *addend : -*addend);
            return result;
        }
        /// The position of the first largest element, from 1.
        if (name == "indexOf")
        {
            const auto * array = node->children.at(0)->getWithoutAlias();
            const auto * largest = node->children.at(1)->getWithoutAlias();
            if (!isTensorType(array->result_type) || getRank(array->result_type) != 1 || getElementType(array->result_type) != element_type
                || !isFunction(largest, "arrayMax") || largest->children.size() != 1 || largest->children[0]->getWithoutAlias() != array)
                return {};
            const auto value = translate(array, scope);
            if (!value || value->is_mapped)
                return {};
            auto result = addExpression("(top_k_indices $0 1)", {value->number});
            result.offset = 1;
            return result;
        }
        return {};
    }

    static std::optional<Int64> tryGetInteger(const Node * node, const Scope & scope)
    {
        const auto constant = tryGetConstant(node, &scope);
        if (!constant || !isInteger(constant->type) || !isNativeNumber(constant->type))
            return {};
        const ColumnPtr data = getConstantData(constant->column);
        if (data->empty())
            return {};
        const Int64 value = WhichDataType(constant->type).isNativeInt() ? data->getInt(0) : static_cast<Int64>(data->getUInt(0));
        /// Larger numbers would not be equal modulo 2^32.
        if (value < 0 ? value < -static_cast<Int64>(max_integer) : value > static_cast<Int64>(max_integer))
            return {};
        return value;
    }

    /// `has(array, number)`, `number IN (...)` or `number = constant`. The result is not zero if the condition is true.
    std::optional<size_t> translateCondition(const Node & node, Scope & scope)
    {
        VectorWithMemoryTracking<UInt64> numbers;
        const Node * number_node = nullptr;
        if (isFunction(&node, "has"))
        {
            const auto constant = tryGetConstant(node.children.at(0), &scope);
            const auto * type = constant ? typeid_cast<const DataTypeArray *>(constant->type.get()) : nullptr;
            const ColumnPtr data = type ? getConstantData(constant->column) : nullptr;
            const auto * array = data && !data->empty() ? typeid_cast<const ColumnArray *>(data.get()) : nullptr;
            if (!array || !WhichDataType(type->getNestedType()).isNativeUInt())
                return {};
            for (size_t i = 0; i < array->getOffsets()[0]; ++i)
                numbers.push_back(array->getData().getUInt(i));
            number_node = node.children.at(1);
        }
        else if (isFunction(&node, "in"))
        {
            const auto constant = tryGetConstant(node.children.at(1), &scope);
            const auto * set = constant ? typeid_cast<const ColumnSet *>(getConstantData(constant->column).get()) : nullptr;
            const auto * elements = set ? typeid_cast<const FutureSetFromTuple *>(set->getData().get()) : nullptr;
            if (!elements)
                return {};
            /// They have the type of the number.
            const Columns columns = elements->getKeyColumns();
            if (columns.size() != 1 || !typeid_cast<const ColumnUInt32 *>(columns[0].get()))
                return {};
            for (size_t i = 0; i < columns[0]->size(); ++i)
                numbers.push_back(columns[0]->getUInt(i));
            number_node = node.children.at(0);
        }
        else if (isFunction(&node, "equals"))
        {
            for (size_t i = 0; i < 2 && !number_node; ++i)
            {
                const auto constant = tryGetInteger(node.children.at(i), scope);
                if (!constant || *constant < 0)
                    continue;
                numbers.push_back(*constant);
                number_node = node.children.at(1 - i);
            }
        }
        if (!number_node)
            return {};

        const auto number = translateNumbers(number_node, scope);
        if (!number || number->grown_state || !WhichDataType(number_node->result_type).isUInt32())
            return {};
        TensorOperation operation;
        for (UInt64 value : numbers)
            if (value <= std::numeric_limits<UInt32>::max())
                operation.indices.push_back(static_cast<UInt32>(value) - number->offset);
        if (operation.indices.empty())
            return {};
        const auto set = addOperation(std::move(operation), /*is_mapped=*/ false);
        return addExpression("(contains $0 (reshape $1 1))", {set.number, number->number}).number;
    }

    Value addExpression(String expression, VectorWithMemoryTracking<size_t> operands)
    {
        TensorOperation operation;
        operation.expression = std::move(expression);
        operation.operands = std::move(operands);
        return addOperation(std::move(operation), /*is_mapped=*/ false);
    }

    /// `arrayConcat(state, tensor)`, `arrayConcat(state, [element])` or `arrayPushBack(state, element)`
    std::optional<Value> translateAppend(const Node & node, Scope & scope, bool has_numbers)
    {
        const auto state = node.children.size() == 2 ? tryGetState(node.children[0], scope) : std::nullopt;
        if (!state)
            return {};
        const size_t state_number
            = std::ranges::find(loop->states, state->number, &TensorLoop::State::current) - loop->states.begin();
        const auto & type = loop->states[state_number].type;
        if (loop->states[state_number].kind != TensorLoop::State::Kind::Array)
            return {};
        const auto & element_data_type = assert_cast<const DataTypeArray &>(*type).getNestedType();

        const auto * appended = node.children[1]->getWithoutAlias();
        const bool is_push = node.function_base->getName() == "arrayPushBack";
        const bool is_element = is_push || (isFunction(appended, "array") && appended->children.size() == 1);
        if (is_element && !is_push)
            appended = appended->children[0]->getWithoutAlias();
        const auto value = has_numbers ? (is_element ? translateNumbers(appended, scope) : std::nullopt)
            : isSupportedType(appended->result_type)     ? translate(appended, scope)
                                                         : std::nullopt;
        if (!value || value->is_mapped || value->grown_state)
            return {};

        Value rows = *value;
        if (has_numbers)
        {
            if (!isInteger(appended->result_type))
                return {};
            rows = addExpression("(reshape $0 1)", {value->number});
        }
        else if (is_element)
        {
            const auto & shape = isTensorType(element_data_type) ? tryGetTensorLayout(element_data_type)->shape : VectorWithMemoryTracking<UInt64>{};
            if (shape.empty() ? getRank(appended->result_type) != 0 : !isSameShape(appended->result_type, element_data_type))
                return {};
            rows = addExpression(fmt::format("(reshape $0 1 {})", fmt::join(shape, " ")), {value->number});
        }
        else
        {
            /// Every step appends the same number of elements.
            if (!isTensorType(appended->result_type) || !isSameShape(appended->result_type, type))
                return {};
            /// An operand could not be an output of the graph.
            rows = addExpression(
                fmt::format("(reshape $0 {})", fmt::join(tryGetTensorLayout(appended->result_type)->shape, " ")), {value->number});
        }

        auto result = addExpression("(concat $0 $1 0)", {state->number, rows.number});
        result.grown_state = state_number;
        result.appended = rows.number;
        result.offset = value->offset;
        return result;
    }

    /// `tensor[number]`, where the number is `UInt32` that depends on the states, or `length(state) + 1`.
    std::optional<Value> translateRow(const Node & node, Scope & scope)
    {
        const auto & type = node.children.at(0)->result_type;
        if (!isTensorType(type) || !isTensorType(node.result_type) || !isSupportedType(type))
            return {};
        const auto tensor = translate(node.children[0], scope);
        if (!tensor || tensor->is_mapped)
            return {};
        const auto shape = fmt::format("{}", fmt::join(tryGetTensorLayout(node.result_type)->shape, " "));

        /// The number of elements before the current step.
        const auto * index = node.children.at(1)->getWithoutAlias();
        Int64 begin = -1;
        while (isFunction(index, "plus") || isFunction(index, "minus"))
        {
            const auto addend = tryGetInteger(index->children.at(1), scope);
            if (!addend)
                return {};
            begin += isFunction(index, "plus") ? *addend : -*addend;
            index = index->children.at(0)->getWithoutAlias();
        }
        if (isFunction(index, "length"))
        {
            const auto state = tryGetState(index->children.at(0), scope);
            const bool is_array = state && std::ranges::any_of(loop->states, [&](const auto & other)
                { return other.current == state->number && other.kind == TensorLoop::State::Kind::Array; });
            if (!is_array || begin < 0)
                return {};
            return addExpression(
                fmt::format("(reshape (slice $0 0 (add (size $1 0) {}) 1) {})", begin, shape), {tensor->number, state->number});
        }

        const auto number = translateNumbers(node.children[1], scope);
        /// Positions are from 1 in the query, and from 0 in the graph.
        if (!number || number->grown_state || number->offset != 1)
            return {};
        return addExpression(fmt::format("(reshape (gather $0 (reshape $1 1) 0) {})", shape), {tensor->number, number->number});
    }

    std::optional<Value> translate(const Node * node, Scope & scope)
    {
        checkStackSize();

        node = node->getWithoutAlias();
        if (const auto it = scope.values.find(node); it != scope.values.end())
            return it->second;
        const auto value = translateImpl(*node, scope);
        if (value)
            scope.values.emplace(node, *value);
        return value;
    }

    std::optional<Value> translateImpl(const Node & node, Scope & scope)
    {
        if (node.column)
            return addConstant(node.column, node.result_type);

        if (node.type == ActionsDAG::ActionType::INPUT)
        {
            const auto it = scope.inputs.find(node.result_name);
            if (it == scope.inputs.end())
                return {};
            return it->second;
        }
        if (node.type != ActionsDAG::ActionType::FUNCTION)
            return {};

        const String & name = node.function_base->getName();
        if (name == "arrayMap")
            return translateNestedArrayMap(node, scope);
        if (name == "arrayFold")
            return translateNestedArrayFold(node, scope);
        if (name == "einsum" || name == "matmul")
            return translateProduct(node, scope);
        if (loop)
        {
            if (name == "tupleElement" || name == "getSubcolumn")
                return isSupportedType(node.result_type) ? tryGetState(&node, scope) : std::nullopt;
            if (name == "arrayConcat" || name == "arrayPushBack")
                return isSupportedType(node.result_type) ? translateAppend(node, scope, /*has_numbers=*/ false) : std::nullopt;
            if (name == "arrayElement")
                return translateRow(node, scope);
        }

        /// All intermediate values have the type of the elements, so a cast to it does nothing.
        /// Arithmetic with integers is not translated, because it has a different overflow.
        const bool is_cast = name == "_CAST" || name == "CAST" || name == "toFloat32" || name == "toFloat64";
        const TypeIndex result_element_type = getElementType(node.result_type);
        if (result_element_type != element_type && (is_cast || result_element_type != TypeIndex::Float64))
            return {};

        const bool is_softmax = name == "softmax";
        const std::string_view operation_name = is_softmax ? name : tryGetElementwiseTensorOperation(name);
        if (operation_name.empty() && !is_cast)
            return {};

        TensorOperation operation;
        /// The names in the operations must outlive the nodes.
        operation.name = is_softmax ? std::string_view("softmax") : operation_name;
        bool is_mapped = false;
        bool has_unknown_sizes = false;
        bool has_tensor = false;
        const size_t num_operands = is_cast ? 1 : node.children.size();
        for (size_t i = 0; i < num_operands; ++i)
        {
            const auto & type = node.children[i]->result_type;
            if (!isSupportedType(type))
                return {};
            const auto operand = translate(node.children[i], scope);
            if (!operand || (operand->is_mapped && getRank(type) != getRank(node.result_type)))
                return {};
            if (is_cast)
            {
                /// It would check the sizes of the arrays.
                if (hasUnknownSizes(type) && !isSameShape(type, node.result_type))
                    return {};
                return operand;
            }
            /// Tensor Engine would repeat a dimension of the size 1, while different sizes are an error in the query.
            if (hasUnknownSizes(type))
            {
                if (has_unknown_sizes)
                    return {};
                has_unknown_sizes = true;
            }
            else if (getRank(type) != 0)
                has_tensor = true;
            operation.operands.push_back(operand->number);
            is_mapped |= operand->is_mapped;
        }
        if (has_unknown_sizes && has_tensor)
            return {};
        return addOperation(std::move(operation), is_mapped);
    }

    /// For example, `arrayMap(row -> arrayMap(x -> exp(x), row), matrix)`.
    /// Either every array has the additional dimensions of the outer function, or none of them.
    std::optional<Value> translateNestedArrayMap(const Node & node, Scope & scope)
    {
        const auto lambda = getRank(node.result_type) != 0 && isSupportedType(node.result_type) ? tryGetLambda(node.children.at(0), &scope) : std::nullopt;
        if (!lambda)
            return {};

        Values arrays;
        for (size_t i = 1; i < node.children.size(); ++i)
        {
            const auto value = isSupportedType(node.children[i]->result_type) ? translate(node.children[i], scope) : std::nullopt;
            if (!value || (!arrays.empty() && arrays.front().is_mapped != value->is_mapped))
                return {};
            if (hasUnknownSizes(node.children[i]->result_type) && node.children.size() > 2)
                return {};
            arrays.push_back(*value);
        }
        const bool is_mapped = arrays.at(0).is_mapped;
        for (auto & array : arrays)
            array.is_mapped = true;
        auto result = translateLambda(*lambda, arrays, /*is_map=*/ true);
        if (result)
            result->is_mapped = is_mapped;
        return result;
    }

    std::optional<Value> translateNestedArrayFold(const Node & node, Scope & scope)
    {
        const auto lambda = tryGetLambda(node.children.at(0), &scope);
        if (!lambda || !isSupportedType(node.result_type))
            return {};
        const auto accumulator = translate(node.children.back(), scope);
        if (!accumulator || accumulator->is_mapped)
            return {};
        return translateFold(node, *lambda, *accumulator, &scope);
    }

    /// `einsum` or `matmul` of tensors without additional dimensions.
    std::optional<Value> translateProduct(const Node & node, Scope & scope)
    {
        ColumnsWithTypeAndName arguments;
        for (const auto * child : node.children)
        {
            auto constant = tryGetConstant(child, &scope);
            ColumnPtr column = constant ? constant->column : nullptr;
            if (column && !isColumnConst(*column))
                column = ColumnConst::create(column->cut(0, 1), 1);
            arguments.emplace_back(std::move(column), child->result_type, child->result_name);
        }
        auto operation = getElementType(node.result_type) == element_type
            ? tryGetTensorOperation(node.function_base->getName(), arguments, node.result_type, loop != nullptr) : std::nullopt;
        if (!operation)
            return {};
        for (size_t i = operation->einsum ? 1 : 0; i < node.children.size(); ++i)
        {
            const auto operand = translate(node.children[i], scope);
            if (!operand || operand->is_mapped)
                return {};
            operation->operands.push_back(operand->number);
        }
        return addOperation(std::move(*operation), /*is_mapped=*/ false);
    }

    static constexpr Int64 max_integer = std::numeric_limits<UInt32>::max();

    const TypeIndex element_type;
    TensorFunction function;
    /// Not null in `tryTranslateLoop`.
    TensorLoop * loop = nullptr;
    UnorderedMapWithMemoryTracking<const Node *, Value> captured_operands;
    MapWithMemoryTracking<std::pair<const IColumn *, size_t>, Value> constant_values;
};

std::optional<TensorFunction> tryGetFunction(const Node & node)
{
    /// A node with a column is a constant that has already been computed.
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column)
        return {};
    const String name = node.function_base->getName();
    if (name == "arrayMap")
        return LambdaTranslator::tryTranslateMap(node);
    if (name == "arrayFold")
        return LambdaTranslator::tryTranslateFold(node);

    ColumnsWithTypeAndName arguments;
    for (const auto * child : node.children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);
    auto operation = tryGetTensorOperation(name, arguments, node.result_type);
    if (!operation)
        return {};

    /// The subscripts of `einsum` are a part of the operation.
    TensorFunction function;
    function.operands.assign(node.children.begin() + (operation->einsum ? 1 : 0), node.children.end());
    for (size_t i = 0; i < function.operands.size(); ++i)
        operation->operands.push_back(i);
    function.operations.push_back(std::move(*operation));
    return function;
}

/// Children go before their parents. `is_leaf` nodes are included, but their children are not visited.
template <typename IsLeaf, typename GetChildren>
void appendInPostOrder(
    const Node * root,
    UnorderedSetWithMemoryTracking<const Node *> & visited,
    NodeRawConstPtrs & result,
    IsLeaf && is_leaf,
    GetChildren && get_children)
{
    if (!visited.insert(root).second)
        return;
    std::stack<std::pair<const Node *, size_t>> stack;
    stack.emplace(root, 0);
    while (!stack.empty())
    {
        auto & [node, next_child] = stack.top();
        const NodeRawConstPtrs & children = get_children(node);
        if (!is_leaf(node) && next_child < children.size())
        {
            const auto * child = children[next_child++]->getWithoutAlias();
            if (visited.insert(child).second)
                stack.emplace(child, 0);
            continue;
        }
        result.push_back(node);
        stack.pop();
    }
}

/// `root` and the functions whose results it uses as one function. `get_function` returns nullptr for the nodes that stay operands.
template <typename GetFunction>
TensorFunction combineFunctions(const Node * root, GetFunction && get_function)
{
    UnorderedSetWithMemoryTracking<const Node *> visited;
    NodeRawConstPtrs combined_nodes;
    appendInPostOrder(
        root, visited, combined_nodes,
        [&](const Node * node) { return !get_function(node); },
        [&](const Node * node) -> const NodeRawConstPtrs &
        {
            const TensorFunction * function = get_function(node);
            return function ? function->operands : node->children;
        });

    /// The arguments have the first numbers.
    std::ranges::stable_partition(combined_nodes, [&](const Node * node) { return !get_function(node); });
    UnorderedMapWithMemoryTracking<const Node *, size_t> numbers;
    TensorFunction result;
    for (const auto * node : combined_nodes)
    {
        const TensorFunction * function = get_function(node);
        if (!function)
        {
            numbers.emplace(node, result.operands.size());
            result.operands.push_back(node);
            continue;
        }
        const auto & operands = function->operands;
        const size_t first_result = result.operands.size() + result.operations.size();
        for (auto operation : function->operations)
        {
            for (auto & operand : operation.operands)
                operand = operand < operands.size() ? numbers.at(operands[operand]->getWithoutAlias())
                                                    : first_result + operand - operands.size();
            result.operations.push_back(std::move(operation));
        }
        /// The last operation gives the result.
        numbers.emplace(node, result.operands.size() + result.operations.size() - 1);
    }
    return result;
}

}

std::optional<TensorFunction> tryGetTensorFunction(const ActionsDAG::Node & node)
{
    UnorderedMapWithMemoryTracking<const Node *, std::optional<TensorFunction>> functions;
    const auto get_function = [&](const Node * other) -> const TensorFunction *
    {
        auto it = functions.find(other);
        if (it == functions.end())
            it = functions.emplace(other, tryGetFunction(*other)).first;
        return it->second ? &*it->second : nullptr;
    };
    if (!get_function(&node))
        return {};
    return combineFunctions(&node, get_function);
}

/// `arrayFold` with a tuple as the accumulator. If only one element of the result is used, the others are not copied from the device.
void ActionsDAG::fuseTensorLoops(std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
    UnorderedMapWithMemoryTracking<const Node *, size_t> num_uses;
    for (const auto * output : outputs)
        ++num_uses[output->getWithoutAlias()];
    for (const auto & node : nodes)
        if (node.type != ActionType::ALIAS)
            for (const auto * child : node.children)
                ++num_uses[child->getWithoutAlias()];

    const auto is_fold = [](const Node & node)
    { return node.type == ActionType::FUNCTION && !node.column && node.function_base->getName() == "arrayFold"; };

    UnorderedSetWithMemoryTracking<const Node *> replaced_folds;
    bool is_fused = false;
    const auto replace = [&](Node & node, const Node & fold, std::optional<size_t> result_state)
    {
        auto function = LambdaTranslator::tryTranslateLoop(fold, result_state);
        if (!function)
            return;
        ColumnsWithTypeAndName arguments;
        for (const auto * operand : function->operands)
            arguments.emplace_back(operand->column, operand->result_type, operand->result_name);
        auto loop = createTensorLoopFunction(
            std::move(function->operations), std::move(function->loop), function->num_arrays, arguments, node.result_type);

        /// Taken before the first replacement. If it is already set, some functions have been compiled.
        if (unfused_actions_dag && !*unfused_actions_dag)
            *unfused_actions_dag = std::make_shared<ActionsDAG>(clone());

        node.function = loop->prepare(arguments);
        node.function_base = std::move(loop);
        node.children = std::move(function->operands);
        replaced_folds.insert(&fold);
        is_fused = true;
    };

    for (auto & node : nodes)
    {
        const auto element = tryGetTupleElement(node);
        if (!element)
            continue;
        const auto * fold = node.children[0]->getWithoutAlias();
        if (is_fold(*fold) && num_uses[fold] == 1)
            replace(node, *fold, element);
    }
    for (auto & node : nodes)
        if (is_fold(node) && !replaced_folds.contains(&node))
            replace(node, node, {});

    if (is_fused)
        removeUnusedActions(/*allow_remove_inputs = */ false);
}

/** The functions are divided into groups, each of which becomes one function. A function belongs to the group of the functions that use
  * its result if they all are in one group. Otherwise, its result is needed on its own, so it is the last function of its own group.
  * So nothing is computed twice.
  */
void ActionsDAG::fuseTensorFunctions(
    const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes, std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
    fuseTensorLoops(unfused_actions_dag);

    UnorderedMapWithMemoryTracking<const Node *, TensorFunction> functions;
    for (const auto & node : nodes)
        if (auto function = tryGetFunction(node))
            functions.emplace(&node, std::move(*function));
    if (functions.size() < 2 && !std::ranges::any_of(functions, [](const auto & function) { return function.second.is_loop; }))
        return;

    NodeRawConstPtrs ordered_nodes;
    {
        UnorderedSetWithMemoryTracking<const Node *> visited;
        for (const auto & node : nodes)
            if (node.type != ActionType::ALIAS)
                appendInPostOrder(
                    &node, visited, ordered_nodes,
                    [](const Node *) { return false; },
                    [](const Node * parent) -> const NodeRawConstPtrs & { return parent->children; });
    }

    /// For each function, the last function of its group. Null if there is no group that could include the function.
    UnorderedMapWithMemoryTracking<const Node *, const Node *> groups;
    for (const auto * output : outputs)
        groups[output->getWithoutAlias()] = nullptr;

    UnorderedMapWithMemoryTracking<const Node *, size_t> group_sizes;
    for (const auto * node : std::views::reverse(ordered_nodes))
    {
        /// All functions that use the result have been visited.
        const Node * group = nullptr;
        if (functions.contains(node))
        {
            auto & node_group = groups[node];
            if (!node_group)
                node_group = node;
            group = node_group;
            /// A loop is worth a graph also on its own.
            group_sizes[group] += functions.at(node).is_loop ? 2 : 1;
        }

        /// The values captured by the lambda function of `arrayMap` are used by its node, which is not in the group.
        for (const auto * child_or_alias : node->children)
        {
            const auto * child = child_or_alias->getWithoutAlias();
            /// A function that is skipped for some rows must not be computed for all of them.
            const bool can_be_in_group = group && (!lazy_executed_nodes.contains(child) || lazy_executed_nodes.contains(group));
            const auto [it, inserted] = groups.emplace(child, can_be_in_group ? group : nullptr);
            if (!inserted && (!can_be_in_group || it->second != group))
                it->second = nullptr;
        }
    }

    bool is_fused = false;
    for (auto & node : nodes)
    {
        const auto size = group_sizes.find(&node);
        if (size == group_sizes.end() || size->second < 2)
            continue;

        auto combined = combineFunctions(&node, [&](const Node * other) -> const TensorFunction *
        {
            const auto it = functions.find(other);
            return it != functions.end() && groups.at(other) == &node ? &it->second : nullptr;
        });
        ColumnsWithTypeAndName arguments;
        for (const auto * operand : combined.operands)
            arguments.emplace_back(operand->column, operand->result_type, operand->result_name);

        auto function = createTensorGraphFunction(std::move(combined.operations), arguments);
        if (!function->getResultType()->equals(*node.result_type))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected type of the graph of tensors for {}: {}, expected {}",
                node.result_name, function->getResultType()->getName(), node.result_type->getName());

        /// Taken before the first replacement. If it is already set, some functions have been compiled.
        if (unfused_actions_dag && !*unfused_actions_dag)
            *unfused_actions_dag = std::make_shared<ActionsDAG>(clone());

        node.function = function->prepare(arguments);
        node.function_base = std::move(function);
        node.children = std::move(combined.operands);
        is_fused = true;
    }

    if (is_fused)
        removeUnusedActions(/*allow_remove_inputs = */ false);
}

}

#endif
