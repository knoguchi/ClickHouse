#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/TensorGraph.h>
#include <Functions/TensorLayout.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/fuseTensorFunctions.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <cmath>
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
    return isTensorType(type) ? tryGetTensorLayout(type)->element_type : type->getTypeId();
}

size_t getRank(const DataTypePtr & type)
{
    return isTensorType(type) ? tryGetTensorLayout(type)->getRank() : 0;
}

/// Longer loops are left to `arrayFold`.
constexpr size_t max_operations_of_fold = 1000;

/** Translates `arrayMap` and `arrayFold` of tensors.
  *
  * `arrayFold` of constant arrays is a loop with a known number of steps, so the expression of the lambda function is repeated for each of
  * them. The accumulator is a tensor, and the elements of the arrays are constant numbers or tensors, for example, the weights of a layer.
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

private:
    struct Value
    {
        size_t number;
        /// Whether it depends on the arguments of the lambda function, so it has the additional dimensions.
        bool is_mapped;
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
        return isTensorType(type) ? getElementType(type) == element_type : isNativeNumber(type);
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
        if (!isSupportedType(type))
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

    std::optional<Value> translateLambda(const Lambda & lambda, const Values & arguments, bool is_map)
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
        size_t number = 0;
        for (const auto & argument : lambda.capture.lambda_arguments)
            scope.inputs.insert_or_assign(argument.name, arguments.at(number++));

        for (const auto * output : lambda.body.getOutputs())
        {
            if (output->result_name != lambda.capture.return_name)
                continue;
            const auto result = translate(output, scope);
            /// If the result of `arrayMap` does not depend on the arguments, it has to be repeated, which is not supported.
            if (!result || result->is_mapped != is_map || getElementType(output->result_type) != element_type)
                return {};
            return result;
        }
        return {};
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
                return operand;
            operation.operands.push_back(operand->number);
            is_mapped |= operand->is_mapped;
        }
        return addOperation(std::move(operation), is_mapped);
    }

    /// For example, `arrayMap(row -> arrayMap(x -> exp(x), row), matrix)`.
    /// Either every array has the additional dimensions of the outer function, or none of them.
    std::optional<Value> translateNestedArrayMap(const Node & node, Scope & scope)
    {
        const auto lambda = isTensorType(node.result_type) ? tryGetLambda(node.children.at(0), &scope) : std::nullopt;
        if (!lambda)
            return {};

        Values arrays;
        for (size_t i = 1; i < node.children.size(); ++i)
        {
            const auto value = isSupportedType(node.children[i]->result_type) ? translate(node.children[i], scope) : std::nullopt;
            if (!value || (!arrays.empty() && arrays.front().is_mapped != value->is_mapped))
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
            ? tryGetTensorOperation(node.function_base->getName(), arguments, node.result_type) : std::nullopt;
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

    const TypeIndex element_type;
    TensorFunction function;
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

/** The functions are divided into groups, each of which becomes one function. A function belongs to the group of the functions that use
  * its result if they all are in one group. Otherwise, its result is needed on its own, so it is the last function of its own group.
  * So nothing is computed twice.
  */
void ActionsDAG::fuseTensorFunctions(
    const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes, std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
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
