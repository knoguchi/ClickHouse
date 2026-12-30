#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/ColumnConst.h>
#include <Functions/IFunction.h>
#include <Functions/TensorGraph.h>
#include <Interpreters/ActionsDAG.h>
#include <Common/Exception.h>

#include <algorithm>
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

std::optional<TensorOperation> tryGetOperation(const Node & node)
{
    /// A node with a column is a constant that has already been computed.
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column)
        return {};
    ColumnsWithTypeAndName arguments;
    for (const auto * child : node.children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);
    return tryGetTensorOperation(node.function_base->getName(), arguments, node.result_type);
}

/// Children go before their parents. `is_leaf` nodes are included, but their children are not visited.
/// `get_first_child` returns the number of the first child to visit.
template <typename IsLeaf, typename GetFirstChild>
void appendInPostOrder(
    const Node * root,
    UnorderedSetWithMemoryTracking<const Node *> & visited,
    NodeRawConstPtrs & result,
    IsLeaf && is_leaf,
    GetFirstChild && get_first_child)
{
    if (!visited.insert(root).second)
        return;
    std::stack<std::pair<const Node *, size_t>> stack;
    stack.emplace(root, get_first_child(root));
    while (!stack.empty())
    {
        auto & [node, next_child] = stack.top();
        if (!is_leaf(node) && next_child < node->children.size())
        {
            const auto * child = node->children[next_child++]->getWithoutAlias();
            if (visited.insert(child).second)
                stack.emplace(child, get_first_child(child));
            continue;
        }
        result.push_back(node);
        stack.pop();
    }
}

}

/** The functions are divided into groups, each of which becomes one function. A function belongs to the group of the functions that use
  * its result if they all are in one group. Otherwise, its result is needed on its own, so it is the last function of its own group.
  * So nothing is computed twice.
  */
void ActionsDAG::fuseTensorFunctions(
    const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes, std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
    UnorderedMapWithMemoryTracking<const Node *, TensorOperation> operations;
    for (const auto & node : nodes)
        if (auto operation = tryGetOperation(node))
            operations.emplace(&node, std::move(*operation));
    if (operations.size() < 2)
        return;

    NodeRawConstPtrs ordered_nodes;
    {
        UnorderedSetWithMemoryTracking<const Node *> visited;
        for (const auto & node : nodes)
            if (node.type != ActionType::ALIAS)
                appendInPostOrder(&node, visited, ordered_nodes, [](const Node *) { return false; }, [](const Node *) { return 0; });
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
        if (operations.contains(node))
        {
            auto & node_group = groups[node];
            if (!node_group)
                node_group = node;
            group = node_group;
            ++group_sizes[group];
        }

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

    /// The subscripts of `einsum` are a part of the operation.
    const auto get_first_operand = [&](const Node * node) -> size_t
    {
        const auto it = operations.find(node);
        return it != operations.end() && it->second.einsum ? 1 : 0;
    };

    bool is_fused = false;
    for (auto & node : nodes)
    {
        const auto size = group_sizes.find(&node);
        if (size == group_sizes.end() || size->second < 2)
            continue;

        UnorderedSetWithMemoryTracking<const Node *> visited;
        NodeRawConstPtrs group_nodes;
        const auto is_in_group = [&](const Node * other) { return operations.contains(other) && groups.at(other) == &node; };
        appendInPostOrder(&node, visited, group_nodes, [&](const Node * other) { return !is_in_group(other); }, get_first_operand);

        /// The arguments have the first numbers.
        std::ranges::stable_partition(group_nodes, [&](const Node * other) { return !is_in_group(other); });
        UnorderedMapWithMemoryTracking<const Node *, size_t> numbers;
        NodeRawConstPtrs new_children;
        ColumnsWithTypeAndName arguments;
        TensorOperations group_operations;
        for (const auto * other : group_nodes)
        {
            numbers.emplace(other, numbers.size());
            if (!is_in_group(other))
            {
                new_children.push_back(other);
                arguments.emplace_back(other->column, other->result_type, other->result_name);
                continue;
            }
            auto & operation = group_operations.emplace_back(operations.at(other));
            for (size_t i = get_first_operand(other); i < other->children.size(); ++i)
                operation.operands.push_back(numbers.at(other->children[i]->getWithoutAlias()));
        }

        auto function = createTensorGraphFunction(std::move(group_operations), arguments);
        if (!function->getResultType()->equals(*node.result_type))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected type of the graph of tensors for {}: {}, expected {}",
                node.result_name, function->getResultType()->getName(), node.result_type->getName());

        /// Taken before the first replacement. If it is already set, some functions have been compiled.
        if (unfused_actions_dag && !*unfused_actions_dag)
            *unfused_actions_dag = std::make_shared<ActionsDAG>(clone());

        node.function = function->prepare(arguments);
        node.function_base = std::move(function);
        node.children = std::move(new_children);
        is_fused = true;
    }

    if (is_fused)
        removeUnusedActions(/*allow_remove_inputs = */ false);
}

}

#endif
