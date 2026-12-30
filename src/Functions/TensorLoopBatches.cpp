#include <Functions/TensorLoopBatches.h>

#if USE_TENSOR_ENGINE

#include <Functions/TensorLayout.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <fmt/format.h>

#include <algorithm>
#include <utility>


namespace DB
{

namespace
{

using Kind = TensorLoopExpression::Kind;
using State = TensorLoop::State;

bool isTrue(const TensorLoopBatches::Condition & condition, const VectorWithMemoryTracking<std::span<const UInt32>> & elements, size_t step)
{
    return std::ranges::contains(condition.numbers, elements[condition.array][step]);
}

class LoopBatcher
{
public:
    LoopBatcher(const TensorOperations & operations_, const TensorLoop & loop_, const DataTypes & argument_types_)
        : operations(operations_), loop(loop_), argument_types(argument_types_), num_arguments(argument_types_.size())
    {
    }

    std::optional<TensorLoopBatches> tryBatch()
    {
        result.loop = loop;
        if (loop.used_arrays.empty())
            return {};
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            TensorOperation operation;
            operation.state = i;
            result.loop.states[i].current = add(std::move(operation));
            result.loop.states[i].next = result.loop.states[i].current;
        }

        /// The other values are computed for all steps only if these need it.
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            const auto & state = loop.states[i];
            if (!state.isChanged() || state.kind != State::Kind::Array)
                continue;
            const auto rows = getAll(state.appended);
            const auto next = getAll(state.next);
            if (!rows || !next)
                return {};
            result.loop.states[i].appended = rows->number;
            result.loop.states[i].next = next->number;
        }
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            const auto & state = loop.states[i];
            if (!state.isChanged() || state.kind == State::Kind::Array)
                continue;
            const auto next = getLast(state.next);
            if (!next)
                return {};
            result.loop.states[i].next = *next;
        }
        if (loop.until)
        {
            const auto until = getBefore(*loop.until);
            if (!until || !addEnd())
                return {};
            result.loop.until = *until;
        }
        return std::move(result);
    }

private:
    /// A value for all steps of an iteration.
    struct Value
    {
        size_t number;
        /// The number of dimensions without the one for the steps. A number is a tensor of the shape `[1]` if it is the same for all steps.
        size_t rank;
        bool has_steps = false;

        /// The dimension that has the rows of an array, also those that the later steps append.
        struct Rows
        {
            size_t dimension;
            size_t state;
            /// The elements for the rows of the later steps are 0.
            bool are_later_zero = false;
        };
        std::optional<Rows> rows = std::nullopt;
        /// The sizes of the dimensions counted by `rank`, or `UNKNOWN_SIZE`. Empty if none is known.
        EinsumSpec::Indices sizes = {};
    };

    size_t add(TensorOperation operation)
    {
        const size_t number = num_arguments + result.operations.size();
        if (!operation.constant && !operation.state)
        {
            const auto [it, inserted] = numbers.emplace(getTensorOperationKey(operation), number);
            if (!inserted)
                return it->second;
        }
        result.operations.push_back(std::move(operation));
        return number;
    }

    size_t addExpression(String expression, VectorWithMemoryTracking<size_t> operands)
    {
        TensorOperation operation;
        operation.expression = std::move(expression);
        operation.operands = std::move(operands);
        return add(std::move(operation));
    }

    size_t copy(const TensorOperation & operation, VectorWithMemoryTracking<size_t> operands)
    {
        auto copied = operation;
        copied.operands = std::move(operands);
        return add(std::move(copied));
    }

    bool isArgument(size_t number) const { return number < num_arguments; }
    const TensorOperation & getOperation(size_t number) const { return operations[number - num_arguments]; }

    static bool isKind(const TensorOperation & operation, Kind kind)
    {
        return operation.loop_expression && operation.loop_expression->kind == kind;
    }

    bool isChangedState(size_t number) const
    {
        if (isArgument(number))
            return false;
        const auto & operation = getOperation(number);
        return operation.state && loop.states[*operation.state].isChanged();
    }

    static size_t getRank(const DataTypePtr & type)
    {
        const auto shape = tryGetTensorShape(type);
        return shape ? shape->sizes.size() : 0;
    }

    std::optional<Value> getAll(size_t number)
    {
        checkStackSize();
        if (const auto it = all.find(number); it != all.end())
            return it->second;
        const auto value = computeAll(number);
        all.emplace(number, value);
        return value;
    }

    std::optional<Value> computeAll(size_t number)
    {
        if (isArgument(number))
            return Value{.number = number, .rank = getRank(argument_types[number])};
        const auto & operation = getOperation(number);
        if (operation.constant)
            return Value{.number = copy(operation, {}), .rank = operation.constant->layout->getRank()};
        if (!operation.indices.empty())
            return Value{.number = copy(operation, {}), .rank = 0};
        if (operation.state)
        {
            const auto & state = loop.states[*operation.state];
            if (state.isChanged())
                return {};
            return Value{.number = result.loop.states[*operation.state].current, .rank = getRank(state.type)};
        }
        if (operation.einsum)
            return computeEinsum(operation);
        if (operation.loop_expression)
            return computeExpression(operation, *operation.loop_expression);
        if (!operation.expression.empty() || operation.name == "matmul")
            return {};
        return computeElementwise(operation);
    }

    std::optional<Value> computeEinsum(const TensorOperation & operation)
    {
        const auto & spec = getEinsumSpec(operation);
        VectorWithMemoryTracking<size_t> operands;
        VectorWithMemoryTracking<bool> has_steps;
        /// The index of the rows of an array.
        std::optional<size_t> rows_index;
        Value::Rows rows{};
        auto sizes = getEinsumSizes(operation);
        for (size_t i = 0; i < operation.operands.size(); ++i)
        {
            const auto operand = getAll(operation.operands[i]);
            if (!operand)
                return {};
            operands.push_back(operand->number);
            has_steps.push_back(operand->has_steps);
            for (size_t j = 0; j < operand->sizes.size(); ++j)
                if (size_t & size = sizes[spec.inputs[i][j]]; size == EinsumSpec::UNKNOWN_SIZE)
                    size = operand->sizes[j];
            if (!operand->rows)
                continue;
            const size_t index = spec.inputs[i][operand->rows->dimension];
            /// Different arrays can share the index: they have the same size, and each of them grows by one row in a step.
            if (rows_index && *rows_index != index)
                return {};
            rows_index = index;
            rows.state = operand->rows->state;
            rows.are_later_zero |= operand->rows->are_later_zero;
        }

        const bool any_has_steps = std::ranges::contains(has_steps, true);
        Value value{.number = 0, .rank = spec.output.size(), .has_steps = any_has_steps};
        for (size_t index : spec.output)
            value.sizes.push_back(sizes[index]);
        if (rows_index)
        {
            const auto it = std::ranges::find(spec.output, *rows_index);
            if (it != spec.output.end())
            {
                rows.dimension = it - spec.output.begin();
                value.rows = rows;
            }
            else if (!any_has_steps || !rows.are_later_zero)
                return {};
        }
        if (!any_has_steps)
        {
            value.number = copy(operation, std::move(operands));
            return value;
        }
        auto with_steps = addStepsToEinsum(operation, has_steps, std::move(sizes));
        if (!with_steps)
            return {};
        value.number = copy(*with_steps, std::move(operands));
        return value;
    }

    std::optional<Value> computeElementwise(const TensorOperation & operation)
    {
        VectorWithMemoryTracking<Value> values;
        Value value{.number = 0, .rank = 0};
        for (size_t number : operation.operands)
        {
            const auto operand = getAll(number);
            if (!operand)
                return {};
            values.push_back(*operand);
            value.rank = std::max(value.rank, operand->rank);
            value.has_steps |= operand->has_steps;
        }

        VectorWithMemoryTracking<size_t> operands;
        value.sizes.assign(value.rank, EinsumSpec::UNKNOWN_SIZE);
        for (const auto & operand : values)
        {
            /// A dimension of the size 1 is repeated.
            for (size_t i = 0; i < operand.sizes.size(); ++i)
                if (operand.sizes[i] != EinsumSpec::UNKNOWN_SIZE && operand.sizes[i] != 1)
                    value.sizes[value.rank - operand.rank + i] = operand.sizes[i];

            /// Broadcasting aligns the last dimensions.
            size_t number = operand.number;
            if (operand.has_steps && operand.rank < value.rank)
            {
                String dimensions = "(size 0)";
                for (size_t i = operand.rank; i < value.rank; ++i)
                    dimensions += " 1";
                for (size_t i = 0; i < operand.rank; ++i)
                    dimensions += fmt::format(" (size {})", i + 1);
                number = addExpression(fmt::format("(reshape $0 {})", dimensions), {number});
            }
            operands.push_back(number);

            if (!operand.rows)
                continue;
            auto rows = *operand.rows;
            rows.dimension += value.rank - operand.rank;
            rows.are_later_zero &= operation.name == "mul";
            if (value.rows)
            {
                if (value.rows->dimension != rows.dimension)
                    return {};
                rows.are_later_zero |= value.rows->are_later_zero;
            }
            value.rows = rows;
        }

        if (operation.name == "softmax" && value.rows && value.rows->dimension + 1 == value.rank)
        {
            if (!value.has_steps)
                return {};
            /// The columns of the mask before the last ones are 0, as many as the longest array needs.
            const auto mask = addExpression(
                "(slice (slice causal 1 (sub (sub (size causal 1) (size causal 0)) (size $0 0)) (add (size $0 0) (size batch0 0)))"
                " 0 0 (size batch0 0))", {result.loop.states[value.rows->state].current});
            String dimensions = "(size 0)";
            for (size_t i = 1; i < value.rank; ++i)
                dimensions += " 1";
            value.number = addExpression(fmt::format("(softmax (add $0 (reshape $1 {} (size 1))))", dimensions), {operands[0], mask});
            value.rows->are_later_zero = true;
            result.uses_causal_mask = true;
            return value;
        }

        value.number = copy(operation, std::move(operands));
        return value;
    }

    std::optional<Value> computeExpression(const TensorOperation & operation, const TensorLoopExpression & expression)
    {
        const auto & operands = operation.operands;
        switch (expression.kind)
        {
            case Kind::Element:
                return Value{.number = addExpression(fmt::format("(reshape x{} _)", expression.number), {}), .rank = 0, .has_steps = true};
            case Kind::Choice:
                return computeChoice(operation);
            case Kind::Contains:
                return {};
            case Kind::RowAtLength:
            {
                const auto tensor = getAll(operands[0]);
                if (!tensor || tensor->has_steps || tensor->rows)
                    return {};
                const auto state = getOperation(operands[1]).state;
                const size_t array = result.loop.states[*state].current;
                if (!loop.states[*state].isChanged())
                    return Value{.number = copy(operation, {tensor->number, array}), .rank = tensor->rank - 1};
                const size_t number = addExpression(
                    fmt::format("(slice $0 0 (add (size $1 0) {}) (size batch0 0))", expression.number), {tensor->number, array});
                return Value{.number = number, .rank = tensor->rank - 1, .has_steps = true};
            }
            case Kind::Append:
            {
                const auto rows = getAll(operands[1]);
                const size_t state = *getOperation(operands[0]).state;
                /// The arrays grow by one row in a step.
                if (!rows || !rows->has_steps)
                    return {};
                return Value{
                    .number = addExpression("(concat $0 $1 0)", {result.loop.states[state].current, rows->number}),
                    .rank = rows->rank + 1,
                    .rows = Value::Rows{.dimension = 0, .state = state}};
            }
            default:
                break;
        }

        VectorWithMemoryTracking<Value> values;
        bool has_steps = false;
        for (size_t number : operands)
        {
            const auto operand = getAll(number);
            if (!operand || operand->rows)
                return {};
            values.push_back(*operand);
            has_steps |= operand->has_steps;
        }
        const auto with_steps = [&](String text, size_t rank)
        {
            VectorWithMemoryTracking<size_t> numbers_of_operands;
            for (const auto & operand : values)
                numbers_of_operands.push_back(operand.number);
            return Value{
                .number = has_steps ? addExpression(std::move(text), std::move(numbers_of_operands)) : copy(operation, std::move(numbers_of_operands)),
                .rank = rank,
                .has_steps = has_steps};
        };

        switch (expression.kind)
        {
            case Kind::Row:
                if (values[0].has_steps)
                    return {};
                return with_steps("(gather $0 $1 0)", values[0].rank - 1);
            case Kind::LargestPosition:
                return with_steps("(reshape (top_k_indices $0 1) _)", 0);
            case Kind::LargestPositions:
                return with_steps(operation.expression, 1);
            case Kind::Selection:
            {
                if (!values[0].has_steps)
                    return with_steps("(gather $0 $1 0)", values[0].rank);
                /// The elements at the positions of the largest elements of the same tensor.
                const auto * positions = isArgument(operands[1]) ? nullptr : &getOperation(operands[1]);
                if (!positions || !isKind(*positions, Kind::LargestPositions) || positions->operands[0] != operands[0])
                    return {};
                return with_steps(fmt::format("(top_k_values $0 {})", positions->loop_expression->number), 1);
            }
            case Kind::Rows:
            {
                if (!has_steps || expression.number != 1)
                    return {};
                String dimensions = " _";
                for (UInt64 size : expression.shape)
                    dimensions += fmt::format(" {}", size);
                return with_steps(fmt::format("(reshape $0{})", dimensions), expression.shape.size());
            }
            case Kind::Dequantize:
                return with_steps(operation.expression, values[0].rank);
            case Kind::Slice:
                return with_steps(
                    fmt::format("(slice $0 {} {} {})", expression.number + 1, expression.shape[0], expression.shape[1]), values[0].rank);
            case Kind::AddDimension:
            {
                String dimensions;
                for (size_t i = 0; i <= values[0].rank; ++i)
                    dimensions += fmt::format(" (size {})", i);
                return with_steps(fmt::format("(reshape $0{} 1)", dimensions), values[0].rank + 1);
            }
            default:
                return {};
        }
    }

    /// The condition is known before the loop.
    std::optional<TensorLoopBatches::Condition> tryGetCondition(size_t number) const
    {
        if (isArgument(number) || !isKind(getOperation(number), Kind::Contains))
            return {};
        const auto & operands = getOperation(number).operands;
        if (isArgument(operands[1]) || !isKind(getOperation(operands[1]), Kind::Element))
            return {};
        return TensorLoopBatches::Condition{
            .array = static_cast<size_t>(getOperation(operands[1]).loop_expression->number), .numbers = getOperation(operands[0]).indices};
    }

    std::optional<Value> computeChoice(const TensorOperation & operation)
    {
        auto condition = tryGetCondition(operation.operands[2]);
        if (!condition)
            return {};
        VectorWithMemoryTracking<size_t> operands;
        VectorWithMemoryTracking<TensorLoopBatches::Choice::Source> sources;
        for (size_t i = 0; i < 2; ++i)
        {
            const size_t number = operation.operands[i];
            if (isChangedState(number))
            {
                operands.push_back(result.loop.states[*getOperation(number).state].current);
                sources.push_back({.has_steps = false, .is_state = true});
                continue;
            }
            const auto operand = getAll(number);
            if (!operand)
                return {};
            operands.push_back(operand->number);
            sources.push_back({.has_steps = operand->has_steps, .is_state = false});
        }
        const size_t number = addExpression(
            fmt::format(
                "(gather (concat (reshape $0 _) (reshape $1 _) 0) (slice choice{} 0 (size position 0) (size batch0 0)) 0)", result.choices.size()),
            std::move(operands));
        result.choices.push_back({.condition = std::move(*condition), .first = sources[0], .second = sources[1]});
        return Value{.number = number, .rank = 0, .has_steps = true};
    }

    /// The value in the last step of an iteration, as in the loop with single steps.
    std::optional<size_t> getLast(size_t number)
    {
        checkStackSize();
        if (const auto it = last.find(number); it != last.end())
            return it->second;
        const auto value = computeLast(number);
        last.emplace(number, value);
        return value;
    }

    std::optional<size_t> computeLast(size_t number)
    {
        if (isArgument(number))
            return number;
        const auto & operation = getOperation(number);
        /// `getAll` can use what a state has before an iteration, but here it would not be the value before the last step.
        const bool needs_all = isKind(operation, Kind::Element) || isKind(operation, Kind::Append)
            || (isKind(operation, Kind::Choice) && (isChangedState(operation.operands[0]) || isChangedState(operation.operands[1])));
        const auto it = all.find(number);
        if (needs_all || (it != all.end() && it->second))
        {
            const auto value = getAll(number);
            if (!value)
                return {};
            if (!value->has_steps)
                return value->number;
            const size_t row = addExpression("(slice $0 0 (sub (size batch0 0) 1) 1)", {value->number});
            if (value->rank == 0)
                return row;
            String dimensions;
            for (size_t i = 0; i < value->rank; ++i)
                dimensions += fmt::format(" (size {})", i + 1);
            return addExpression(fmt::format("(reshape $0{})", dimensions), {row});
        }
        if (operation.state)
            return isChangedState(number) ? std::nullopt : std::optional(result.loop.states[*operation.state].current);

        if (isKind(operation, Kind::RowAtLength))
        {
            const auto tensor = getLast(operation.operands[0]);
            const size_t state = *getOperation(operation.operands[1]).state;
            if (!tensor || loop.states[state].isChanged())
                return {};
            return copy(operation, {*tensor, result.loop.states[state].current});
        }
        return copyWith(operation, [&](size_t operand) { return getLast(operand); });
    }

    /// The value before an iteration.
    std::optional<size_t> getBefore(size_t number)
    {
        checkStackSize();
        if (isArgument(number))
            return number;
        const auto & operation = getOperation(number);
        if (operation.state)
            return result.loop.states[*operation.state].current;
        if (isKind(operation, Kind::Element))
            return {};
        return copyWith(operation, [&](size_t operand) { return getBefore(operand); });
    }

    template <typename GetOperand>
    std::optional<size_t> copyWith(const TensorOperation & operation, GetOperand && get_operand)
    {
        VectorWithMemoryTracking<size_t> operands;
        for (size_t number : operation.operands)
        {
            const auto operand = get_operand(number);
            if (!operand)
                return {};
            operands.push_back(*operand);
        }
        return copy(operation, std::move(operands));
    }

    bool addEnd()
    {
        const auto & until = getOperation(*loop.until);
        if (!isKind(until, Kind::Contains) || isArgument(until.operands[1]))
            return false;
        const auto state = getOperation(until.operands[1]).state;
        if (!state)
            return false;
        if (!loop.states[*state].isChanged())
            return true;

        const auto try_get_constant = [&](size_t number) -> std::optional<UInt32>
        {
            if (isArgument(number) || getOperation(number).indices.size() != 1)
                return {};
            return getOperation(number).indices[0];
        };
        TensorLoopBatches::End end;
        end.numbers = getOperation(until.operands[0]).indices;
        const size_t next = loop.states[*state].next;
        end.first = try_get_constant(next);
        if (!end.first && !isArgument(next) && isKind(getOperation(next), Kind::Choice))
        {
            const auto & choice = getOperation(next);
            end.condition = tryGetCondition(choice.operands[2]);
            if (end.condition)
            {
                end.first = try_get_constant(choice.operands[0]);
                end.second = try_get_constant(choice.operands[1]);
            }
        }
        if (!end.first && !end.second)
            return false;
        result.end = std::move(end);
        return true;
    }

    const TensorOperations & operations;
    const TensorLoop & loop;
    const DataTypes & argument_types;
    const size_t num_arguments;

    TensorLoopBatches result;
    UnorderedMapWithMemoryTracking<String, size_t> numbers;
    UnorderedMapWithMemoryTracking<size_t, std::optional<Value>> all;
    UnorderedMapWithMemoryTracking<size_t, std::optional<size_t>> last;
};

}

VectorWithMemoryTracking<size_t> TensorLoopBatches::divideSteps(
    const VectorWithMemoryTracking<std::span<const UInt32>> & elements, size_t num_steps, size_t max_batches, size_t max_batch_steps) const
{
    const auto uses_state = [&](size_t step)
    {
        return std::ranges::any_of(choices, [&](const Choice & choice)
            { return (isTrue(choice.condition, elements, step) ? choice.first : choice.second).is_state; });
    };
    const auto can_end_after = [&](size_t step)
    {
        if (!end)
            return false;
        const auto & number = !end->condition || isTrue(*end->condition, elements, step) ? end->first : end->second;
        return !number || std::ranges::contains(end->numbers, *number);
    };

    VectorWithMemoryTracking<size_t> result;
    for (size_t step = 0; step < num_steps;)
    {
        size_t size = 1;
        if (result.size() < max_batches)
            while (size < max_batch_steps && step + size < num_steps && !uses_state(step + size) && !can_end_after(step + size - 1))
                ++size;
        result.push_back(size);
        step += size;
    }
    return result;
}

VectorWithMemoryTracking<UInt32> TensorLoopBatches::getPositions(
    const Choice & choice, const VectorWithMemoryTracking<std::span<const UInt32>> & elements, const VectorWithMemoryTracking<size_t> & iterations)
{
    VectorWithMemoryTracking<UInt32> result;
    size_t first_step = 0;
    for (size_t size : iterations)
    {
        for (size_t i = 0; i < size; ++i)
        {
            const bool is_first = isTrue(choice.condition, elements, first_step + i);
            const size_t offset = is_first ? 0 : (choice.first.has_steps ? size : 1);
            result.push_back(static_cast<UInt32>(offset + ((is_first ? choice.first : choice.second).has_steps ? i : 0)));
        }
        first_step += size;
    }
    return result;
}

std::optional<TensorLoopBatches> tryBatchTensorLoop(const TensorOperations & operations, const TensorLoop & loop, const DataTypes & argument_types)
{
    return LoopBatcher(operations, loop, argument_types).tryBatch();
}

}

#endif
