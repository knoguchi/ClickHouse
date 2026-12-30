#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Functions/TensorGraph.h>
#include <Functions/TensorLoop.h>
#include <Common/VectorWithMemoryTracking.h>

#include <optional>
#include <span>


namespace DB
{

/** The same loop, but one iteration computes several steps at once, for example, all tokens of a prompt.
  *
  * This is possible for the steps that use nothing of the previous ones but the rows that they appended to arrays. These rows are
  * computed for all steps before they are used, so a step has to ignore those of the later steps: `softmax` gives them the weight 0.
  *
  * Values of a step get one more dimension at the front, for the steps. The states and the results that only the last step determines
  * are computed only for it.
  *
  * The graph has these values besides those of the original loop, where the size of an array means the number of steps in an iteration:
  * - `batch0`: the state whose size is the number of steps in the current iteration;
  * - `x0`, `x1`, ...: the elements of the folded arrays for all of them;
  * - `position`: the state whose size is the number of steps before;
  * - `choice0`, `choice1`, ...: see `Choice`, of all steps;
  * - `causal`: the mask for the rows of the later steps, see `getCausalMask`.
  */
struct TensorLoopBatches
{
    TensorOperations operations;
    TensorLoop loop;

    /// Whether the element of the array is one of the numbers.
    struct Condition
    {
        size_t array;
        VectorWithMemoryTracking<UInt32> numbers;
    };

    /// `if(condition, first, second)`. Each of both is either one value for all steps or a value for each of them. In the graph, they
    /// follow each other, and the choice is a position among them.
    struct Choice
    {
        Condition condition;
        struct Source
        {
            bool has_steps;
            /// It is known only for the first step of an iteration.
            bool is_state;
        };
        Source first;
        Source second;
    };
    VectorWithMemoryTracking<Choice> choices;

    /// The loop goes on after a step only if the number that this step gives to a state is not in `numbers`. The number is known before
    /// if it is a constant. If it is not, the step is the last one of an iteration.
    struct End
    {
        VectorWithMemoryTracking<UInt32> numbers;
        std::optional<Condition> condition;
        std::optional<UInt32> first;
        std::optional<UInt32> second;
    };
    std::optional<End> end;

    bool uses_causal_mask = false;

    /// `elements[i]` are those of the folded array `i`. The sum of the result is `num_steps`. Only the first `max_batches` iterations can
    /// have more than one step, and at most `max_batch_steps`.
    VectorWithMemoryTracking<size_t> divideSteps(
        const VectorWithMemoryTracking<std::span<const UInt32>> & elements, size_t num_steps, size_t max_batches, size_t max_batch_steps) const;

    /// The positions for the choice, for all steps.
    static VectorWithMemoryTracking<UInt32>
    getPositions(const Choice & choice, const VectorWithMemoryTracking<std::span<const UInt32>> & elements, const VectorWithMemoryTracking<size_t> & iterations);
};

/// The arguments of the function have the types `argument_types`. Null if the steps depend on each other in another way.
std::optional<TensorLoopBatches> tryBatchTensorLoop(const TensorOperations & operations, const TensorLoop & loop, const DataTypes & argument_types);

}

#endif
