#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Functions/TensorGraph.h>
#include <Interpreters/ActionsDAG.h>

#include <optional>


namespace DB
{

/// Functions of tensors as operations of Tensor Engine.
struct TensorFunction
{
    /// The number `i` in an operation is the operand `i`, or the result of the operation `i - number of operands`.
    TensorOperations operations;
    ActionsDAG::NodeRawConstPtrs operands;
    /// `arrayFold`, whose operations are the ones of all steps.
    bool is_loop = false;
};

/// The function of `node` together with all functions of tensors whose results it uses. The operands are other nodes, without aliases.
/// Null if it is not a function of tensors.
std::optional<TensorFunction> tryGetTensorFunction(const ActionsDAG::Node & node);

}

#endif
