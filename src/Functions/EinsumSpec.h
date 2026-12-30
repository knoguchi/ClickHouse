#pragma once

#include <Common/VectorWithMemoryTracking.h>

#include <limits>
#include <string_view>

namespace DB
{

/// Parsed subscripts of the function `einsum`, like `ik,kj->ij`.
struct EinsumSpec
{
    using Indices = VectorWithMemoryTracking<size_t>;

    /// The size of an index of an `Array`, if only the data tells it.
    static constexpr size_t UNKNOWN_SIZE = std::numeric_limits<size_t>::max();

    /// Indices are numbered in the order of the first appearance.
    VectorWithMemoryTracking<Indices> inputs;
    Indices output;
    /// The indices that are not in the output: the result is the sum over them.
    Indices contracted;
    VectorWithMemoryTracking<char> letters;

    [[nodiscard]] size_t numIndices() const { return letters.size(); }
};

EinsumSpec parseEinsumSpec(std::string_view str);

}
