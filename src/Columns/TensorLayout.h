#pragma once

#include <Core/TypeId.h>
#include <Core/Types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>

namespace DB
{

/// Element type and shape shared by all values of a `Tensor` type. A value is dense and row-major.
struct TensorLayout
{
    /// Far above any real rank. Values are converted to nested arrays recursively, so this also bounds the recursion.
    static constexpr size_t MAX_RANK = 32;

    /// Upper bound on the size of one value, so that a type name or a crafted native stream cannot make the server
    /// allocate an arbitrary amount of memory for a single default value.
    static constexpr size_t MAX_VALUE_BYTES = 256ULL << 20;

    TypeIndex element_type;
    VectorWithMemoryTracking<UInt64> shape;

    /// Number of elements in one value.
    size_t num_elements = 1;
    size_t element_bytes = 0;
    /// Size of one value.
    size_t value_bytes = 0;

    /// Throws if the element type is not supported or the shape is not valid.
    TensorLayout(TypeIndex element_type_, VectorWithMemoryTracking<UInt64> shape_);

    static bool isSupportedElementType(TypeIndex type) { return type == TypeIndex::Float32 || type == TypeIndex::Float64; }

    size_t getRank() const { return shape.size(); }

    /// For example, `[2, 3]`.
    String getShapeName() const;
    /// For example, `Tensor(Float32, [2, 3])`.
    String getTypeName() const;

    bool operator==(const TensorLayout & rhs) const { return element_type == rhs.element_type && shape == rhs.shape; }

    /// Calls `f` with a value of the C++ type of the elements.
    template <typename F>
    decltype(auto) dispatchByElementType(F && f) const
    {
        if (element_type == TypeIndex::Float32)
            return f(Float32{});
        return f(Float64{});
    }
};

using TensorLayoutPtr = std::shared_ptr<const TensorLayout>;

}
