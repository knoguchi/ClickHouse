#include <Columns/TensorLayout.h>

#include <Common/Exception.h>
#include <base/arithmeticOverflow.h>

#include <fmt/ranges.h>
#include <base/EnumReflection.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

TensorLayout::TensorLayout(TypeIndex element_type_, VectorWithMemoryTracking<UInt64> shape_)
    : element_type(element_type_)
    , shape(std::move(shape_))
{
    if (!isSupportedElementType(element_type))
        throw Exception(
            ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
            "Tensor data type only supports Float32 or Float64 as element type. Got: {}",
            magic_enum::enum_name(element_type));

    if (shape.empty() || shape.size() > MAX_RANK)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The shape of a Tensor must have from 1 to {} dimensions. Got: {}", MAX_RANK, shape.size());

    element_bytes = element_type == TypeIndex::Float32 ? sizeof(Float32) : sizeof(Float64);

    for (UInt64 dimension : shape)
    {
        if (dimension == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The dimensions of a Tensor must be positive. Got: {}", getShapeName());
        if (common::mulOverflow(num_elements, static_cast<size_t>(dimension), num_elements) || num_elements > MAX_VALUE_BYTES / element_bytes)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "A value of a Tensor of shape {} takes more than {} bytes",
                getShapeName(),
                MAX_VALUE_BYTES);
    }

    value_bytes = num_elements * element_bytes;
}

String TensorLayout::getShapeName() const
{
    return fmt::format("[{}]", fmt::join(shape, ", "));
}

String TensorLayout::getTypeName() const
{
    return fmt::format("Tensor({}, {})", magic_enum::enum_name(element_type), getShapeName());
}

}
