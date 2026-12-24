#pragma once

#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/TensorLayout.h>
#include <DataTypes/DataTypeTensor.h>
#include <Common/Exception.h>

#include <tensor_engine.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

/// Conversions between ClickHouse and Tensor Engine (see `tensor_engine.h`).
namespace TensorEngine
{

inline void checkVersion()
{
    if (te_abi_version() != TE_ABI_VERSION)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Unexpected version of the ABI of Tensor Engine: {}, expected {}", te_abi_version(), TE_ABI_VERSION);
}

inline uint32_t getDType(TypeIndex element_type)
{
    switch (element_type)
    {
        case TypeIndex::Float32: return TE_FLOAT32;
        case TypeIndex::Float64: return TE_FLOAT64;
        case TypeIndex::UInt32: return TE_UINT32;
        case TypeIndex::Int8: return TE_INT8;
        case TENSOR_Q8_0: return TE_Q8_0;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the elements of a tensor: {}", element_type);
    }
}

inline TypeIndex getElementType(uint32_t dtype)
{
    switch (dtype)
    {
        case TE_FLOAT32: return TypeIndex::Float32;
        case TE_FLOAT64: return TypeIndex::Float64;
        case TE_UINT32: return TypeIndex::UInt32;
        case TE_INT8: return TypeIndex::Int8;
        case TE_Q8_0: return TENSOR_Q8_0;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of the elements from Tensor Engine: {}", dtype);
    }
}

inline te_descriptor makeDescriptor(const TensorLayout & layout)
{
    return {
        .dtype = getDType(layout.element_type),
        .rank = static_cast<uint32_t>(layout.getRank()),
        .shape = layout.shape.data()};
}

/// `mismatch_error_code` is for the arguments whose element types or shapes do not fit.
inline void checkError(int32_t code, const te_error & error, std::string_view function_name, int mismatch_error_code)
{
    if (code == TE_OK)
        return;

    int error_code = ErrorCodes::LOGICAL_ERROR;
    switch (code)
    {
        case TE_UNSUPPORTED_DTYPE:
        case TE_DTYPE_MISMATCH:
        case TE_UNSUPPORTED_RANK:
        case TE_SHAPE_MISMATCH:
            error_code = mismatch_error_code;
            break;
        case TE_SIZE_OVERFLOW:
            error_code = ErrorCodes::TOO_LARGE_ARRAY_SIZE;
            break;
        case TE_RESOURCE_EXHAUSTED:
            error_code = ErrorCodes::CANNOT_ALLOCATE_MEMORY;
            break;
        case TE_INVALID_GRAPH:
        case TE_INPUT_MISMATCH:
            error_code = ErrorCodes::BAD_ARGUMENTS;
            break;
        case TE_INDEX_OUT_OF_RANGE:
            error_code = ErrorCodes::ARGUMENT_OUT_OF_BOUND;
            break;
        default:
            break;
    }
    throw Exception(error_code, "Cannot execute function {}: {}", function_name, std::string_view(error.message));
}

}

}

#endif
