#pragma once

/// Before CCCL, which forward-declares `std::get` for these without libc++'s `abi_tag` - see contrib/cccl-cmake.
#include <array>
#include <tuple>
#include <utility>

#include <GPU/GPUTypes.cuh>

#include <cuda/stream_ref>

#include <cstddef>

namespace DB::GPU
{

/// Copies the element `index` of each of the `rows` rows at `from`, of `width` elements of `type`, `Float32` or `Float64`,
/// to `to`, one after another. It does not wait for the stream.
__host__ void copyElementOfRows(
    const char * from, GPUElementType type, size_t width, size_t index, size_t rows, char * to, cuda::stream_ref stream);

}
