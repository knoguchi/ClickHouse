#pragma once

/// Before CCCL, which forward-declares `std::get` for these without libc++'s `abi_tag` - see contrib/cccl-cmake.
#include <array>
#include <tuple>
#include <utility>

#include <cuda/stream_ref>

#include <cstddef>
#include <cstdint>

namespace DB::GPU
{

/// The values of a block of `ALP` that are encoded together, see `CompressionCodecALP`.
constexpr size_t alp_vector_values = 1024;

/// A compressed block of the codec `ALP` on the device, from its header on, and where it expands to.
struct AlpBlock
{
    const char * from;
    size_t bytes;
    char * to;
    size_t decompressed_bytes;
    /// Of the vectors of all blocks, where those of this one start, see `maxAlpVectors`.
    size_t first_vector;
};

/// The most vectors that a block of `decompressed_bytes` has: those of `Float32`.
constexpr size_t maxAlpVectors(size_t decompressed_bytes)
{
    return (decompressed_bytes + alp_vector_values * sizeof(float) - 1) / (alp_vector_values * sizeof(float));
}

/// The bytes of device memory `expandAlp` needs for `num_vectors` vectors.
__host__ size_t alpScratchBytes(size_t num_vectors);

/// Expands `count` blocks at `blocks`, in device memory, of `num_vectors` vectors together, with `scratch` of
/// `alpScratchBytes` bytes. `failures`, of a number for each block in device memory, tells which blocks are corrupted:
/// those of a number other than 0. Nothing is read or written past the block, whatever it holds. It does not wait for the
/// stream.
__host__ void expandAlp(
    const AlpBlock * blocks, size_t count, size_t num_vectors, char * scratch, uint32_t * failures, cuda::stream_ref stream);

}
