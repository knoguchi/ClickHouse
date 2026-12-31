#include <GPU/AlpKernels.cuh>

#include <GPU/GPUTypes.cuh>

#include <algorithm>
#include <climits>
#include <type_traits>

namespace DB::GPU
{

namespace
{

/// The format is described in `CompressionCodecALP.cpp`.
constexpr uint8_t method_byte = 0x9c;
constexpr size_t block_header_bytes = 9;
constexpr size_t codec_header_bytes = 4;
constexpr uint8_t codec_version = 1;
constexpr uint8_t raw_vector_exponent = 255;
constexpr uint16_t raw_vector_exceptions = 0xFFFF;
constexpr size_t max_left_bits = 16;
constexpr size_t max_dictionary_size = 8;

constexpr unsigned threads_per_vector = 256;
constexpr unsigned threads_per_walk = 128;

__constant__ const double powers[19]
    = {1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18};
__constant__ const double inverse_powers[19]
    = {1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18};

enum class VectorKind : uint8_t
{
    /// There is no such vector: its block has fewer, or is corrupted.
    None = 0,
    Raw,
    Decimal,
    /// `RD`: a dictionary of the high bits, and the low bits as they are.
    Split,
};

/// What the walk over the headers of a block finds of a vector.
struct AlpVector
{
    /// The packed values, or the raw ones, and the exceptions after them.
    const char * packed;
    char * to;
    int64_t base;
    /// Of `Split`, the left parts in the header of the block.
    const char * dictionary;
    uint32_t block;
    uint16_t values;
    uint16_t exceptions;
    VectorKind kind;
    uint8_t width;
    uint8_t exponent;
    uint8_t fraction;
    /// Of `Split`, those of the low part.
    uint8_t bits;
    uint8_t dictionary_size;
};

/// Reads a little-endian value of any alignment, by the aligned words it is in.
template <typename T>
__device__ T load(const char * from)
{
    const auto address = reinterpret_cast<uintptr_t>(from);
    const auto * const words = reinterpret_cast<const uint64_t *>(address & ~uintptr_t{7});
    const unsigned skipped = address & 7;
    uint64_t value = words[0] >> (skipped * CHAR_BIT);
    if (skipped + sizeof(T) > sizeof(uint64_t))
        value |= words[1] << ((sizeof(uint64_t) - skipped) * CHAR_BIT);
    if constexpr (sizeof(T) == sizeof(uint64_t))
        return static_cast<T>(value);
    else
        return static_cast<T>(value & ((uint64_t{1} << (sizeof(T) * CHAR_BIT)) - 1));
}

/// Blocks before this one may be of any size, so that its values may be not aligned.
template <typename T>
__device__ void store(char * to, T value)
{
    if (reinterpret_cast<uintptr_t>(to) % sizeof(T) == 0)
        *reinterpret_cast<T *>(to) = value;
    else
        for (size_t i = 0; i < sizeof(T); ++i)
            to[i] = static_cast<char>(value >> (i * CHAR_BIT));
}

constexpr __device__ size_t packedBytes(size_t bits)
{
    return alp_vector_values / CHAR_BIT * bits;
}

/// The value `index` of a vector packed as `Compression::FFOR::bitPack` does: it packs lanes of as many values as `T` has
/// bits, whose words are interleaved.
template <typename T>
__device__ T unpack(const char * packed, unsigned bits, size_t index)
{
    constexpr unsigned word_bits = sizeof(T) * CHAR_BIT;
    constexpr size_t lanes = alp_vector_values / word_bits;
    if (bits == 0)
        return 0;

    const size_t lane = index % lanes;
    const size_t bit = index / lanes * bits;
    const size_t word = bit / word_bits;
    const unsigned shift = bit % word_bits;
    auto word_at = [&](size_t number) { return static_cast<uint64_t>(load<T>(packed + (number * lanes + lane) * sizeof(T))); };

    uint64_t value = word_at(word) >> shift;
    if (shift + bits > word_bits)
        value |= word_at(word + 1) << (word_bits - shift);
    if (bits < 64)
        value &= (uint64_t{1} << bits) - 1;
    return static_cast<T>(value);
}

/// Of a block, finds where each vector is, as only the header of a vector tells where the next one starts. False if the
/// block is corrupted.
__device__ bool walk(const AlpBlock & block, uint32_t block_index, AlpVector * vectors)
{
    const char * from = block.from;
    const char * const end = from + block.bytes;
    if (block.bytes < block_header_bytes + codec_header_bytes)
        return false;
    if (load<uint8_t>(from) != method_byte || load<uint32_t>(from + 1) != block.bytes || load<uint32_t>(from + 5) != block.decompressed_bytes)
        return false;
    from += block_header_bytes;

    const uint8_t meta = load<uint8_t>(from);
    const uint8_t width = load<uint8_t>(from + 1);
    const bool is_split = meta & 0x10;
    if ((meta & 0x0F) != codec_version || (meta & 0xE0) || (width != sizeof(float) && width != sizeof(double))
        || load<uint16_t>(from + 2) != alp_vector_values || block.decompressed_bytes % width != 0)
        return false;
    from += codec_header_bytes;

    AlpVector vector{};
    vector.block = block_index;
    vector.width = width;
    size_t left_bytes = 0;
    if (is_split)
    {
        if (end - from < 2)
            return false;
        const uint8_t left_bits = load<uint8_t>(from);
        vector.dictionary_size = load<uint8_t>(from + 1);
        from += 2;
        if (left_bits == 0 || left_bits > max_left_bits || vector.dictionary_size == 0 || vector.dictionary_size > max_dictionary_size
            || static_cast<size_t>(end - from) < vector.dictionary_size * sizeof(uint16_t))
            return false;
        for (size_t i = 0; i < vector.dictionary_size; ++i)
            if (load<uint16_t>(from + i * sizeof(uint16_t)) >> left_bits)
                return false;
        vector.dictionary = from;
        vector.bits = width * CHAR_BIT - left_bits;
        left_bytes = packedBytes(32 - __clz(vector.dictionary_size - 1));
        from += vector.dictionary_size * sizeof(uint16_t);
    }

    const size_t exponents = width == sizeof(float) ? 10 : 19;
    size_t remaining = block.decompressed_bytes / width;
    vector.to = block.to;
    for (; remaining != 0; ++vectors)
    {
        vector.values = static_cast<uint16_t>(remaining < alp_vector_values ? remaining : alp_vector_values);
        size_t packed_bytes = 0;
        if (is_split)
        {
            if (end - from < 2)
                return false;
            vector.exceptions = load<uint16_t>(from);
            from += 2;
            vector.kind = vector.exceptions == raw_vector_exceptions ? VectorKind::Raw : VectorKind::Split;
            packed_bytes = left_bytes + packedBytes(vector.bits);
        }
        else
        {
            if (end - from < 1)
                return false;
            vector.exponent = load<uint8_t>(from);
            ++from;
            vector.kind = vector.exponent == raw_vector_exponent ? VectorKind::Raw : VectorKind::Decimal;
            if (vector.kind == VectorKind::Decimal)
            {
                if (end - from < 12)
                    return false;
                vector.fraction = load<uint8_t>(from);
                vector.exceptions = load<uint16_t>(from + 1);
                vector.bits = load<uint8_t>(from + 3);
                vector.base = load<int64_t>(from + 4);
                from += 12;
                if (vector.exponent >= exponents || vector.fraction >= exponents || vector.bits > 64)
                    return false;
                packed_bytes = packedBytes(vector.bits);
            }
        }
        if (vector.kind == VectorKind::Raw)
        {
            vector.exceptions = 0;
            packed_bytes = size_t{vector.values} * width;
        }

        const size_t bytes = packed_bytes + vector.exceptions * (sizeof(uint16_t) + width);
        if (static_cast<size_t>(end - from) < bytes)
            return false;
        vector.packed = from;
        *vectors = vector;

        from += bytes;
        vector.to += size_t{vector.values} * width;
        remaining -= vector.values;
    }
    return from == end;
}

/// A thread a block.
__global__ void walkKernel(const AlpBlock * blocks, size_t count, AlpVector * vectors, uint32_t * failures)
{
    const size_t index = size_t{blockIdx.x} * blockDim.x + threadIdx.x;
    if (index < count)
        failures[index] = walk(blocks[index], static_cast<uint32_t>(index), vectors + blocks[index].first_vector) ? 0 : 1;
}

/// The bits of the value `index`. False if the vector is corrupted.
template <typename Float, typename Bits>
__device__ bool valueOf(const AlpVector & vector, size_t index, Bits & value)
{
    switch (vector.kind)
    {
        case VectorKind::Raw:
            value = load<Bits>(vector.packed + index * sizeof(Bits));
            return true;
        case VectorKind::Decimal:
        {
            const uint64_t encoded = unpack<uint64_t>(vector.packed, vector.bits, index) + static_cast<uint64_t>(vector.base);
            /// Two products, as the CPU computes them, for the same bits.
            const double scaled = static_cast<double>(static_cast<int64_t>(encoded)) * powers[vector.fraction];
            const Float decoded = static_cast<Float>(scaled * inverse_powers[vector.exponent]);
            memcpy(&value, &decoded, sizeof(value));
            return true;
        }
        case VectorKind::Split:
        {
            const unsigned dictionary_bits = 32 - __clz(vector.dictionary_size - 1);
            const uint16_t entry = unpack<uint16_t>(vector.packed, dictionary_bits, index);
            if (entry >= vector.dictionary_size)
                return false;
            const Bits left = load<uint16_t>(vector.dictionary + entry * sizeof(uint16_t));
            value = (left << vector.bits) | unpack<Bits>(vector.packed + packedBytes(dictionary_bits), vector.bits, index);
            return true;
        }
        case VectorKind::None:
            break;
    }
    return false;
}

template <typename Float, typename Bits>
__device__ bool decode(const AlpVector & vector)
{
    bool is_correct = true;
    for (size_t i = threadIdx.x; i < vector.values; i += blockDim.x)
    {
        Bits value = 0;
        if (valueOf<Float>(vector, i, value))
            store(vector.to + i * sizeof(Bits), value);
        else
            is_correct = false;
    }
    if (vector.exceptions == 0)
        return is_correct;

    /// The exceptions go over what was decoded in their place.
    __syncthreads();
    size_t packed_bytes = packedBytes(vector.bits);
    if (vector.kind == VectorKind::Split)
        packed_bytes += packedBytes(32 - __clz(vector.dictionary_size - 1));
    const char * const exceptions = vector.packed + packed_bytes;
    for (size_t i = threadIdx.x; i < vector.exceptions; i += blockDim.x)
    {
        const char * const exception = exceptions + i * (sizeof(uint16_t) + sizeof(Bits));
        const uint16_t position = load<uint16_t>(exception);
        if (position < vector.values)
            store(vector.to + position * sizeof(Bits), load<Bits>(exception + sizeof(uint16_t)));
        else
            is_correct = false;
    }
    return is_correct;
}

/// A block of threads a vector.
__global__ void decodeKernel(const AlpVector * vectors, uint32_t * failures)
{
    const AlpVector vector = vectors[blockIdx.x];
    if (vector.kind == VectorKind::None)
        return;
    const bool is_correct = vector.width == sizeof(float) ? decode<float, uint32_t>(vector) : decode<double, uint64_t>(vector);
    if (!is_correct)
        atomicOr(failures + vector.block, 1U);
}

}

__host__ size_t alpScratchBytes(size_t num_vectors)
{
    return num_vectors * sizeof(AlpVector);
}

__host__ void expandAlp(
    const AlpBlock * blocks, size_t count, size_t num_vectors, char * scratch, uint32_t * failures, cuda::stream_ref stream)
{
    if (count == 0)
        return;

    auto * const vectors = reinterpret_cast<AlpVector *>(scratch);
    checkCuda(cudaMemsetAsync(vectors, 0, alpScratchBytes(num_vectors), stream.get()), "Cannot clear the vectors of ALP blocks");
    walkKernel<<<static_cast<unsigned>((count + threads_per_walk - 1) / threads_per_walk), threads_per_walk, 0, stream.get()>>>(
        blocks, count, vectors, failures);
    checkCuda(cudaGetLastError(), "Cannot find the vectors of ALP blocks");
    if (num_vectors == 0)
        return;
    decodeKernel<<<static_cast<unsigned>(num_vectors), threads_per_vector, 0, stream.get()>>>(vectors, failures);
    checkCuda(cudaGetLastError(), "Cannot expand ALP blocks");
}

}
