#pragma once

#include <Columns/IColumn_fwd.h>
#include <Core/TypeId.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Common/VectorWithMemoryTracking.h>

#include <memory>


namespace DB
{

struct StorageID;

/// The weights of a model, read from a table. Immutable. The memory belongs to the server, not to the query that read them.
struct TensorWeights
{
    struct Weight
    {
        TypeIndex element_type = TypeIndex::Nothing;
        /// The shape and the elements are in `columns`.
        const UInt64 * shape = nullptr;
        size_t rank = 0;
        const char * data = nullptr;
        size_t byte_len = 0;
    };

    /// In the order of the column `position`.
    VectorWithMemoryTracking<Weight> weights;
    Columns columns;
    size_t allocated_bytes = 0;
};

using TensorWeightsPtr = std::shared_ptr<TensorWeights>;

struct TensorWeightCacheWeightFunction
{
    size_t operator()(const TensorWeights & weights) const { return sizeof(TensorWeights) + weights.allocated_bytes; }
};

/// Weights of models by the version of the table they were read from. A query holds the weights it uses,
/// so an eviction, as well as a change of the table, does not affect the queries that have already started.
class TensorWeightCache : public CacheBase<UInt128, TensorWeights, UInt128TrivialHash, TensorWeightCacheWeightFunction>
{
public:
    explicit TensorWeightCache(size_t max_size_in_bytes);
};

using TensorWeightCachePtr = std::shared_ptr<TensorWeightCache>;

/// Returns the current weights in the table, from the cache if possible. Checks the access of the user in either case.
/// The table is of the `MergeTree` family and has the columns `position` (0, 1, ...) and `tensor` (a `Tensor` without a shape or a `Variant` of them).
TensorWeightsPtr getTensorWeights(const StorageID & table_id, const ContextPtr & context);

}
