#include <Interpreters/TensorWeightCache.h>

#include <Access/Common/AccessFlags.h>
#include <Access/Common/AccessType.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/EnabledRowPolicies.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnVariant.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeVariant.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <QueryPipeline/BlockIO.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageProxy.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>

#include <algorithm>


namespace CurrentMetrics
{
    extern const Metric TensorWeightCacheBytes;
    extern const Metric TensorWeightCacheEntries;
}

namespace ProfileEvents
{
    extern const Event TensorWeightCacheHits;
    extern const Event TensorWeightCacheMisses;
}

namespace DB
{

namespace Setting
{
    extern const SettingsSeconds lock_acquire_timeout;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
}

TensorWeightCache::TensorWeightCache(size_t max_size_in_bytes)
    : CacheBase("LRU", CurrentMetrics::TensorWeightCacheBytes, CurrentMetrics::TensorWeightCacheEntries, max_size_in_bytes, NO_MAX_COUNT, 0)
{
}

TensorWeightsPtr TensorWeightCache::tryGetScalar(const IColumn & column) const
{
    const std::lock_guard lock(scalars_mutex);
    const auto it = scalars.find(&column);
    return it == scalars.end() ? nullptr : it->second.lock();
}

void TensorWeightCache::addScalar(const TensorWeightsPtr & weights)
{
    /// It grows with the server, not with the query.
    ServerOwnedMemoryScope scalars_not_charged_to_the_query;
    const std::lock_guard lock(scalars_mutex);
    std::erase_if(scalars, [](const auto & scalar) { return scalar.second.expired(); });
    scalars[weights->columns.at(0).get()] = weights;
}

namespace
{

/// Identifies the content of the table: every change makes new parts.
UInt128 getVersion(const MergeTreeData & table)
{
    SipHash hash;
    const auto table_id = table.getStorageID();
    hash.update(table_id.uuid);
    const String table_name = table_id.getFullTableName();
    hash.update(table_name.size());
    hash.update(table_name);

    for (const auto & parts : {table.getDataPartsVectorForInternalUsage(), table.getPatchPartsVectorForInternalUsage()})
    {
        hash.update(parts.size());
        for (const auto & part : parts)
        {
            hash.update(part->name.size());
            hash.update(part->name);
            const auto checksum = part->checksums.getTotalChecksumUInt128();
            hash.update(checksum.low64);
            hash.update(checksum.high64);
        }
    }
    return hash.get128();
}

/// The element types of the column with the tensors: one, or that of every variant.
/// Empty if the column has anything else.
using ElementTypes = VectorWithMemoryTracking<TypeIndex>;

ElementTypes getElementTypes(const IDataType & type)
{
    DataTypes types;
    if (const auto * variant = typeid_cast<const DataTypeVariant *>(&type))
        types = variant->getVariants();
    else
        types = {type.getPtr()};

    ElementTypes result;
    for (const auto & tensor_type : types)
    {
        const auto * array = typeid_cast<const DataTypeArray *>(tensor_type.get());
        if (!array)
            return {};
        const auto element_type = array->getNestedType()->getTypeId();
        switch (element_type)
        {
            case TypeIndex::Float32:
            case TypeIndex::Float64:
            case TypeIndex::UInt32:
            case TypeIndex::Int8:
            case TypeIndex::UInt8:
                result.push_back(element_type);
                break;
            default:
                return {};
        }
    }
    return result;
}

/// Refers to the data of the column.
TensorWeights::Weight getWeight(const IColumn & column, size_t row, TypeIndex element_type)
{
    const auto & elements = assert_cast<const ColumnArray &>(column);
    const size_t element_bytes = elements.getData().sizeOfValueIfFixed();
    const size_t begin = elements.getOffsets()[ssize_t(row) - 1];
    return {
        .element_type = element_type,
        .data = elements.getData().getRawData().data() + begin * element_bytes,
        .byte_len = (elements.getOffsets()[row] - begin) * element_bytes};
}

TensorWeights loadWeights(const StorageID & table_id, const ElementTypes & element_types, const ContextPtr & context)
{
    /// The access has been checked. The settings of the user, for example, a limit, must not affect what other queries get from the cache.
    auto load_context = Context::createCopy(context->getGlobalContext());
    load_context->makeQueryContext();
    load_context->setCurrentQueryId({});
    /// Every weight is a column of its own, which holds no memory but its elements.
    load_context->setSetting("max_block_size", UInt64(1));
    load_context->setSetting("use_uncompressed_cache", false);
    load_context->setSetting("use_columns_cache", false);

    QueryScope query_scope;
    if (!CurrentThread::getGroup())
        query_scope = QueryScope::create(load_context);

    TensorWeights result;
    VectorWithMemoryTracking<std::pair<UInt64, TensorWeights::Weight>> weights;

    const String query = "SELECT toUInt64(position), tensor FROM " + table_id.getFullTableName();
    BlockIO io = executeQuery(query, load_context, QueryFlags{.internal = true}).second;
    io.executeWithCallbacks([&]
    {
        const auto process = context->getProcessListElementSafe();
        PullingPipelineExecutor executor(io.pipeline);
        Block block;
        while (executor.pull(block))
        {
            if (process)
                process->checkTimeLimit();

            const auto positions = block.getByPosition(0).column->convertToFullIfWrapped();
            auto column = block.getByPosition(1).column->convertToFullIfWrapped();
            block.clear();

            if (column->allocatedBytes() > column->byteSize() + column->byteSize() / 8)
            {
                auto mutable_column = IColumn::mutate(std::move(column));
                mutable_column->shrinkToFit();
                column = std::move(mutable_column);
            }
            result.allocated_bytes += column->allocatedBytes();

            const auto * variants = typeid_cast<const ColumnVariant *>(column.get());
            for (size_t row = 0; row < column->size(); ++row)
            {
                const UInt64 position = positions->getUInt(row);
                if (!variants)
                {
                    weights.emplace_back(position, getWeight(*column, row, element_types.at(0)));
                    continue;
                }
                const auto discriminator = variants->globalDiscriminatorAt(row);
                if (discriminator == ColumnVariant::NULL_DISCRIMINATOR)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS, "The tensor at the position {} in the table {} with weights is NULL",
                        position, table_id.getNameForLogs());
                weights.emplace_back(position, getWeight(
                    variants->getVariantByGlobalDiscriminator(discriminator), variants->offsetAt(row), element_types.at(discriminator)));
            }
            result.columns.push_back(std::move(column));
        }
    });

    std::ranges::sort(weights, {}, [](const auto & weight) { return weight.first; });
    result.weights.reserve(weights.size());
    for (const auto & [position, weight] : weights)
    {
        if (position != result.weights.size())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The column `position` of the table {} with weights must have the values 0, 1, ... without gaps and duplicates. "
                "Expected {}, got {}", table_id.getNameForLogs(), result.weights.size(), position);
        result.weights.push_back(weight);
    }
    return result;
}

}

TensorWeightsPtr getTensorWeights(const StorageID & table_id, const ContextPtr & context)
{
    /// Otherwise the errors below would reveal the existence and the structure of a table the user cannot see.
    context->checkAccess(AccessType::SHOW_TABLES, table_id);

    auto storage = DatabaseCatalog::instance().getTable(table_id, context);
    auto table_lock = storage->lockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);
    const auto storage_id = storage->getStorageID();
    const auto metadata = storage->getInMemoryMetadataPtr(context, false);
    const auto & columns = metadata->getColumns();

    for (const auto * name : {"position", "tensor"})
        if (!columns.hasPhysical(name))
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column `{}` in the table {} with weights", name, storage_id.getNameForLogs());

    context->checkAccess(
        AccessType::SELECT, storage_id, columns.getColumnNamesForSelectAccessCheck({"position", "tensor"}, context, storage_id));

    /// The weights are shared by all users.
    const auto row_policy_filter
        = context->getRowPolicyFilter(storage_id.getDatabaseName(), storage_id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
    if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        throw Exception(
            ErrorCodes::ACCESS_DENIED, "Cannot read weights from the table {} because a row policy is applied on it", storage_id.getNameForLogs());

    const auto table = castStorage<MergeTreeData>(storage, DeferredTable::Load);
    if (!table)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The table {} with weights must have an engine of the MergeTree family, got {}",
            storage_id.getNameForLogs(), storage->getName());

    const auto position_type = columns.getPhysical("position").type;
    if (!isUInt8(position_type) && !isUInt16(position_type) && !isUInt32(position_type) && !isUInt64(position_type))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The column `position` of the table {} with weights must be an unsigned integer, got {}",
            storage_id.getNameForLogs(), position_type->getName());

    const auto tensor_type = columns.getPhysical("tensor").type;
    const auto element_types = getElementTypes(*tensor_type);
    if (element_types.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The column `tensor` of the table {} with weights must be an Array of Float32, Float64, UInt32, Int8 or UInt8, or a Variant of them, got {}",
            storage_id.getNameForLogs(), tensor_type->getName());

    const auto cache = context->getTensorWeightCache();

    /// A change while the weights are being read would leave them under the key of the previous version.
    static constexpr size_t max_attempts = 10;
    for (size_t attempt = 0; attempt < max_attempts; ++attempt)
    {
        const UInt128 version = getVersion(*table);
        auto load = [&]
        {
            /// Freed under it too, see `makeServerOwned`.
            ServerOwnedMemoryScope weights_not_charged_to_the_query;
            return makeServerOwned<TensorWeights>(loadWeights(storage_id, element_types, context));
        };

        TensorWeightsPtr weights;
        bool is_loaded = true;
        if (cache)
            std::tie(weights, is_loaded) = cache->getOrSet(version, load);
        else
            weights = load();
        ProfileEvents::increment(is_loaded ? ProfileEvents::TensorWeightCacheMisses : ProfileEvents::TensorWeightCacheHits);

        if (getVersion(*table) == version)
            return weights;
        if (cache)
            cache->remove(version);
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The table {} with weights is being changed too often", storage_id.getNameForLogs());
}

}
