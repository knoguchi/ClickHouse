#pragma once

#include <Columns/ColumnFixedString.h>
#include <Columns/IColumn.h>
#include <Columns/TensorLayout.h>
#include <Core/Field.h>
#include <Common/assert_cast.h>

namespace DB
{

/** Column of tensors that all have the same element type and shape.
  *
  * The values are laid out in succession in one `ColumnFixedString`, each of them dense and row-major. So a range of rows
  * is one contiguous and aligned array of elements, which is passed to numeric kernels as is, without copying.
  */
class ColumnTensor final : public COWHelper<IColumnHelper<ColumnTensor>, ColumnTensor>
{
private:
    friend class COWHelper<IColumnHelper<ColumnTensor>, ColumnTensor>;

    /// `ColumnFixedString` with `n` equal to `layout->value_bytes`.
    WrappedPtr data;
    TensorLayoutPtr layout;

    ColumnTensor(MutableColumnPtr && data_, TensorLayoutPtr layout_);

public:
    using Base = COWHelper<IColumnHelper<ColumnTensor>, ColumnTensor>;

    static MutablePtr create(TensorLayoutPtr layout_);
    static MutablePtr create(MutableColumnPtr && data_, TensorLayoutPtr layout_) { return Base::create(std::move(data_), std::move(layout_)); }
    /// The data may be shared with other columns.
    static Ptr create(const ColumnPtr & data_, TensorLayoutPtr layout_)
    {
        return Base::create(const_cast<IColumn *>(data_.get())->getPtr(), std::move(layout_));
    }

    const char * getFamilyName() const override { return "Tensor"; }
    TypeIndex getDataType() const override { return TypeIndex::Tensor; }
    std::string getName() const override { return layout->getTypeName(); }
    MutableColumnPtr cloneResized(size_t new_size) const override;
    bool canBeInsideNullable() const override { return true; }

    /// Number of rows
    size_t size() const override { return data->size(); }

    Field operator[](size_t n) const override;
    void get(size_t n, Field & res) const override;
    void getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const override;

    std::string_view getDataAt(size_t n) const override { return data->getDataAt(n); }
    bool supportsGetDataAt() const override { return data->supportsGetDataAt(); }
    void insertData(const char * pos, size_t length) override { data->insertData(pos, length); }
    /// The `Field` of a value is a nested `Array` of `Float64`, which keeps the shape.
    void insert(const Field & x) override;
    bool tryInsert(const Field & x) override;
    bool isDefaultAt(size_t n) const override { return data->isDefaultAt(n); }
    bool hasOnlyTypeDefaults() const override { return data->hasOnlyTypeDefaults(); }

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertFrom(const IColumn & src_, size_t n) override;
    void insertManyFrom(const IColumn & src, size_t position, size_t length) override;
    void insertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#else
    void doInsertFrom(const IColumn & src_, size_t n) override;
    void doInsertManyFrom(const IColumn & src, size_t position, size_t length) override;
    void doInsertRangeFrom(const IColumn & src, size_t start, size_t length) override;
#endif

#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const override
#else
    int doCompareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const override
#endif
    {
        const auto & rhs = assert_cast<const ColumnTensor &>(rhs_);
        return data->compareAt(n, m, *rhs.data, nan_direction_hint);
    }

    void insertDefault() override { data->insertDefault(); }
    void popBack(size_t n) override { data->popBack(n); }
    std::string_view serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const override
    {
        return data->serializeValueIntoArena(n, arena, begin, settings);
    }
    char * serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const override
    {
        return data->serializeValueIntoMemory(n, memory, settings);
    }
    void deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings) override
    {
        data->deserializeAndInsertFromArena(in, settings);
    }
    void updateHashWithValue(size_t n, SipHash & hash) const override { data->updateHashWithValue(n, hash); }
    void updateHashFast(SipHash & hash) const override { data->updateHashFast(hash); }
    void computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const override
    {
        data->computeHashInto(row_begin, row_end, hash_out, initial);
    }

    void expand(FilterView mask, bool inverted) override;
    ColumnPtr filter(FilterView filt, ssize_t result_size_hint) const override;
    void filter(FilterView filt) override;
    ColumnPtr permute(PermutationView perm, size_t limit) const override;
    ColumnPtr index(const IColumn & indexes, size_t limit) const override;
    ColumnPtr replicate(OffsetsView offsets) const override;
    ColumnPtr compress(bool force_compression) const override;

    void getExtremes(Field & min, Field & max, size_t start, size_t end) const override;
    void getPermutation(
        PermutationSortDirection direction,
        PermutationSortStability stability,
        size_t limit,
        int nan_direction_hint,
        Permutation & res) const override
    {
        data->getPermutation(direction, stability, limit, nan_direction_hint, res);
    }

    void updatePermutation(
        PermutationSortDirection direction,
        PermutationSortStability stability,
        size_t limit,
        int nan_direction_hint,
        Permutation & res,
        EqualRanges & equal_ranges) const override
    {
        data->updatePermutation(direction, stability, limit, nan_direction_hint, res, equal_ranges);
    }

    void reserve(size_t n) override { data->reserve(n); }
    void prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor) override;
    void shrinkToFit() override { data->shrinkToFit(); }
    void ensureOwnership() override { data->ensureOwnership(); }
    void protect() override { data->protect(); }

    size_t capacity() const override { return data->capacity(); }
    size_t byteSize() const override { return data->byteSize(); }
    size_t byteSizeAt(size_t n) const override { return data->byteSizeAt(n); }
    size_t allocatedBytes() const override { return data->allocatedBytes(); }
    void updateCheckpoint(ColumnCheckpoint & checkpoint) const override { data->updateCheckpoint(checkpoint); }
    void rollback(const ColumnCheckpoint & checkpoint) override { data->rollback(checkpoint); }
    ColumnCheckpointPtr getCheckpoint() const override { return data->getCheckpoint(); }

    void forEachMutableSubcolumn(MutableColumnCallback callback) override;
    void forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback) override;
    void forEachSubcolumn(ColumnCallback callback) const override;
    void forEachSubcolumnRecursively(RecursiveColumnCallback callback) const override;
    void finalize() override { data->finalize(); }

    bool structureEquals(const IColumn & rhs) const override
    {
        const auto * rhs_tensor = typeid_cast<const ColumnTensor *>(&rhs);
        return rhs_tensor && *layout == *rhs_tensor->layout;
    }
    bool isFinalized() const override { return data->isFinalized(); }

    const TensorLayoutPtr & getLayout() const { return layout; }

    const ColumnPtr & getDataPtr() const { return data; }
    const ColumnFixedString & getData() const { return assert_cast<const ColumnFixedString &>(*data); }
    ColumnFixedString & getData() { return assert_cast<ColumnFixedString &>(*data); }

    /// Converts to `Array(...Array(T))` with as many levels as there are dimensions, where `T` is the element type.
    ColumnPtr convertToNestedArrays() const;

    /// Appends a row of a column with the structure that `convertToNestedArrays` returns.
    /// If the shape of the row differs, the column is not changed.
    void insertFromNestedArrays(const IColumn & arrays, size_t row);
    bool tryInsertFromNestedArrays(const IColumn & arrays, size_t row);
};

}
