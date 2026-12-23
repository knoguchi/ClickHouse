#include <Columns/ColumnTensor.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnVector.h>
#include <IO/Operators.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/typeid_cast.h>

#include <ranges>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
}

namespace
{

template <typename T>
Field elementsToField(const T * elements, const TensorLayout & layout, size_t dimension, size_t num_elements)
{
    const size_t size = layout.shape[dimension];
    const size_t stride = num_elements / size;

    Array res;
    res.reserve(size);
    for (size_t i = 0; i < size; ++i)
    {
        if (dimension + 1 == layout.getRank())
            res.push_back(Float64(elements[i]));
        else
            res.push_back(elementsToField(elements + i * stride, layout, dimension + 1, stride));
    }
    return res;
}

/// Writes the elements of `field` to `out` and advances it. Returns false if `field` is not a tensor of this shape.
template <typename T>
bool fieldToElements(const Field & field, const TensorLayout & layout, size_t dimension, T *& out)
{
    if (dimension == layout.getRank())
    {
        switch (field.getType())
        {
            case Field::Types::Float64: *out = static_cast<T>(field.safeGet<Float64>()); break;
            case Field::Types::UInt64: *out = static_cast<T>(field.safeGet<UInt64>()); break;
            case Field::Types::Int64: *out = static_cast<T>(field.safeGet<Int64>()); break;
            default: return false;
        }
        ++out;
        return true;
    }

    if (field.getType() != Field::Types::Array)
        return false;

    const auto & array = field.safeGet<Array>();
    if (array.size() != layout.shape[dimension])
        return false;

    for (const auto & element : array)
        if (!fieldToElements(element, layout, dimension + 1, out))
            return false;
    return true;
}

template <typename T>
void writeElementsName(WriteBufferFromOwnString & buf, const T *& elements, const TensorLayout & layout, size_t dimension, const IColumn::Options & options)
{
    if (dimension == layout.getRank())
    {
        buf << FieldVisitorToString()(Float64(*elements));
        ++elements;
        return;
    }

    buf << "[";
    for (size_t i = 0; i < layout.shape[dimension]; ++i)
    {
        if (!options.notFull(buf))
            return;
        if (i > 0)
            buf << ", ";
        writeElementsName(buf, elements, layout, dimension + 1, options);
    }
    buf << "]";
}

}

ColumnTensor::ColumnTensor(MutableColumnPtr && data_, TensorLayoutPtr layout_)
    : data(std::move(data_))
    , layout(std::move(layout_))
{
    /// The data may be shared with other columns here, so it can only be accessed as constant.
    const IColumn & data_column = *getDataPtr();
    const auto * fixed_string = typeid_cast<const ColumnFixedString *>(&data_column);
    if (!fixed_string || fixed_string->getN() != layout->value_bytes)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected data column {} of {}", data_column.getName(), layout->getTypeName());
}

ColumnTensor::MutablePtr ColumnTensor::create(TensorLayoutPtr layout_)
{
    auto data_column = ColumnFixedString::create(layout_->value_bytes);
    return Base::create(std::move(data_column), std::move(layout_));
}

MutableColumnPtr ColumnTensor::cloneResized(size_t new_size) const
{
    return create(data->cloneResized(new_size), layout);
}

Field ColumnTensor::operator[](size_t n) const
{
    Field res;
    get(n, res);
    return res;
}

void ColumnTensor::get(size_t n, Field & res) const
{
    layout->dispatchByElementType([&]<typename T>(T)
    {
        res = elementsToField(reinterpret_cast<const T *>(data->getDataAt(n).data()), *layout, 0, layout->num_elements);
    });
}

void ColumnTensor::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    if (!options.notFull(name_buf))
        return;

    layout->dispatchByElementType([&]<typename T>(T)
    {
        const auto * elements = reinterpret_cast<const T *>(data->getDataAt(n).data());
        writeElementsName(name_buf, elements, *layout, 0, options);
    });
}

bool ColumnTensor::tryInsert(const Field & x)
{
    auto & chars = getData().getChars();
    const size_t old_size = chars.size();
    chars.resize(old_size + layout->value_bytes);

    const bool inserted = layout->dispatchByElementType([&]<typename T>(T)
    {
        auto * out = reinterpret_cast<T *>(chars.data() + old_size);
        return fieldToElements(x, *layout, 0, out);
    });

    if (!inserted)
        chars.resize_assume_reserved(old_size);
    return inserted;
}

void ColumnTensor::insert(const Field & x)
{
    if (!tryInsert(x))
        throw Exception(
            ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH, "The value of type {} does not match {}", x.getTypeName(), layout->getTypeName());
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnTensor::insertFrom(const IColumn & src, size_t n)
#else
void ColumnTensor::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    data->insertFrom(*assert_cast<const ColumnTensor &>(src).data, n);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnTensor::insertManyFrom(const IColumn & src, size_t position, size_t length)
#else
void ColumnTensor::doInsertManyFrom(const IColumn & src, size_t position, size_t length)
#endif
{
    data->insertManyFrom(*assert_cast<const ColumnTensor &>(src).data, position, length);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnTensor::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnTensor::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    data->insertRangeFrom(*assert_cast<const ColumnTensor &>(src).data, start, length);
}

ColumnPtr ColumnTensor::filter(FilterView filt, ssize_t result_size_hint) const
{
    return create(data->filter(filt, result_size_hint), layout);
}

void ColumnTensor::filter(FilterView filt)
{
    data->filter(filt);
}

void ColumnTensor::expand(FilterView mask, bool inverted)
{
    data->expand(mask, inverted);
}

ColumnPtr ColumnTensor::permute(PermutationView perm, size_t limit) const
{
    return create(data->permute(perm, limit), layout);
}

ColumnPtr ColumnTensor::index(const IColumn & indexes, size_t limit) const
{
    return create(data->index(indexes, limit), layout);
}

ColumnPtr ColumnTensor::replicate(OffsetsView offsets) const
{
    return create(data->replicate(offsets), layout);
}

ColumnPtr ColumnTensor::compress(bool force_compression) const
{
    auto compressed = data->compress(force_compression);
    const auto byte_size = compressed->byteSize();
    return ColumnCompressed::create(
        size(),
        byte_size,
        [my_compressed = std::move(compressed), my_layout = layout] { return create(my_compressed->decompress(), my_layout); });
}

void ColumnTensor::getExtremes(Field & min, Field & max, size_t /*start*/, size_t /*end*/) const
{
    /// Tensors are not ordered.
    auto default_value = ColumnTensor::create(layout);
    default_value->insertDefault();
    default_value->get(0, min);
    max = min;
}

void ColumnTensor::prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    VectorWithMemoryTracking<ColumnPtr> source_data_columns;
    source_data_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
        source_data_columns.push_back(assert_cast<const ColumnTensor &>(*source_column).data);
    data->prepareForSquashing(source_data_columns, factor);
}

void ColumnTensor::forEachMutableSubcolumn(MutableColumnCallback callback)
{
    callback(data);
}

void ColumnTensor::forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback)
{
    callback(*data);
    data->forEachMutableSubcolumnRecursively(callback);
}

void ColumnTensor::forEachSubcolumn(ColumnCallback callback) const
{
    callback(data);
}

void ColumnTensor::forEachSubcolumnRecursively(RecursiveColumnCallback callback) const
{
    callback(*data);
    data->forEachSubcolumnRecursively(callback);
}

ColumnPtr ColumnTensor::convertToNestedArrays() const
{
    const size_t rows = size();
    const size_t total_elements = rows * layout->num_elements;

    ColumnPtr res = layout->dispatchByElementType([&]<typename T>(T) -> ColumnPtr
    {
        auto elements = ColumnVector<T>::create(total_elements);
        if (total_elements)
            memcpy(elements->getData().data(), getData().getChars().data(), total_elements * sizeof(T));
        return elements;
    });

    size_t num_values = total_elements;
    for (const size_t dimension_size : layout->shape | std::views::reverse)
    {
        num_values /= dimension_size;

        auto offsets = ColumnArray::ColumnOffsets::create(num_values);
        auto & offsets_data = offsets->getData();
        for (size_t i = 0; i < num_values; ++i)
            offsets_data[i] = (i + 1) * dimension_size;

        res = ColumnArray::create(res, std::move(offsets));
    }
    return res;
}

bool ColumnTensor::tryInsertFromNestedArrays(const IColumn & arrays, size_t row)
{
    const IColumn * level = &arrays;
    /// The range of the values of the current level that belong to the row.
    size_t begin = row;
    size_t end = row + 1;

    for (UInt64 dimension : layout->shape)
    {
        const auto & array = assert_cast<const ColumnArray &>(*level);
        for (size_t i = begin; i < end; ++i)
            if (array.getSize(i) != dimension)
                return false;

        begin = array.getOffset(begin);
        end = array.getOffsets()[end - 1];
        level = &array.getData();
    }

    layout->dispatchByElementType([&]<typename T>(T)
    {
        const auto & elements = assert_cast<const ColumnVector<T> &>(*level).getData();
        getData().insertData(reinterpret_cast<const char *>(&elements[begin]), layout->value_bytes);
    });
    return true;
}

void ColumnTensor::insertFromNestedArrays(const IColumn & arrays, size_t row)
{
    if (!tryInsertFromNestedArrays(arrays, row))
        throw Exception(
            ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
            "The sizes of the arrays do not match the shape {} of {}",
            layout->getShapeName(),
            layout->getTypeName());
}

}
