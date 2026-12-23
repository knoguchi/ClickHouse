#include <DataTypes/Serializations/SerializationTensor.h>

#include <Columns/ColumnTensor.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/SerializationFixedString.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>

#include <algorithm>
#include <bit>


namespace DB
{

namespace
{

/// Elements are stored little endian, whatever the byte order of the server.
void swapBytesOfElements(char * data, size_t size, size_t element_bytes)
{
    for (char * element = data; element != data + size; element += element_bytes)
        std::reverse(element, element + element_bytes);
}

void writeElements(std::string_view elements, size_t element_bytes, WriteBuffer & ostr)
{
    if constexpr (std::endian::native == std::endian::little)
    {
        ostr.write(elements.data(), elements.size());
    }
    else
    {
        String swapped(elements);
        swapBytesOfElements(swapped.data(), swapped.size(), element_bytes);
        ostr.write(swapped.data(), swapped.size());
    }
}

/// Fixes the byte order of the elements that were read into `chars` starting from the position `begin`.
void restoreByteOrder(ColumnFixedString::Chars & chars, size_t begin, size_t element_bytes)
{
    if constexpr (std::endian::native != std::endian::little)
        swapBytesOfElements(reinterpret_cast<char *>(chars.data()) + begin, chars.size() - begin, element_bytes);
}

}

SerializationTensor::SerializationTensor(TensorLayoutPtr layout_, DataTypePtr arrays_type_)
    : layout(std::move(layout_))
    , arrays_type(std::move(arrays_type_))
    , arrays_serialization(arrays_type->getDefaultSerialization())
    , data_serialization(SerializationFixedString::create(layout->value_bytes))
{
}

UInt128 SerializationTensor::getHash(const TensorLayout & layout_)
{
    SipHash hash;
    hash.update("Tensor");
    hash.update(layout_.element_type);
    hash.update(layout_.shape.size());
    for (UInt64 dimension : layout_.shape)
        hash.update(dimension);
    return hash.get128();
}

SerializationPtr SerializationTensor::create(const TensorLayoutPtr & layout_, const DataTypePtr & arrays_type_)
{
    return ISerialization::pooled(getHash(*layout_), [&] { return new SerializationTensor(layout_, arrays_type_); });
}

void SerializationTensor::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto column = ColumnTensor::create(layout);
    column->insert(field);
    serializeBinary(*column, 0, ostr, settings);
}

void SerializationTensor::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto column = ColumnTensor::create(layout);
    deserializeBinary(*column, istr, settings);
    column->get(0, field);
}

void SerializationTensor::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const
{
    writeElements(column.getDataAt(row_num), layout->element_bytes, ostr);
}

void SerializationTensor::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto & data = assert_cast<ColumnTensor &>(column).getData();
    const size_t old_size = data.getChars().size();
    data_serialization->deserializeBinary(data, istr, settings);
    restoreByteOrder(data.getChars(), old_size, layout->element_bytes);
}

void SerializationTensor::serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const
{
    const auto & data = assert_cast<const ColumnTensor &>(column).getData();
    const size_t size = data.size();
    if (limit == 0 || offset + limit > size)
        limit = size - offset;

    if (limit)
        writeElements(data.getRawData().substr(offset * layout->value_bytes, limit * layout->value_bytes), layout->element_bytes, ostr);
}

void SerializationTensor::deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double avg_value_size_hint) const
{
    auto & data = assert_cast<ColumnTensor &>(column).getData();
    const size_t old_size = data.getChars().size();
    data_serialization->deserializeBinaryBulk(data, istr, limit, avg_value_size_hint);
    restoreByteOrder(data.getChars(), old_size, layout->element_bytes);
}

void SerializationTensor::serializeAsArrays(
    SerializeMethod method, const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto row = ColumnTensor::create(layout);
    row->insertFrom(column, row_num);
    (arrays_serialization.get()->*method)(*row->convertToNestedArrays(), 0, ostr, settings);
}

void SerializationTensor::deserializeAsArrays(
    DeserializeMethod method, IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto arrays = arrays_type->createColumn();
    (arrays_serialization.get()->*method)(*arrays, istr, settings);
    assert_cast<ColumnTensor &>(column).insertFromNestedArrays(*arrays, 0);
}

bool SerializationTensor::tryDeserializeAsArrays(
    TryDeserializeMethod method, IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto arrays = arrays_type->createColumn();
    return (arrays_serialization.get()->*method)(*arrays, istr, settings)
        && assert_cast<ColumnTensor &>(column).tryInsertFromNestedArrays(*arrays, 0);
}

void SerializationTensor::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeAsArrays(&ISerialization::serializeText, column, row_num, ostr, settings);
}

void SerializationTensor::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeAsArrays(&ISerialization::deserializeWholeText, column, istr, settings);
}

bool SerializationTensor::tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return tryDeserializeAsArrays(&ISerialization::tryDeserializeWholeText, column, istr, settings);
}

void SerializationTensor::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeAsArrays(&ISerialization::serializeTextEscaped, column, row_num, ostr, settings);
}

void SerializationTensor::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeAsArrays(&ISerialization::deserializeTextEscaped, column, istr, settings);
}

bool SerializationTensor::tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return tryDeserializeAsArrays(&ISerialization::tryDeserializeTextEscaped, column, istr, settings);
}

void SerializationTensor::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeAsArrays(&ISerialization::serializeTextQuoted, column, row_num, ostr, settings);
}

void SerializationTensor::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeAsArrays(&ISerialization::deserializeTextQuoted, column, istr, settings);
}

bool SerializationTensor::tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return tryDeserializeAsArrays(&ISerialization::tryDeserializeTextQuoted, column, istr, settings);
}

void SerializationTensor::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeAsArrays(&ISerialization::serializeTextCSV, column, row_num, ostr, settings);
}

void SerializationTensor::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeAsArrays(&ISerialization::deserializeTextCSV, column, istr, settings);
}

bool SerializationTensor::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return tryDeserializeAsArrays(&ISerialization::tryDeserializeTextCSV, column, istr, settings);
}

void SerializationTensor::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeAsArrays(&ISerialization::serializeTextJSON, column, row_num, ostr, settings);
}

void SerializationTensor::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeAsArrays(&ISerialization::deserializeTextJSON, column, istr, settings);
}

bool SerializationTensor::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    return tryDeserializeAsArrays(&ISerialization::tryDeserializeTextJSON, column, istr, settings);
}

void SerializationTensor::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeAsArrays(&ISerialization::serializeTextXML, column, row_num, ostr, settings);
}

}
