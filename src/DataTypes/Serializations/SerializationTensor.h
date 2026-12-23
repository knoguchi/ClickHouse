#pragma once

#include <Columns/TensorLayout.h>
#include <DataTypes/Serializations/ISerialization.h>

namespace DB
{

/** Binary formats contain the elements of a value one after another, in the row-major order and little endian.
  * Text formats contain a value as nested arrays, for example `[[1,2],[3,4]]`.
  */
class SerializationTensor final : public ISerialization
{
private:
    TensorLayoutPtr layout;
    /// The type of nested arrays that text formats convert to.
    DataTypePtr arrays_type;
    SerializationPtr arrays_serialization;
    SerializationPtr data_serialization;

    SerializationTensor(TensorLayoutPtr layout_, DataTypePtr arrays_type_);

    using SerializeMethod = void (ISerialization::*)(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const;
    using DeserializeMethod = void (ISerialization::*)(IColumn &, ReadBuffer &, const FormatSettings &) const;
    using TryDeserializeMethod = bool (ISerialization::*)(IColumn &, ReadBuffer &, const FormatSettings &) const;

    void serializeAsArrays(SerializeMethod method, const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const;
    void deserializeAsArrays(DeserializeMethod method, IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;
    bool tryDeserializeAsArrays(TryDeserializeMethod method, IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;

public:
    static UInt128 getHash(const TensorLayout & layout_);
    static SerializationPtr create(const TensorLayoutPtr & layout_, const DataTypePtr & arrays_type_);

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const override;
    void deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double avg_value_size_hint) const override;

    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
};

}
