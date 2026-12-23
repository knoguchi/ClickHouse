#pragma once

#include <Columns/TensorLayout.h>
#include <DataTypes/IDataType.h>


namespace DB
{

/** A dense tensor of `Float32` or `Float64` with a fixed shape, for example, `Tensor(Float32, [768])`.
  * See `ColumnTensor` for the representation in memory.
  */
class DataTypeTensor final : public IDataType
{
private:
    const TensorLayoutPtr layout;
    /// `Array(...Array(T))` with as many levels as there are dimensions, where `T` is the element type.
    const DataTypePtr arrays_type;

public:
    static constexpr auto type_id = TypeIndex::Tensor;

    explicit DataTypeTensor(TensorLayoutPtr layout_);

    TypeIndex getTypeId() const override { return type_id; }
    std::string doGetName() const override { return layout->getTypeName(); }
    const char * getFamilyName() const override { return "Tensor"; }

    MutableColumnPtr createColumn() const override;

    /// Zeros.
    Field getDefault() const override;
    bool equals(const IDataType & rhs) const override;
    void updateHashImpl(SipHash & hash) const override;

    bool isParametric() const override { return true; }
    bool haveSubtypes() const override { return false; }
    bool canBeInsideNullable() const override { return true; }
    bool supportsSparseSerialization() const override { return false; }
    bool haveMaximumSizeOfValue() const override { return true; }
    size_t getSizeOfValueInMemory() const override { return layout->value_bytes; }

    const TensorLayoutPtr & getLayout() const { return layout; }

    /// The type of the nested arrays that a tensor converts to and from.
    const DataTypePtr & getArraysType() const { return arrays_type; }

    /// Nested arrays of the given element type, with as many levels as there are dimensions.
    DataTypePtr getArraysTypeOf(DataTypePtr element_type) const;

    SerializationPtr doGetSerialization(const SerializationInfoSettings & settings) const override;
};

}
