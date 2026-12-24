#pragma once

#include <Columns/TensorLayout.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/IDataType.h>

#include <optional>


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

/** `Tensor(T)` without a shape: every value has its own one, which may have dimensions of size 0.
  * It is a name for `Tuple(shape Array(UInt64), data Array(T))`, where `data` is row-major.
  * That `data` matches `shape` is checked by the functions that use the value.
  *
  * `Tensor(Q8_0)` is for matrices of 8-bit numbers. Every 32 elements of a column of the matrix are a block of 34 bytes:
  * a `Float16` scale and 32 `Int8`. The columns follow each other, as in the files of llama.cpp.
  * It is a name for `Tuple(shape Array(UInt64), data Array(UInt8))`, where `data` has the blocks.
  */
class DataTypeDynamicTensorName : public DataTypeCustomFixedName
{
public:
    using DataTypeCustomFixedName::DataTypeCustomFixedName;
};

/// The element type of `Tensor(Q8_0)`: the type of the bytes of its blocks. There is no `Tensor(UInt8)`.
constexpr TypeIndex TENSOR_Q8_0 = TypeIndex::UInt8;

/// For example, `Tensor(Float32)`.
String getDynamicTensorTypeName(TypeIndex element_type);

/// Throws if the element type is not `Float32`, `Float64`, `UInt32`, `Int8`, or `TENSOR_Q8_0`.
DataTypePtr createDynamicTensorType(TypeIndex element_type);

/// Returns nothing if the type is not a tensor without a shape. It may have lost its name, for example, as a part of a `Tuple`.
std::optional<TypeIndex> tryGetElementTypeOfDynamicTensor(const IDataType & type);

}
