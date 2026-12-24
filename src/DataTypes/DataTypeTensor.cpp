#include <DataTypes/DataTypeTensor.h>

#include <Columns/ColumnTensor.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationTensor.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTLiteral.h>
#include <Common/SipHash.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int UNEXPECTED_AST_STRUCTURE;
}

static DataTypePtr makeArraysType(const TensorLayout & layout, DataTypePtr element_type)
{
    for (size_t i = 0; i < layout.getRank(); ++i)
        element_type = make_intrusive<DataTypeArray>(element_type);
    return element_type;
}

DataTypeTensor::DataTypeTensor(TensorLayoutPtr layout_)
    : layout(std::move(layout_))
    , arrays_type(makeArraysType(
          *layout, layout->dispatchByElementType([]<typename T>(T) -> DataTypePtr { return make_intrusive<DataTypeNumber<T>>(); })))
{
}

DataTypePtr DataTypeTensor::getArraysTypeOf(DataTypePtr element_type) const
{
    return makeArraysType(*layout, std::move(element_type));
}

MutableColumnPtr DataTypeTensor::createColumn() const
{
    return ColumnTensor::create(layout);
}

Field DataTypeTensor::getDefault() const
{
    auto column = ColumnTensor::create(layout);
    column->insertDefault();
    return (*column)[0];
}

bool DataTypeTensor::equals(const IDataType & rhs) const
{
    return typeidEquals(typeid(rhs), typeid(*this)) && *layout == *static_cast<const DataTypeTensor &>(rhs).layout;
}

void DataTypeTensor::updateHashImpl(SipHash & hash) const
{
    hash.update(layout->element_type);
    hash.update(layout->shape.size());
    for (UInt64 dimension : layout->shape)
        hash.update(dimension);
}

SerializationPtr DataTypeTensor::doGetSerialization(const SerializationInfoSettings &) const
{
    return SerializationTensor::create(layout, arrays_type);
}

/// The structure of `Tensor(T)` without a shape.
static DataTypePtr createShapeAndDataType(TypeIndex element_type)
{
    DataTypePtr element;
    switch (element_type)
    {
        case TypeIndex::Float32: element = make_intrusive<DataTypeFloat32>(); break;
        case TypeIndex::Float64: element = make_intrusive<DataTypeFloat64>(); break;
        case TypeIndex::UInt32: element = make_intrusive<DataTypeUInt32>(); break;
        case TypeIndex::Int8: element = make_intrusive<DataTypeInt8>(); break;
        case TENSOR_Q8_0: element = make_intrusive<DataTypeUInt8>(); break;
        default:
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The elements of Tensor data type without a shape must be Float32, Float64, UInt32, Int8, or Q8_0. Got: {}", element_type);
    }

    return make_intrusive<DataTypeTuple>(
        DataTypes{make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>()), make_intrusive<DataTypeArray>(element)},
        Strings{"shape", "data"});
}

String getDynamicTensorTypeName(TypeIndex element_type)
{
    return element_type == TENSOR_Q8_0 ? "Tensor(Q8_0)" : fmt::format("Tensor({})", element_type);
}

static DataTypeCustomDescPtr createDynamicTensorDesc(TypeIndex element_type)
{
    return std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeDynamicTensorName>(getDynamicTensorTypeName(element_type)));
}

DataTypePtr createDynamicTensorType(TypeIndex element_type)
{
    auto type = createShapeAndDataType(element_type);
    type->setCustomization(createDynamicTensorDesc(element_type));
    return type;
}

std::optional<TypeIndex> tryGetElementTypeOfDynamicTensor(const IDataType & type)
{
    const auto * tuple = typeid_cast<const DataTypeTuple *>(&type);
    if (!tuple || tuple->getElements().size() != 2)
        return {};

    const auto * shape = typeid_cast<const DataTypeArray *>(tuple->getElement(0).get());
    const auto * data = typeid_cast<const DataTypeArray *>(tuple->getElement(1).get());
    if (!shape || !data || shape->getNestedType()->getTypeId() != TypeIndex::UInt64)
        return {};

    const auto element_type = data->getNestedType()->getTypeId();
    if (element_type != TypeIndex::Float32 && element_type != TypeIndex::Float64 && element_type != TypeIndex::UInt32
        && element_type != TypeIndex::Int8 && element_type != TENSOR_Q8_0)
        return {};
    return element_type;
}

static std::pair<DataTypePtr, DataTypeCustomDescPtr> create(const ASTPtr & arguments)
{
    if (!arguments || arguments->children.empty() || arguments->children.size() > 2)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Tensor data type must have one or two arguments: the type of the elements and, optionally, the shape, for example, Tensor(Float32, [768])");

    if (const auto * name = arguments->children[0]->as<ASTDataType>(); name && name->name == "Q8_0" && !name->getArguments())
    {
        if (arguments->children.size() != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tensor(Q8_0) data type cannot have a shape");
        return {createShapeAndDataType(TENSOR_Q8_0), createDynamicTensorDesc(TENSOR_Q8_0)};
    }

    const DataTypePtr element_type = DataTypeFactory::instance().get(arguments->children[0]);
    if (element_type->getTypeId() == TENSOR_Q8_0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The elements of Tensor data type cannot be {}", element_type->getName());

    if (arguments->children.size() == 1)
        return {createShapeAndDataType(element_type->getTypeId()), createDynamicTensorDesc(element_type->getTypeId())};

    const auto * literal = arguments->children[1]->as<ASTLiteral>();
    if (!literal || literal->value.getType() != Field::Types::Array)
        throw Exception(
            ErrorCodes::UNEXPECTED_AST_STRUCTURE,
            "The second argument of Tensor data type must be an array with the sizes of the dimensions. Got: {}",
            arguments->children[1]->formatForErrorMessage());

    VectorWithMemoryTracking<UInt64> shape;
    for (const auto & dimension : literal->value.safeGet<Array>())
    {
        if (dimension.getType() != Field::Types::UInt64)
            throw Exception(
                ErrorCodes::UNEXPECTED_AST_STRUCTURE,
                "The sizes of the dimensions of Tensor data type must be positive integers. Got: {}",
                arguments->children[1]->formatForErrorMessage());
        shape.push_back(dimension.safeGet<UInt64>());
    }

    return {
        make_intrusive<DataTypeTensor>(std::make_shared<const TensorLayout>(element_type->getTypeId(), std::move(shape))),
        std::make_unique<DataTypeCustomDesc>(nullptr)};
}

void registerDataTypeTensor(DataTypeFactory & factory)
{
    factory.registerDataTypeCustom("Tensor", create, DataTypeFactory::Case::Sensitive, Documentation{
            .description = R"DOCS_MD(
The `Tensor` data type stores a dense vector, matrix, or array of a higher rank, whose element type and shape are a part of the type. It is intended for numeric computations, such as the inference of machine learning models, inside of queries.

`Tensor` is experimental. To use it, enable the setting [`allow_experimental_tensor_type`](/reference/settings/session-settings#allow_experimental_tensor_type).

To declare a column of `Tensor` type, use the following syntax:

```sql
column_name Tensor(element_type, shape)
```

* `element_type` – the type of the elements: `Float32` or `Float64`.
* `shape` – an array with the sizes of the dimensions, which are positive integers: `[768]` for a vector, `[768, 10]` for a matrix.

## Creating tensors {#creating-tensors}

A value is written as nested arrays with as many levels as there are dimensions. The sizes of the arrays must match the shape:

```sql
SET allow_experimental_tensor_type = 1;

CREATE TABLE features (id UInt64, x Tensor(Float32, [3])) ENGINE = MergeTree ORDER BY id;
INSERT INTO features VALUES (1, [1, 2, 3]), (2, [4, 5, 6]);

SELECT CAST([[1, 0], [0, 1], [1, 1]] AS Tensor(Float32, [3, 2])) AS weights;
```

```text
┌─weights─────────────┐
│ [[1,0],[0,1],[1,1]] │
└─────────────────────┘
```

A `Tensor` can be cast back to an `Array`. The elements cannot be `NULL`, but the whole value can: use `Nullable(Tensor(...))`. The default value consists of zeros.

## Computing with tensors {#computing-with-tensors}

The function `matmul` multiplies a vector or a matrix by a matrix:

```sql
SELECT id, matmul(x, CAST([[1, 0], [0, 1], [1, 1]] AS Tensor(Float32, [3, 2]))) AS prediction
FROM features
ORDER BY id;
```

```text
┌─id─┬─prediction─┐
│  1 │ [4,5]      │
│  2 │ [10,11]    │
└────┴────────────┘
```

## Tensors of any shape {#tensors-of-any-shape}

`Tensor(element_type)` without a shape stores tensors whose shapes differ from value to value. The type of the elements can also be `UInt32` or `Int8`, and the dimensions can be 0.

It is a [Tuple](/reference/data-types/tuple) of the shape and the elements in the row-major order: `Tuple(shape Array(UInt64), data Array(element_type))`. A value is written and read as such a tuple:

```sql
SELECT ([2, 3], [1, 2, 3, 4, 5, 6])::Tensor(Float32) AS x, x.shape, x.data;
```

```text
┌─x─────────────────────┬─x.shape─┬─x.data────────┐
│ ([2,3],[1,2,3,4,5,6]) │ [2,3]   │ [1,2,3,4,5,6] │
└───────────────────────┴─────────┴───────────────┘
```

That the number of the elements matches the shape is checked when the value is used in a computation.

The function `tensor_run` computes a whole model with such tensors. `matmul` accepts only tensors with a shape in the type.

## 8-bit matrices {#8-bit-matrices}

The weights of a model can be `Tensor(Int8)`. In `tensor_run`, `matmul` multiplies `Float32` by `Int8`. A scale is a weight of its own.

`Tensor(Q8_0)` stores matrices, such as the weights of a language model, in about a quarter of the size of `Float32`. It is the format `Q8_0` of llama.cpp.

A block has 32 elements in 34 bytes: a `Float16` scale and 32 `Int8`. An element is the scale multiplied by its `Int8`. A block is a part of a column of the matrix, and the columns follow each other, so the number of rows must be a multiple of 32.

The type is a Tuple `Tuple(shape Array(UInt64), data Array(UInt8))`, where `shape` counts elements and `data` has the bytes of the blocks.

Only `tensor_run` computes with this type.

In a product with a matrix of either type, `matmul` rounds the `Float32` operand to 8 bits too. Every 32 elements of a row have a common scale.

## Limitations {#limitations}

The limitations are for tensors with a shape in the type.

* A value takes at most 256 MiB and has at most 32 dimensions.
* Tensors cannot be compared, so they cannot be used in `ORDER BY` or a table key. Cast them to `Array` for that.
* A `Tensor` cannot be cast to a `Tensor` of another element type or shape.
)DOCS_MD",
            .syntax = "Tensor(element_type[, shape])",
            .introduced_in = {27, 1},
        });
}

}
