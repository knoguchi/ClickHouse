#include <DataTypes/DataTypeTensor.h>

#include <Columns/ColumnTensor.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationTensor.h>
#include <Parsers/ASTLiteral.h>
#include <Common/SipHash.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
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

static DataTypePtr create(const ASTPtr & arguments)
{
    if (!arguments || arguments->children.empty() || arguments->children.size() > 2)
        throw Exception(
            ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
            "Tensor data type must have two arguments: the type of the elements and the shape, for example, Tensor(Float32, [768])");

    const DataTypePtr element_type = DataTypeFactory::instance().get(arguments->children[0]);

    if (arguments->children.size() == 1)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Tensor data type without a shape is not supported. Specify the shape, for example, Tensor({}, [768])",
            element_type->getName());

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

    return make_intrusive<DataTypeTensor>(std::make_shared<const TensorLayout>(element_type->getTypeId(), std::move(shape)));
}

void registerDataTypeTensor(DataTypeFactory & factory)
{
    factory.registerDataType("Tensor", create, DataTypeFactory::Case::Sensitive, Documentation{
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

## Limitations {#limitations}

* A value takes at most 256 MiB and has at most 32 dimensions.
* Tensors cannot be compared, so they cannot be used in `ORDER BY` or a table key. Cast them to `Array` for that.
* A `Tensor` cannot be cast to a `Tensor` of another element type or shape.
)DOCS_MD",
            .syntax = "Tensor(element_type, shape)",
            .introduced_in = {27, 1},
        });
}

}
