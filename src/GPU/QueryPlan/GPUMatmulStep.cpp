#include <GPU/QueryPlan/GPUMatmulStep.h>

#if USE_GPU && USE_TENSOR_ENGINE

#include <GPU/GPUColumns.h>
#include <GPU/GPUMemory.h>
#include <GPU/QueryPlan/GPUChunk.h>
#include <GPU/TensorKernels.cuh>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnVector.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/EinsumSpec.h>
#include <Functions/IFunction.h>
#include <Functions/TensorArgument.h>
#include <Functions/TensorEngine.h>
#include <IO/Operators.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/Exception.h>
#include <Common/JSONBuilder.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <boost/noncopyable.hpp>
#include <fmt/ranges.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int LOGICAL_ERROR;
}

class GPUMatrix : private boost::noncopyable
{
public:
    GPUMatrix(ColumnPtr source_, bool is_transposed_, ColumnPtr column_, TensorLayoutPtr layout_)
        : source(std::move(source_))
        , is_transposed(is_transposed_)
        , column(std::move(column_))
        , layout(std::move(layout_))
        , identity(TensorEngine::newConstantIdentity())
    {
    }

    /// Waits for the streams that read the copy.
    ~GPUMatrix() { TensorEngine::forgetConstant(identity.data()); }

    /// The constant of the query, and whether `column` has its transposed matrix.
    const ColumnPtr source;
    const bool is_transposed;
    /// A column of one matrix.
    const ColumnPtr column;
    const TensorLayoutPtr layout;
    const std::array<uint8_t, 16> identity;
};

namespace
{

const ActionsDAG::Node & withoutAliases(const ActionsDAG::Node & node)
{
    const ActionsDAG::Node * result = &node;
    while (result->type == ActionsDAG::ActionType::ALIAS)
        result = result->children.front();
    return *result;
}

bool isFunction(const ActionsDAG::Node & node, std::string_view name, size_t arguments)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base->getName() == name && node.children.size() == arguments;
}

const ColumnConst * constantOf(const ActionsDAG::Node & node)
{
    return node.column ? typeid_cast<const ColumnConst *>(node.column.get()) : nullptr;
}

DataTypePtr elementTypeOf(const TensorLayout & layout)
{
    if (layout.element_type == TypeIndex::Float32)
        return make_intrusive<DataTypeFloat32>();
    return make_intrusive<DataTypeFloat64>();
}

Block withElements(const Block & input, const std::vector<GPUMatmul> & products)
{
    Block output = input;
    for (const auto & product : products)
        for (const auto & element : product.elements)
            output.insert({elementTypeOf(*product.result), element.name});
    return output;
}

String describe(const GPUMatmul & product)
{
    return fmt::format(
        "matmul({}, constant [{}]), {} elements of it",
        product.tensors.name,
        fmt::join(product.matrix->layout->shape, ", "),
        product.elements.size());
}

/// Multiplies the tensors of each chunk on the stream of the chunk, and adds the elements after its columns. Of a chunk a
/// filter masked, the rows it keeps are compacted first, so that no others are multiplied.
class GPUMatmulTransform : public ISimpleTransform
{
public:
    GPUMatmulTransform(const std::vector<GPUMatmul> & products_, const Block & input_header)
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
        , products(products_)
    {
        for (const auto & product : products)
            positions.push_back(positionsIn(input_header, {product.tensors.name}, "GPUMatmul").front());
    }

    String getName() const override { return "GPUMatmul"; }

protected:
    void transform(Chunk & chunk) override
    {
        GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        if (!device_batch->filterMask().keepsAll())
        {
            device_batch = device_batch->filtered();
            if (!device_batch)
            {
                chunk.clear();
                return;
            }
        }

        for (size_t i = 0; i < products.size(); ++i)
            GPU::waitOnFailure(device_batch->stream(), [&] { multiply(products[i], positions[i], *device_batch); });
        chunk = toChunk(device_batch);
    }

private:
    static void multiply(const GPUMatmul & product, size_t position, GPUChunk & chunk)
    {
        const size_t rows = chunk.rows();
        const cuda::stream_ref stream = chunk.stream();
        const TensorLayoutPtr layout = tryGetTensorLayout(product.tensors.type);
        const GPU::DeviceColumnView & view = chunk.column(position);
        if (view.kind != GPU::GPUColumnKind::Fixed || view.null_mask || view.fixed.width != layout->num_elements)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} on the GPU is not of {}", product.tensors.name, product.tensors.type->getName());

        /// Freed in the order of the stream, after the copies of the elements.
        GPU::DeviceBuffer result(stream);
        const size_t result_bytes = rows * product.result->value_bytes;
        char * const result_data = result.grow(result_bytes);

        const TensorArgument matrix(*product.matrix->column, product.matrix->layout);
        const te_batch lhs{
            .descriptor = TensorEngine::makeDescriptor(*layout),
            .data = view.fixed.data,
            .byte_len = rows * layout->value_bytes,
            .rows = rows,
            .is_constant = false,
            .cache_key = nullptr};
        const te_batch rhs{
            .descriptor = TensorEngine::makeDescriptor(*matrix.layout),
            .data = matrix.data.data(),
            .byte_len = matrix.layout->value_bytes,
            .rows = rows,
            .is_constant = true,
            .cache_key = product.matrix->identity.data()};
        const te_batch_output output{
            .descriptor = TensorEngine::makeDescriptor(*product.result), .data = result_data, .byte_len = result_bytes, .rows = rows};
        te_error error;
        TensorEngine::checkError(
            te_matmul_on_device(&lhs, &rhs, &output, stream.get(), &error), error, "matmul", ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT);

        for (const auto & element : product.elements)
        {
            auto values = std::make_shared<GPU::DeviceBuffer>(stream);
            char * const data = values->grow(rows * product.result->element_bytes);
            GPU::copyElementOfRows(result_data, view.fixed.element_type, product.result->num_elements, element.index, rows, data, stream);
            const GPU::DeviceFixedColumn column{.element_type = view.fixed.element_type, .data = data, .rows = rows};
            chunk.addColumn(column, std::move(values));
        }
    }

    const std::vector<GPUMatmul> products;
    std::vector<size_t> positions;
};

}

namespace
{

/// A product of a column of vectors and a constant matrix, or a constant vector, which is a matrix of one column.
struct ProductOfVectors
{
    const ActionsDAG::Node * vectors = nullptr;
    const ActionsDAG::Node * matrix = nullptr;
    /// The first dimension of the matrix is the one of the result.
    bool is_transposed = false;
};

/// `matmul(vectors, matrix)`, or `einsum` with the subscripts of such a product, like `k,kj->j`, in either order of the tensors.
std::optional<ProductOfVectors> productOf(const ActionsDAG::Node & node)
{
    auto product_of = [](const ActionsDAG::Node & vectors, const ActionsDAG::Node & matrix, bool is_transposed) -> std::optional<ProductOfVectors>
    {
        if (vectors.type != ActionsDAG::ActionType::INPUT || !constantOf(matrix))
            return {};
        return ProductOfVectors{.vectors = &vectors, .matrix = &matrix, .is_transposed = is_transposed};
    };

    if (isFunction(node, "matmul", 2))
        return product_of(withoutAliases(*node.children[0]), withoutAliases(*node.children[1]), false);

    if (!isFunction(node, "einsum", 3))
        return {};
    const ColumnConst * subscripts = constantOf(withoutAliases(*node.children[0]));
    if (!subscripts || !isString(node.children[0]->result_type))
        return {};
    const EinsumSpec spec = parseEinsumSpec(subscripts->getDataAt(0));
    for (size_t i = 0; i < 2; ++i)
    {
        const auto & vector = spec.inputs[i];
        const auto & matrix = spec.inputs[1 - i];
        if (vector.size() != 1 || spec.contracted != vector || spec.output.size() + 1 != matrix.size())
            continue;
        const bool is_transposed = matrix.front() != vector.front();
        if (is_transposed && matrix.back() != vector.front())
            continue;
        if (auto product = product_of(withoutAliases(*node.children[1 + i]), withoutAliases(*node.children[2 - i]), is_transposed))
            return product;
    }
    return {};
}

/// The matrix of the dimensions of the vectors and of the result, from the constant of the query.
std::shared_ptr<const GPUMatrix> makeMatrix(const ColumnPtr & source, const TensorLayoutPtr & layout, bool is_transposed)
{
    const size_t vector_size = is_transposed ? layout->shape[1] : layout->shape[0];
    const size_t result_size = layout->num_elements / vector_size;
    VectorWithMemoryTracking<UInt64> shape{vector_size, result_size};
    auto matrix_layout = std::make_shared<const TensorLayout>(layout->element_type, std::move(shape));

    ColumnPtr column = source;
    for (size_t i = 0; i < layout->getRank(); ++i)
        column = assert_cast<const ColumnFixedArray &>(*column).getDataPtr();
    if (is_transposed)
    {
        layout->dispatchByElementType([&](auto element)
        {
            using Element = decltype(element);
            const auto & from = assert_cast<const ColumnVector<Element> &>(*column).getData();
            auto transposed = ColumnVector<Element>::create(layout->num_elements);
            auto & to = transposed->getData();
            for (size_t i = 0; i < result_size; ++i)
                for (size_t k = 0; k < vector_size; ++k)
                    to[k * result_size + i] = from[i * vector_size + k];
            column = std::move(transposed);
        });
    }
    column = ColumnFixedArray::create(ColumnFixedArray::create(column, result_size), vector_size);
    return std::make_shared<const GPUMatrix>(source, is_transposed, column, std::move(matrix_layout));
}

/// The index from 0 of the element that `arrayElement` takes with the constant `node` of an array of `size` elements.
std::optional<size_t> elementIndexOf(const ActionsDAG::Node & node, size_t size)
{
    const ColumnConst * column = constantOf(node);
    if (!column || !isNativeInteger(node.result_type))
        return {};
    /// As `arrayElement`: from 1, or from the end if negative. Past the ends it gives a default value, which is left to the CPU.
    const Int64 number = column->getInt(0);
    if (number == 0 || number > static_cast<Int64>(size) || number < -static_cast<Int64>(size))
        return {};
    return static_cast<size_t>(number > 0 ? number - 1 : static_cast<Int64>(size) + number);
}

}

std::optional<NameAndTypePair> GPUMatmuls::add(const ActionsDAG::Node & node)
{
    if (!TensorEngine::shares_gpu)
        return {};

    /// Either an element of the result, or the result of a product of two vectors, which is a number.
    const bool is_element = isFunction(node, "arrayElement", 2);
    const ActionsDAG::Node * product_node = &node;
    if (is_element)
    {
        product_node = &withoutAliases(*node.children[0]);
        if (isFunction(*product_node, "CAST", 2) || isFunction(*product_node, "_CAST", 2))
        {
            const auto * array = typeid_cast<const DataTypeArray *>(product_node->result_type.get());
            if (!array || !array->getNestedType()->equals(*node.result_type))
                return {};
            product_node = &withoutAliases(*product_node->children[0]);
        }
    }

    const auto source = productOf(*product_node);
    if (!source || !TensorLayout::isSupportedElementType(node.result_type->getTypeId()))
        return {};

    /// `einsum` converts the elements to a common type, which is left to the CPU.
    const DataTypePtr & element_type = node.result_type;
    auto layout_of = [&](const DataTypePtr & type) -> TensorLayoutPtr
    {
        const IDataType * element = type.get();
        while (const auto * array = typeid_cast<const DataTypeFixedArray *>(element))
            element = array->getNestedType().get();
        return element->equals(*element_type) ? tryGetTensorLayout(type) : nullptr;
    };
    const TensorLayoutPtr vectors = layout_of(source->vectors->result_type);
    const TensorLayoutPtr matrix = layout_of(source->matrix->result_type);
    if (!vectors || vectors->getRank() != 1 || !matrix || matrix->getRank() != (is_element ? 2 : 1))
        return {};

    const size_t result_size = matrix->num_elements / vectors->num_elements;
    const std::optional<size_t> index = is_element ? elementIndexOf(withoutAliases(*node.children[1]), result_size) : 0;
    if (!index)
        return {};

    const ColumnPtr & data = constantOf(*source->matrix)->getDataColumnPtr();
    const String & vectors_name = source->vectors->result_name;
    auto product = std::ranges::find_if(products, [&](const GPUMatmul & other)
    {
        return other.tensors.name == vectors_name && other.matrix->source == data && other.matrix->is_transposed == source->is_transposed;
    });
    if (product == products.end())
    {
        products.push_back({
            .tensors = {vectors_name, source->vectors->result_type},
            .matrix = makeMatrix(data, matrix, source->is_transposed),
            .result = std::make_shared<const TensorLayout>(matrix->element_type, VectorWithMemoryTracking<UInt64>{result_size}),
            .elements = {},
        });
        product = std::prev(products.end());
    }

    const String name = fmt::format("__matmul_{}_{}", product - products.begin(), *index);
    if (std::ranges::find(product->elements, *index, &GPUMatmul::Element::index) == product->elements.end())
        product->elements.push_back({.index = *index, .name = name});
    return NameAndTypePair(name, element_type);
}

GPUMatmulStep::GPUMatmulStep(SharedHeader input_header_, std::vector<GPUMatmul> products_)
    : ITransformingStep(input_header_, std::make_shared<const Block>(withElements(*input_header_, products_)), gpuStepTraits(/*per_stream=*/true, /*preserves_number_of_rows=*/false))
    , products(std::move(products_))
{
    for (const auto & product : products)
    {
        const auto * input = input_header_->findByName(product.tensors.name);
        if (!input || !input->type->equals(*product.tensors.type))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "A product on the GPU of column {}, which its input has not of type {}",
                product.tensors.name, product.tensors.type->getName());
    }
}

void GPUMatmulStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(withElements(*input_headers.front(), products));
}

void GPUMatmulStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const Block & input = *input_headers.front();
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUMatmulTransform>(products, input); });
}

void GPUMatmulStep::describeActions(FormatSettings & format_settings) const
{
    for (const auto & product : products)
        format_settings.out << format_settings.detail_prefix << "Multiplied on the device: " << describe(product) << "\n";
}

void GPUMatmulStep::describeActions(JSONBuilder::JSONMap & map) const
{
    auto products_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & product : products)
        products_array->add(describe(product));
    map.add("Multiplied on the device", std::move(products_array));
}

}

#endif
