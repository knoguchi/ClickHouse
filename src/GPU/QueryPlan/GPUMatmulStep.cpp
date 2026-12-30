#include <GPU/QueryPlan/GPUMatmulStep.h>

#if USE_GPU && USE_TENSOR_ENGINE

#include <GPU/GPUColumns.h>
#include <GPU/GPUMemory.h>
#include <GPU/QueryPlan/GPUChunk.h>
#include <GPU/TensorKernels.cuh>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTensor.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTensor.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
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
    explicit GPUMatrix(ColumnPtr column_)
        : column(std::move(column_))
        , identity(TensorEngine::newConstantIdentity())
    {
    }

    /// Waits for the streams that read the copy.
    ~GPUMatrix() { TensorEngine::forgetConstant(identity.data()); }

    const ColumnTensor & tensors() const { return assert_cast<const ColumnTensor &>(*column); }

    /// A column of one tensor.
    const ColumnPtr column;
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
        fmt::join(product.matrix->tensors().getLayout()->shape, ", "),
        product.elements.size());
}

/// Multiplies the tensors of each chunk on the stream of the chunk, and adds the elements after its columns.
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
        const GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        for (size_t i = 0; i < products.size(); ++i)
            GPU::waitOnFailure(device_batch->stream(), [&] { multiply(products[i], positions[i], *device_batch); });
        chunk = toChunk(device_batch);
    }

private:
    static void multiply(const GPUMatmul & product, size_t position, GPUChunk & chunk)
    {
        const size_t rows = chunk.rows();
        const cuda::stream_ref stream = chunk.stream();
        const TensorLayoutPtr & layout = assert_cast<const DataTypeTensor &>(*product.tensors.type).getLayout();
        const GPU::DeviceColumnView & view = chunk.column(position);
        if (view.kind != GPU::GPUColumnKind::Fixed || view.null_mask || view.fixed.width != layout->num_elements)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} on the GPU is not of {}", product.tensors.name, product.tensors.type->getName());

        /// Freed in the order of the stream, after the copies of the elements.
        GPU::DeviceBuffer result(stream);
        const size_t result_bytes = rows * product.result->value_bytes;
        char * const result_data = result.grow(result_bytes);

        const ColumnTensor & matrix = product.matrix->tensors();
        const te_batch lhs{
            .descriptor = TensorEngine::makeDescriptor(*layout),
            .data = view.fixed.data,
            .byte_len = rows * layout->value_bytes,
            .rows = rows,
            .is_constant = false,
            .cache_key = nullptr};
        const te_batch rhs{
            .descriptor = TensorEngine::makeDescriptor(*matrix.getLayout()),
            .data = matrix.getData().getRawData().data(),
            .byte_len = matrix.getLayout()->value_bytes,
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

std::optional<NameAndTypePair> GPUMatmuls::add(const ActionsDAG::Node & node)
{
    if (!TensorEngine::shares_gpu || !isFunction(node, "arrayElement", 2))
        return {};
    const ActionsDAG::Node & cast = withoutAliases(*node.children[0]);
    if (!isFunction(cast, "CAST", 2) && !isFunction(cast, "_CAST", 2))
        return {};
    const ActionsDAG::Node & matmul = withoutAliases(*cast.children[0]);
    if (!isFunction(matmul, "matmul", 2))
        return {};
    /// `Nullable` only because of the matrix, which a scalar subquery makes `Nullable`: the tensors are not, see below.
    const DataTypePtr result_type = removeNullable(matmul.result_type);
    if (!isTensor(result_type))
        return {};
    const ActionsDAG::Node & tensors = withoutAliases(*matmul.children[0]);
    if (tensors.type != ActionsDAG::ActionType::INPUT || !isTensor(tensors.result_type))
        return {};
    const ColumnConst * matrix = constantOf(withoutAliases(*matmul.children[1]));
    if (!matrix || matrix->isNullAt(0))
        return {};
    ColumnPtr data = matrix->getDataColumnPtr();
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(data.get()))
        data = nullable->getNestedColumnPtr();
    if (!typeid_cast<const ColumnTensor *>(data.get()))
        return {};

    const TensorLayoutPtr & result = assert_cast<const DataTypeTensor &>(*result_type).getLayout();
    const DataTypePtr element_type = elementTypeOf(*result);
    const auto * array = typeid_cast<const DataTypeArray *>(cast.result_type.get());
    if (result->getRank() != 1 || !array || !array->getNestedType()->equals(*element_type) || !node.result_type->equals(*element_type))
        return {};

    const ActionsDAG::Node & index_node = withoutAliases(*node.children[1]);
    const ColumnConst * index_column = constantOf(index_node);
    if (!index_column || !isNativeInteger(index_node.result_type))
        return {};
    /// As `arrayElement`: from 1, or from the end if negative. Past the ends it gives a default value, which is left to the CPU.
    const Int64 number = index_column->getInt(0);
    const auto size = static_cast<Int64>(result->num_elements);
    if (number == 0 || number > size || number < -size)
        return {};
    const size_t index = static_cast<size_t>(number > 0 ? number - 1 : size + number);

    auto product = std::ranges::find_if(
        products, [&](const GPUMatmul & other) { return other.tensors.name == tensors.result_name && other.matrix->column == data; });
    if (product == products.end())
    {
        products.push_back({
            .tensors = {tensors.result_name, tensors.result_type},
            .matrix = std::make_shared<const GPUMatrix>(data),
            .result = result,
            .elements = {},
        });
        product = std::prev(products.end());
    }

    const String name = fmt::format("__matmul_{}_{}", product - products.begin(), index);
    if (std::ranges::find(product->elements, index, &GPUMatmul::Element::index) == product->elements.end())
        product->elements.push_back({.index = index, .name = name});
    return NameAndTypePair(name, element_type);
}

GPUMatmulStep::GPUMatmulStep(SharedHeader input_header_, std::vector<GPUMatmul> products_)
    : ITransformingStep(input_header_, std::make_shared<const Block>(withElements(*input_header_, products_)), gpuStepTraits(/*per_stream=*/true, /*preserves_number_of_rows=*/true))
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
