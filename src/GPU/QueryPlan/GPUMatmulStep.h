#pragma once

#include "config.h"

#if USE_GPU && USE_TENSOR_ENGINE

#include <Columns/IColumn.h>
#include <Core/NamesAndTypes.h>
#include <Functions/TensorLayout.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ITransformingStep.h>

#include <memory>
#include <optional>
#include <vector>

namespace DB
{

/// A constant matrix, of which Tensor Engine keeps a copy on the device until this is gone.
class GPUMatrix;

/// The products of a column of tensors and a constant matrix, `matmul(tensors, matrix)`, and the elements of them that are
/// used, each as a column of its own.
struct GPUMatmul
{
    struct Element
    {
        /// From 0.
        size_t index;
        String name;
    };

    NameAndTypePair tensors;
    std::shared_ptr<const GPUMatrix> matrix;
    TensorLayoutPtr result;
    std::vector<Element> elements;
};

/// The products that the expressions of a query use. An expression uses an element of a product, a vector, as
/// `matmul(tensors, matrix)[index]` with a constant index, also after a `CAST` of the product to an `Array` of its elements.
/// `einsum` is taken with the subscripts of the same product, like `k,kj->j`, of the transposed matrix, like `k,jk->j`, and of two
/// vectors, `k,k->`, whose result is a number.
class GPUMatmuls
{
public:
    /// The column of the element that `node` is, if it is one, which is added to `products`.
    std::optional<NameAndTypePair> add(const ActionsDAG::Node & node);

    std::vector<GPUMatmul> products;
};

/// Multiplies on the device, by Tensor Engine: the columns of its input, then the elements of each product. The tensors and
/// the products stay on the device. The rows that a filter masked out are dropped first, and not multiplied.
class GPUMatmulStep : public ITransformingStep
{
public:
    GPUMatmulStep(SharedHeader input_header_, std::vector<GPUMatmul> products_);

    String getName() const override { return "GPUMatmul"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    void updateOutputHeader() override;

    const std::vector<GPUMatmul> products;
};

}

#endif
