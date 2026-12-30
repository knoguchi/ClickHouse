#include "config.h"

#if USE_TENSOR_ENGINE

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/TensorGraph.h>
#include <Functions/TensorLayout.h>
#include <Functions/TensorLoop.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/fuseTensorFunctions.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <array>
#include <memory>
#include <vector>
#include <cmath>
#include <functional>
#include <limits>
#include <optional>
#include <ranges>
#include <stack>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

using Node = ActionsDAG::Node;
using NodeRawConstPtrs = ActionsDAG::NodeRawConstPtrs;

/// The type of elements if the value is a tensor, and the type itself otherwise.
TypeIndex getElementType(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->element_type : type->getTypeId();
}

/// The type of elements for constant arrays, which are converted to the type of the graph.
constexpr TypeIndex any_element_type = TypeIndex::Nothing;

/// An `Array`, also a multidimensional one, of numbers of any type.
bool isArrayOfNumbers(const DataTypePtr & type)
{
    const IDataType * element_type = type.get();
    while (true)
    {
        if (const auto * array = typeid_cast<const DataTypeArray *>(element_type))
            element_type = array->getNestedType().get();
        else if (const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(element_type))
            element_type = fixed_array->getNestedType().get();
        else
            break;
    }
    return typeid_cast<const DataTypeArray *>(type.get()) && isNativeNumber(element_type->getPtr());
}

size_t getRank(const DataTypePtr & type)
{
    if (const auto shape = tryGetTensorShape(type))
        return shape->sizes.size();
    size_t rank = 0;
    if (isArrayOfNumbers(type))
        for (const auto * array = typeid_cast<const DataTypeArray *>(type.get()); array;
             array = typeid_cast<const DataTypeArray *>(array->getNestedType().get()))
            ++rank;
    return rank;
}

bool hasUnknownSizes(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->hasUnknownSizes() : isArrayOfNumbers(type);
}

using Sizes = VectorWithMemoryTracking<UInt64>;

/// The sizes of the dimensions, and none for a number.
Sizes getSizes(const DataTypePtr & type)
{
    const auto shape = tryGetTensorShape(type);
    return shape ? shape->sizes : Sizes{};
}

/// The sizes of the result of an operation that broadcasts. A size that is not known can be known from the other operand.
Sizes broadcastSizes(const Sizes & lhs, const Sizes & rhs)
{
    const auto & longer = lhs.size() >= rhs.size() ? lhs : rhs;
    const auto & shorter = lhs.size() >= rhs.size() ? rhs : lhs;
    Sizes result = longer;
    for (size_t i = 0; i < shorter.size(); ++i)
    {
        auto & size = result[longer.size() - shorter.size() + i];
        if (size == 1 || (size == TensorShape::UNKNOWN_SIZE && shorter[i] != 1))
            size = shorter[i];
    }
    return result;
}

/// The shape of a constant `Array`, which its type does not tell. Null if the arrays in it have different sizes, or if one is empty.
std::optional<Sizes> tryGetSizesOfConstant(const IColumn & column)
{
    Sizes sizes;
    const auto * column_const = typeid_cast<const ColumnConst *>(&column);
    const IColumn * data = column_const ? &column_const->getDataColumn() : &column;
    size_t num_values = 1;
    while (true)
    {
        if (data->size() < num_values)
            return {};
        if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(data))
        {
            sizes.push_back(fixed_array->getArraySize());
            data = &fixed_array->getData();
        }
        else if (const auto * array = typeid_cast<const ColumnArray *>(data))
        {
            const auto & offsets = array->getOffsets();
            const size_t size = offsets[0];
            for (size_t i = 1; i < num_values; ++i)
                if (offsets[i] != (i + 1) * size)
                    return {};
            sizes.push_back(size);
            data = &array->getData();
        }
        else
            return sizes;
        if (sizes.back() == 0)
            return {};
        num_values *= sizes.back();
    }
}

/// The shape of the value of a node, and the type of its elements in a graph. A number has no dimensions. Null if it is not known.
using GetShape = std::function<std::optional<TensorShape>(const Node *)>;

/// `arrayFold` that has become a loop.
struct TensorLoopFunction
{
    TensorOperations operations;
    TensorLoop loop;
    /// The captured values, the arrays, and the initial accumulator.
    NodeRawConstPtrs operands;
    size_t num_arrays = 0;
};

/// The number of the element, from 0, that `tupleElement` or `getSubcolumn` returns.
std::optional<size_t> tryGetTupleElement(const Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column || node.children.size() != 2
        || (node.function_base->getName() != "tupleElement" && node.function_base->getName() != "getSubcolumn"))
        return {};
    const auto * tuple = typeid_cast<const DataTypeTuple *>(node.children.at(0)->result_type.get());
    const auto * index = node.children.at(1)->getWithoutAlias();
    if (!tuple || !index->column)
        return {};
    /// A constant without rows, as in a header, still has its value.
    const auto * column_const = typeid_cast<const ColumnConst *>(index->column.get());
    const IColumn & column = column_const ? column_const->getDataColumn() : *index->column;
    if (column.empty())
        return {};
    if (isString(index->result_type))
        return tuple->tryGetPositionByName(column.getDataAt(0));
    if (!isUInt8(index->result_type) && !isUInt16(index->result_type) && !isUInt32(index->result_type) && !isUInt64(index->result_type))
        return {};
    const UInt64 number = column.getUInt(0);
    if (number == 0 || number > tuple->getElements().size())
        return {};
    return number - 1;
}

/// The norms and distances of `Array` are faster than a graph for shorter vectors, because Tensor Engine calls each operation for every row.
constexpr size_t min_size_of_vectors_for_graph = 256;

/// Lists of more combinations are left to the functions.
constexpr size_t max_positions = 1 << 16;

/// Longer loops are left to `arrayFold`.
constexpr size_t max_operations_of_fold = 1000;

/** Translates `arrayMap` and `arrayFold` of tensors.
  *
  * `arrayFold` of constant arrays is a loop with a known number of steps, so the expression of the lambda function is repeated for each of
  * them. The accumulator is a tensor, and the elements of the arrays are constant numbers or tensors, for example, the weights of a layer.
  *
  * If the accumulator is a tuple, `arrayFold` becomes a loop of Tensor Engine, see `tryTranslateLoop`. Only then a tensor can also have
  * dimensions that are an `Array`, whose sizes are not known.
  *
  * For `arrayMap`, the expression of the lambda function is computed for whole tensors instead of single elements.
  * A lambda argument becomes a tensor with one more dimension at the front. Broadcasting aligns the last dimensions,
  * so an operation must not combine it with a value that has more dimensions than the argument, for example, a number with a vector.
  */
class LambdaTranslator
{
public:
    static std::optional<TensorFunction> tryTranslateFold(const Node & node, const GetShape & get_shape)
    {
        if (!isTensorType(node.result_type))
            return {};
        const auto lambda = tryGetLambda(node.children.at(0), nullptr);
        if (!lambda)
            return {};

        LambdaTranslator translator(getElementType(node.result_type), &get_shape);
        auto & function = translator.function;
        translator.addCapturedOperands(*lambda);
        const Value accumulator{.number = function.operands.size(), .is_mapped = false, .sizes = getSizes(node.result_type)};
        function.operands.push_back(node.children.back());
        const auto result = translator.translateFold(node, *lambda, accumulator, nullptr);
        if (!result || function.operations.empty() || result->number + 1 != function.operands.size() + function.operations.size())
            return {};
        function.is_loop = true;
        function.shape = *tryGetTensorShape(node.result_type);
        return function;
    }

    /// The functions that compute something of an array, or of the results of a lambda function.
    static bool isReduction(std::string_view name) { return name == "arraySum" || name == "arrayAvg" || name == "arrayDifference"; }

    /// `arrayMap`, or a reduction with a lambda function.
    static std::optional<TensorFunction> tryTranslateMap(const Node & node, const GetShape & get_shape)
    {
        const String & name = node.function_base->getName();
        const bool is_reduction = isReduction(name);
        std::optional<TensorShape> first;
        VectorWithMemoryTracking<Sizes> arrays_sizes;
        for (size_t i = 1; i < node.children.size(); ++i)
        {
            const auto shape = get_shape(node.children[i]);
            /// Different sizes are an error, which the function reports.
            if (!shape || shape->sizes.empty() || (first && first->sizes[0] != shape->sizes[0]))
                return {};
            if (!first)
                first = shape;
            else if (!mergeElementType(first->element_type, shape->element_type))
                return {};
            arrays_sizes.push_back(shape->sizes);
        }
        /// A `FixedArray` has the type of the elements in the graph.
        if (!first || first->element_type == any_element_type
            || (isTensorType(node.result_type) && getElementType(node.result_type) != first->element_type))
            return {};
        const auto lambda = tryGetLambda(node.children.at(0), nullptr);
        if (!lambda)
            return {};

        LambdaTranslator translator(first->element_type, &get_shape);
        if (!translator.isIntermediateType(node.result_type))
            return {};
        translator.addCapturedOperands(*lambda);
        Values arrays;
        for (size_t i = 1; i < node.children.size(); ++i)
        {
            arrays.push_back({.number = translator.function.operands.size(), .is_mapped = true, .sizes = arrays_sizes[i - 1]});
            translator.function.operands.push_back(node.children[i]);
        }
        auto result = translator.translateLambda(*lambda, arrays, /*is_map=*/ true);
        if (result && is_reduction)
            result = translator.addReduction(name, *result);

        /// Without operations, the function returns its argument. The result of the last operation is the result of the function.
        auto & function = translator.function;
        if (!result || function.operations.empty() || result->number + 1 != function.operands.size() + function.operations.size())
            return {};
        function.shape = {.element_type = first->element_type, .sizes = result->sizes};
        return function;
    }

    /// Constant arrays have any type. False if the types are different.
    static bool mergeElementType(TypeIndex & type, TypeIndex other)
    {
        if (type == any_element_type)
            type = other;
        return other == any_element_type || type == other;
    }

    static bool isDistance(std::string_view name)
    {
        return name == "L2Norm" || name == "L2SquaredNorm" || name == "L2Normalize" || name == "L2Distance" || name == "L2SquaredDistance"
            || name == "cosineDistance" || name == "dotProduct" || name == "arrayDotProduct";
    }

    enum class ArgumentKind : uint8_t
    {
        /// A tensor or a number in the graph.
        Value,
        /// Only the shape of the array is used.
        Shape,
        /// A number that has to be constant, for example, a position, because the shape of the result depends on it.
        Constant,
    };

    /// The kinds of the arguments of the functions that `addCall` translates. Empty for other functions.
    static VectorWithMemoryTracking<ArgumentKind> getArgumentKinds(const Node & node)
    {
        using enum ArgumentKind;
        using Kinds = VectorWithMemoryTracking<ArgumentKind>;
        const String & name = node.function_base->getName();
        const size_t num_arguments = node.children.size();
        if (isDistance(name) || name == "arrayConcat")
            return Kinds(num_arguments, Value);

        static const UnorderedMapWithMemoryTracking<std::string_view, Kinds> functions
        {
            {"arrayAvg", {Value}},
            {"arrayBottomK", {Constant, Value}},
            {"arrayCombinations", {Value, Constant}},
            {"arrayDifference", {Value}},
            {"arrayElement", {Value, Constant}},
            {"arrayEnumerate", {Shape}},
            {"arrayFlatten", {Value}},
            {"arrayFlattenedLength", {Shape}},
            {"arrayPartialPermutations", {Value, Constant}},
            {"arrayPermutations", {Value}},
            {"arrayPopBack", {Value}},
            {"arrayPopFront", {Value}},
            {"arrayPushBack", {Value, Value}},
            {"arrayPushFront", {Value, Value}},
            {"arrayRemoveAt", {Value, Constant}},
            {"arrayResize", {Value, Constant, Value}},
            {"arrayReverse", {Value}},
            {"arrayRotateLeft", {Value, Constant}},
            {"arrayRotateRight", {Value, Constant}},
            {"arrayShiftLeft", {Value, Constant, Value}},
            {"arrayShiftRight", {Value, Constant, Value}},
            {"arrayShingles", {Value, Constant}},
            {"arraySlice", {Value, Constant, Constant}},
            {"arrayTopK", {Constant, Value}},
            {"arrayTranspose", {Value}},
            {"arrayWithConstant", {Constant, Value}},
            {"length", {Shape}},
            {"replicate", {Value, Shape}},
        };
        static const UnorderedSetWithMemoryTracking<std::string_view> functions_with_optional_argument{
            "arrayResize", "arrayShiftLeft", "arrayShiftRight", "arraySlice"};

        const auto it = functions.find(name);
        if (it == functions.end())
            return {};
        auto kinds = it->second;
        if (kinds.size() == num_arguments + 1 && functions_with_optional_argument.contains(name))
            kinds.pop_back();
        /// For example, a lambda function, which these functions can also have.
        return kinds.size() == num_arguments ? kinds : Kinds{};
    }

    static bool isTranslatedCall(const Node & node) { return !getArgumentKinds(node).empty(); }

    static std::optional<TensorFunction> tryTranslateCall(const Node & node, const GetShape & get_shape)
    {
        /// The number would be the only result of the graph, or an operand that is faster to compute without it.
        const String & name = node.function_base->getName();
        if (name == "length" || name == "arrayFlattenedLength")
            return {};

        const auto kinds = getArgumentKinds(node);
        TypeIndex element_type = any_element_type;
        TensorFunction function;
        Values arguments;
        for (size_t i = 0; i < kinds.size(); ++i)
        {
            auto & argument = arguments.emplace_back();
            if (kinds[i] == ArgumentKind::Constant)
                continue;
            auto shape = get_shape(node.children[i]);
            if (!shape || (!shape->sizes.empty() && !mergeElementType(element_type, shape->element_type)))
                return {};
            argument.sizes = std::move(shape->sizes);
            if (kinds[i] == ArgumentKind::Value)
            {
                argument.number = function.operands.size();
                function.operands.push_back(node.children[i]);
            }
        }
        /// For example, `arrayWithConstant`.
        if (element_type == any_element_type)
            element_type = getElementType(node.result_type);
        if (!TensorLayout::isSupportedElementType(element_type))
            return {};

        LambdaTranslator translator(element_type, &get_shape);
        translator.function = std::move(function);
        const auto result = translator.addCall(node, arguments, {});
        auto & translated = translator.function;
        if (!result || translated.operations.empty() || result->number + 1 != translated.operands.size() + translated.operations.size())
            return {};
        translated.shape = {.element_type = element_type, .sizes = result->sizes};
        return translated;
    }

    /** `arrayFold` with a tuple as the accumulator. Its elements are the states: `UInt32`, tensors, and arrays that only grow: every step
      * appends the same number of elements to them. The elements of the arrays that are folded can be used if they are `UInt32`.
      *
      * `if(condition, accumulator, next)`, where the condition depends only on the accumulator, ends the loop: once the condition is true,
      * the accumulator does not change any more.
      *
      * If `result_state` is set, only this element of the result is needed.
      */
    static std::optional<TensorLoopFunction> tryTranslateLoop(const Node & node, std::optional<size_t> result_state)
    {
        const auto * tuple = typeid_cast<const DataTypeTuple *>(node.result_type.get());
        const auto lambda = tuple ? tryGetLambda(node.children.at(0), nullptr) : std::nullopt;
        if (!lambda)
            return {};

        TensorLoop loop;
        loop.result_state = result_state;
        std::optional<TypeIndex> element_type;
        for (const auto & type : tuple->getElements())
        {
            using Kind = TensorLoop::State::Kind;
            auto & state = loop.states.emplace_back();
            state.type = type;
            const auto shape = tryGetTensorShape(type);
            const auto * array = typeid_cast<const DataTypeArray *>(type.get());
            if (WhichDataType(type).isUInt32())
                state.kind = Kind::Number;
            else if (array && WhichDataType(array->getNestedType()).isUInt32())
                state.kind = Kind::Array;
            else if (shape && (isTensorType(type) || (array && std::ranges::count(shape->sizes, TensorShape::UNKNOWN_SIZE) == 1)))
            {
                state.kind = array ? Kind::Array : Kind::Tensor;
                if (element_type && *element_type != shape->element_type)
                    return {};
                element_type = shape->element_type;
            }
            else
                return {};
        }
        if (!element_type)
            return {};
        loop.element_type = *element_type;

        /// A number in the graph is less than the one of the query by an offset, because positions are from 0 there. The offset is known
        /// after the translation of the step, and has to be the same before it. In the query, a state is usually a position from 0 or from 1.
        for (UInt32 offset : {0, 1})
        {
            for (auto & state : loop.states)
                state.offset = offset;
            if (auto result = tryTranslateLoop(node, *lambda, loop))
                return result;
            /// With the offsets that the first step has found.
            if (auto result = tryTranslateLoop(node, *lambda, loop))
                return result;
        }
        return {};
    }

private:
    struct Lambda;

    /// With the assumed offsets of the states. It fails if they are other ones, which are then in `loop`.
    static std::optional<TensorLoopFunction> tryTranslateLoop(const Node & node, const Lambda & lambda, TensorLoop & loop)
    {
        LambdaTranslator translator(loop.element_type);
        translator.loop = &loop;
        loop.until.reset();
        loop.used_arrays.clear();
        translator.addCapturedOperands(lambda);
        TensorLoopFunction result;
        result.num_arrays = node.children.size() - 2;
        auto & operands = translator.function.operands;
        operands.insert(operands.end(), node.children.begin() + 1, node.children.end());

        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            TensorOperation operation;
            operation.state = i;
            loop.states[i].current = translator.addOperation(std::move(operation), false).number;
        }
        const auto next = translator.translateStep(lambda);
        if (!next)
            return {};

        bool is_changed = false;
        bool are_offsets_equal = true;
        for (size_t i = 0; i < loop.states.size(); ++i)
        {
            auto & state = loop.states[i];
            const auto & value = next->at(i);
            state.next = value.number;
            if (!state.isChanged())
            {
                /// For example, a counter. The graph cannot add numbers of `UInt32`.
                if (state.offset != value.offset)
                    return {};
                continue;
            }
            is_changed |= !loop.result_state || *loop.result_state == i;
            if (state.kind == TensorLoop::State::Kind::Array)
            {
                if (value.grown_state != i)
                    return {};
                state.appended = value.appended;
            }
            else if (value.grown_state)
                return {};
            if (state.kind == TensorLoop::State::Kind::Number)
                are_offsets_equal &= state.offset == value.offset;
            state.offset = value.offset;
        }
        if (!is_changed || !are_offsets_equal)
            return {};

        result.operands = std::move(operands);
        result.operations = std::move(translator.function.operations);
        result.loop = loop;
        return result;
    }

    struct Value
    {
        size_t number = 0;
        /// Whether it depends on the arguments of the lambda function, so it has the additional dimensions.
        bool is_mapped = false;
        /// If it is set, the value is this state of the loop with the value `appended` after it.
        std::optional<size_t> grown_state = std::nullopt;
        size_t appended = 0;
        /// For numbers of `UInt32`: what has to be added to the value of the graph, modulo 2^32.
        UInt32 offset = 0;
        /// The dimensions in the graph, with the additional ones. None for a number.
        Sizes sizes = {};
    };
    using Values = VectorWithMemoryTracking<Value>;

    struct Constant
    {
        ColumnPtr column;
        DataTypePtr type;
    };

    struct Scope;

    struct Lambda
    {
        const LambdaCapture & capture;
        const ActionsDAG & body;
        /// Either nodes, or constants if the function without other captured values has become a constant.
        NodeRawConstPtrs captured_nodes;
        ColumnsWithTypeAndName captured_constants;
        /// The expression with the captured nodes, or nullptr if they are outside of the translated function.
        Scope * scope;
    };

    struct Scope
    {
        UnorderedMapWithMemoryTracking<String, Value> inputs;
        /// A lambda function that does not depend on the arguments of the outer one is captured by it.
        UnorderedMapWithMemoryTracking<String, Lambda> lambdas;
        /// Captured constants of all types, for example, the subscripts of `einsum`.
        UnorderedMapWithMemoryTracking<String, Constant> constants;
        UnorderedMapWithMemoryTracking<const Node *, Value> values;
        /// The name of the accumulator if it is the lambda function of the loop.
        String accumulator = {};
        /// The other arguments of this function, for which the elements of the arrays with these numbers are passed.
        UnorderedMapWithMemoryTracking<String, size_t> elements = {};
        /// Like `inputs` and `values`, for integers.
        UnorderedMapWithMemoryTracking<String, Value> input_numbers = {};
        UnorderedMapWithMemoryTracking<const Node *, Value> numbers = {};
        /// The captured conditions, see `translateCondition`.
        UnorderedMapWithMemoryTracking<String, size_t> conditions = {};
    };

    explicit LambdaTranslator(TypeIndex element_type_, const GetShape * get_shape_ = nullptr) : element_type(element_type_), get_shape(get_shape_) { }

    static std::optional<Lambda> tryGetLambda(const IColumn & constant)
    {
        const auto * column_const = typeid_cast<const ColumnConst *>(&constant);
        const auto * column = typeid_cast<const ColumnFunction *>(column_const ? &column_const->getDataColumn() : &constant);
        const auto * function = column ? typeid_cast<const FunctionExpression *>(column->getFunction().get()) : nullptr;
        if (!function)
            return {};
        return Lambda{function->getCapture(), function->getActionsDAGForSemanticAnalysis(), {}, column->getCapturedColumns(), nullptr};
    }

    static std::optional<Lambda> tryGetLambda(const Node * node, Scope * scope)
    {
        node = node->getWithoutAlias();
        if (node->column)
            return tryGetLambda(*node->column);
        if (node->type == ActionsDAG::ActionType::INPUT && scope)
        {
            const auto it = scope->lambdas.find(node->result_name);
            if (it != scope->lambdas.end())
                return it->second;
            return {};
        }

        const auto * function = typeid_cast<const FunctionCapture *>(node->function_base.get());
        if (!function)
            return {};
        return Lambda{function->getCapture(), function->getActionsDAGForSemanticAnalysis(), node->children, {}, scope};
    }

    /// Other captured values, for example, the name of the type in a cast, are not operands.
    void addCapturedOperands(const Lambda & lambda)
    {
        checkStackSize();

        for (const auto * captured : lambda.captured_nodes)
        {
            std::optional<Sizes> sizes;
            if (get_shape)
            {
                if (const auto shape = (*get_shape)(captured);
                    shape && (shape->sizes.empty() || shape->element_type == element_type || shape->element_type == any_element_type))
                    sizes = shape->sizes;
            }
            else if (isSupportedType(captured->result_type) || (isInt8Tensor(captured->result_type) && captured->column))
                sizes = getSizes(captured->result_type);
            if (sizes)
            {
                if (captured_operands.emplace(captured, Value{.number = function.operands.size(), .is_mapped = false, .sizes = *sizes}).second)
                    function.operands.push_back(captured);
            }
            else if (const auto captured_lambda = tryGetLambda(captured, nullptr))
                addCapturedOperands(*captured_lambda);
        }
    }

    bool isSupportedType(const DataTypePtr & type) const
    {
        if (isTensorType(type) || (loop && tryGetTensorShape(type)))
            return getElementType(type) == element_type;
        return isNativeNumber(type);
    }

    /// The same for a value that the graph computes. Its elements have the type `element_type` there, although functions of `Array` widen
    /// them to `Float64`, and its sizes are known from those of the operands, although an `Array` does not tell them.
    bool isIntermediateType(const DataTypePtr & type) const
    {
        const auto shape = tryGetTensorShape(type);
        return shape ? shape->element_type == element_type || shape->element_type == TypeIndex::Float64 : isNativeNumber(type);
    }

    /// A value of a type that the graph can compute, or an array of other numbers that is constant or follows from a shape.
    bool isTranslatable(const Node * node, const Scope & scope) const
    {
        node = node->getWithoutAlias();
        return isIntermediateType(node->result_type)
            || (!loop && isArrayOfNumbers(node->result_type) && (isFunction(node, "arrayEnumerate") || tryGetConstant(node, &scope)));
    }

    /// A constant matrix, which multiplies `Float32`.
    bool isInt8Tensor(const DataTypePtr & type) const
    {
        return loop && element_type == TypeIndex::Float32 && getElementType(type) == TypeIndex::Int8 && getRank(type) != 0 && !hasUnknownSizes(type);
    }

    static std::optional<Constant> tryGetConstant(const Node * node, const Scope * scope)
    {
        node = node->getWithoutAlias();
        if (node->column)
            return Constant{node->column, node->result_type};
        if (node->type == ActionsDAG::ActionType::INPUT && scope)
            if (const auto it = scope->constants.find(node->result_name); it != scope->constants.end())
                return it->second;
        return {};
    }

    /// The value is in the first row. A constant without rows, as in a header, still has its value.
    static ColumnPtr getConstantData(const ColumnPtr & column)
    {
        const auto * column_const = typeid_cast<const ColumnConst *>(column.get());
        return column_const ? column_const->getDataColumnPtr() : column;
    }

    std::optional<Value> addConstant(const ColumnPtr & column, const DataTypePtr & type)
    {
        const ColumnPtr data = getConstantData(column);
        return data->empty() ? std::nullopt : addConstant(data, 0, type);
    }

    /// The steps of a loop use the same constants.
    std::optional<Value> addConstant(const ColumnPtr & column, size_t index, const DataTypePtr & type)
    {
        const auto key = std::make_pair(column.get(), index);
        if (const auto it = constant_values.find(key); it != constant_values.end())
            return it->second;
        const auto value = addConstantImpl(column, index, type);
        if (value)
            constant_values.emplace(key, *value);
        return value;
    }

    std::optional<Value> addConstantImpl(const ColumnPtr & column, size_t index, const DataTypePtr & type)
    {
        const bool is_int8 = isInt8Tensor(type);
        if (!loop && isArrayOfNumbers(type))
        {
            const ColumnPtr array = column->cut(index, 1);
            const auto sizes = tryGetSizesOfConstant(*array);
            if (!sizes)
                return {};
            const auto tensor_type = makeTensorType({.element_type = element_type, .sizes = *sizes});
            return isTensorType(tensor_type) ? addConstantImpl(castColumn({array, type, ""}, tensor_type), 0, tensor_type) : std::nullopt;
        }
        if (!is_int8 && (!isSupportedType(type) || hasUnknownSizes(type)))
            return {};
        if (is_int8 || isTensorType(type))
        {
            const auto shape = tryGetTensorShape(type);
            TensorOperation operation;
            operation.constant = TensorConstant{
                .column = column, .index = index, .layout = std::make_shared<const TensorLayout>(shape->element_type, shape->sizes)};
            auto value = addOperation(std::move(operation), /*is_mapped=*/ false);
            value.sizes = shape->sizes;
            return value;
        }
        const Float64 number = column->getFloat64(index);
        /// The format of graphs has no such numbers.
        if (!std::isfinite(number) || (element_type == TypeIndex::Float32 && !std::isfinite(static_cast<Float32>(number))))
            return {};
        return addOperation({.name = "scalar", .einsum = nullptr, .operands = {}, .number = number}, /*is_mapped=*/ false);
    }

    Value addOperation(TensorOperation operation, bool is_mapped)
    {
        const size_t number = function.operands.size() + function.operations.size();
        /// In a loop, the same expression is often in several lambda functions, or in several elements of the accumulator.
        if (loop && !operation.constant && !operation.state)
        {
            const auto [it, inserted] = numbers_of_operations.emplace(getTensorOperationKey(operation), number);
            if (!inserted)
                return {.number = it->second, .is_mapped = is_mapped};
        }
        function.operations.push_back(std::move(operation));
        return {.number = number, .is_mapped = is_mapped};
    }

    /// The arrays are constant, so that the number of steps is known.
    /// `scope` is the one of `node`, or nullptr if it is not in another translated function.
    std::optional<Value> translateFold(const Node & node, const Lambda & lambda, Value accumulator, const Scope * scope)
    {
        struct Array
        {
            ColumnPtr elements;
            DataTypePtr type;
        };
        VectorWithMemoryTracking<Array> arrays;
        std::optional<size_t> num_steps;
        for (size_t i = 1; i + 1 < node.children.size(); ++i)
        {
            const auto constant = tryGetConstant(node.children[i], scope);
            if (!constant)
                return {};
            const ColumnPtr data = getConstantData(constant->column);
            const IColumn & column = *data;
            if (column.empty())
                return {};

            size_t size = 0;
            if (const auto * fixed_array = typeid_cast<const ColumnFixedArray *>(&column))
            {
                size = assert_cast<const DataTypeFixedArray &>(*constant->type).getArraySize();
                arrays.push_back({fixed_array->getDataPtr(), assert_cast<const DataTypeFixedArray &>(*constant->type).getNestedType()});
            }
            else if (const auto * array = typeid_cast<const ColumnArray *>(&column))
            {
                size = array->getOffsets()[0];
                arrays.push_back({array->getDataPtr(), assert_cast<const DataTypeArray &>(*constant->type).getNestedType()});
            }
            else
                return {};
            /// Different sizes are an error, which the function reports.
            if (num_steps && *num_steps != size)
                return {};
            num_steps = size;
        }

        for (size_t step = 0; step < num_steps.value_or(0); ++step)
        {
            Values arguments{accumulator};
            for (const auto & array : arrays)
            {
                const auto element = addConstant(array.elements, step, array.type);
                if (!element)
                    return {};
                arguments.push_back(*element);
            }
            const auto result = translateLambda(lambda, arguments, /*is_map=*/ false);
            if (!result || function.operations.size() > max_operations_of_fold)
                return {};
            accumulator = *result;
        }
        return accumulator;
    }

    /// Without the arguments of the lambda function.
    Scope makeScope(const Lambda & lambda)
    {
        Scope scope;
        const auto & captured_names = lambda.capture.captured_names;
        for (size_t i = 0; i < lambda.captured_constants.size(); ++i)
        {
            const auto & constant = lambda.captured_constants[i];
            if (auto captured_lambda = tryGetLambda(*constant.column))
                scope.lambdas.emplace(captured_names.at(i), std::move(*captured_lambda));
            else
            {
                scope.constants.emplace(captured_names.at(i), Constant{constant.column, constant.type});
                if (const auto value = addConstant(constant.column, constant.type))
                    scope.inputs.emplace(captured_names.at(i), *value);
            }
        }
        for (size_t i = 0; i < lambda.captured_nodes.size(); ++i)
        {
            const auto * captured = lambda.captured_nodes[i];
            if (const auto * input = captured->getWithoutAlias(); lambda.scope && input->type == ActionsDAG::ActionType::INPUT)
            {
                if (!lambda.scope->accumulator.empty() && input->result_name == lambda.scope->accumulator)
                {
                    scope.accumulator = captured_names.at(i);
                    continue;
                }
                if (const auto it = lambda.scope->elements.find(input->result_name); it != lambda.scope->elements.end())
                {
                    scope.elements.emplace(captured_names.at(i), it->second);
                    continue;
                }
            }
            if (loop && lambda.scope && WhichDataType(captured->result_type).isUInt8())
            {
                if (const auto condition = translateCondition(*captured->getWithoutAlias(), *lambda.scope))
                {
                    scope.conditions.emplace(captured_names.at(i), *condition);
                    continue;
                }
            }
            if (auto constant = tryGetConstant(captured, lambda.scope))
                scope.constants.emplace(captured_names.at(i), std::move(*constant));
            if (!lambda.scope)
            {
                if (const auto it = captured_operands.find(captured); it != captured_operands.end())
                {
                    scope.inputs.emplace(captured_names.at(i), it->second);
                    continue;
                }
            }
            if (!isIntermediateType(captured->result_type) && !isInt8Tensor(captured->result_type))
            {
                if (lambda.scope && isTranslatable(captured, *lambda.scope))
                {
                    if (const auto value = translate(captured, *lambda.scope))
                        scope.inputs.emplace(captured_names.at(i), *value);
                    continue;
                }
                if ((isNumbers(captured->result_type) || (loop && isArrayOfUInt32(captured->result_type))) && lambda.scope)
                {
                    if (const auto value = translateNumbers(captured, *lambda.scope))
                        scope.input_numbers.emplace(captured_names.at(i), *value);
                    continue;
                }
                if (auto captured_lambda = tryGetLambda(captured, lambda.scope))
                    scope.lambdas.emplace(captured_names.at(i), std::move(*captured_lambda));
                continue;
            }
            if (!lambda.scope)
                continue;
            const auto value = translate(captured, *lambda.scope);
            /// The dimensions of a value that depends on the arguments of the outer function would not be aligned.
            if (value && !value->is_mapped)
                scope.inputs.emplace(captured_names.at(i), *value);
        }
        return scope;
    }

    static const Node * tryGetResult(const Lambda & lambda)
    {
        for (const auto * output : lambda.body.getOutputs())
            if (output->result_name == lambda.capture.return_name)
                return output->getWithoutAlias();
        return nullptr;
    }

    std::optional<Value> translateLambda(const Lambda & lambda, const Values & arguments, bool is_map)
    {
        Scope scope = makeScope(lambda);
        size_t number = 0;
        for (const auto & argument : lambda.capture.lambda_arguments)
            scope.inputs.insert_or_assign(argument.name, arguments.at(number++));

        const auto * output = tryGetResult(lambda);
        const auto result = output ? translate(output, scope) : std::nullopt;
        /// If the result of `arrayMap` does not depend on the arguments, it has to be repeated, which is not supported.
        if (!result || result->is_mapped != is_map || result->grown_state)
            return {};
        if (const TypeIndex type = getElementType(output->result_type); type != element_type && type != TypeIndex::Float64)
            return {};
        return result;
    }

    /// `arrayMap((name, ...) -> expression, [value], ...)[1]` gives names to values.
    /// Unlike an alias, a name does not repeat the expression of the value everywhere it is used.
    struct NamedValues
    {
        Lambda lambda;
        Scope scope;
        const Node * result;
    };

    std::unique_ptr<NamedValues> translateNamedValues(const Node & node, Scope & scope)
    {
        if (!loop || !isFunction(&node, "arrayElement") || tryGetInteger(node.children.at(1), scope) != 1)
            return nullptr;
        const auto * map = node.children.at(0)->getWithoutAlias();
        if (map->column || !isFunction(map, "arrayMap"))
            return nullptr;
        auto lambda = tryGetLambda(map->children.at(0), &scope);
        const auto * output = lambda ? tryGetResult(*lambda) : nullptr;
        if (!output)
            return nullptr;

        Scope result_scope = makeScope(*lambda);
        size_t argument_number = 0;
        for (const auto & argument : lambda->capture.lambda_arguments)
        {
            const auto * array = map->children.at(++argument_number)->getWithoutAlias();
            if (!isFunction(array, "array") || array->children.size() != 1)
                return nullptr;
            const auto * element = array->children[0];
            const bool has_numbers = isNumbers(element->result_type) || isArrayOfUInt32(element->result_type);
            const auto value = has_numbers ? translateNumbers(element, scope) : translate(element, scope);
            if (!value || value->is_mapped)
                return nullptr;
            (has_numbers ? result_scope.input_numbers : result_scope.inputs).insert_or_assign(argument.name, *value);
        }
        return std::make_unique<NamedValues>(std::move(*lambda), std::move(result_scope), output);
    }

    /// The next values of all states.
    std::optional<Values> translateStep(const Lambda & lambda)
    {
        Scope step_scope = makeScope(lambda);
        for (const auto & argument : lambda.capture.lambda_arguments)
            step_scope.inputs.erase(argument.name);
        step_scope.accumulator = lambda.capture.lambda_arguments.front().name;
        size_t argument_number = 0;
        for (const auto & argument : lambda.capture.lambda_arguments)
        {
            if (argument_number > 0 && WhichDataType(argument.type).isUInt32())
                step_scope.elements.emplace(argument.name, argument_number - 1);
            ++argument_number;
        }

        const auto is_accumulator = [&](const Node * node)
        {
            node = node->getWithoutAlias();
            return node->type == ActionsDAG::ActionType::INPUT && node->result_name == step_scope.accumulator;
        };

        const auto * output = tryGetResult(lambda);
        if (!output)
            return {};
        output = skipTupleCast(output);
        if (isFunction(output, "if") && is_accumulator(output->children.at(1)))
        {
            loop->until = translateCondition(*output->children.at(0)->getWithoutAlias(), step_scope);
            if (!loop->until)
                return {};
            output = skipTupleCast(output->children.at(2)->getWithoutAlias());
        }

        /// The scopes refer to each other.
        std::vector<std::unique_ptr<NamedValues>> named_values;
        while (isFunction(output, "arrayElement"))
        {
            auto next = translateNamedValues(*output, named_values.empty() ? step_scope : named_values.back()->scope);
            if (!next)
                return {};
            output = skipTupleCast(next->result);
            named_values.push_back(std::move(next));
        }
        Scope & scope = named_values.empty() ? step_scope : named_values.back()->scope;
        if (!isFunction(output, "tuple"))
            return {};

        Values result;
        for (size_t i = 0; i < loop->states.size(); ++i)
        {
            const auto * element = output->children.at(i);
            const auto & state = loop->states[i];
            const bool has_numbers = state.kind == TensorLoop::State::Kind::Number || isArrayOfUInt32(state.type);
            const auto value = has_numbers ? translateNumbers(element, scope) : translate(element, scope);
            if (!value || value->is_mapped)
                return {};
            /// Its operands have the same dimensions, but a tensor cannot get another shape.
            if (!has_numbers && !isSameShape(element->result_type, state.type))
                return {};
            result.push_back(*value);
        }
        return result;
    }

    static bool isFunction(const Node * node, std::string_view name)
    {
        return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base && node->function_base->getName() == name;
    }

    static bool isCast(const Node * node) { return isFunction(node, "_CAST") || isFunction(node, "CAST"); }

    static bool isArrayOfUInt32(const DataTypePtr & type)
    {
        const auto * array = typeid_cast<const DataTypeArray *>(type.get());
        return array && WhichDataType(array->getNestedType()).isUInt32();
    }

    /// A cast to the type of the accumulator, for example, for the names of the elements. The elements are checked on their own.
    static const Node * skipTupleCast(const Node * node)
    {
        while (isCast(node) && typeid_cast<const DataTypeTuple *>(node->children.at(0)->result_type.get()))
            node = node->children.at(0)->getWithoutAlias();
        return node;
    }

    /// The sizes that are not known are equal to any size.
    static bool isSameShape(const DataTypePtr & lhs, const DataTypePtr & rhs, bool same_type = true)
    {
        const auto a = tryGetTensorShape(lhs);
        const auto b = tryGetTensorShape(rhs);
        return a && b && (!same_type || a->element_type == b->element_type)
            && std::ranges::equal(a->sizes, b->sizes, [](UInt64 x, UInt64 y)
               { return x == y || x == TensorShape::UNKNOWN_SIZE || y == TensorShape::UNKNOWN_SIZE; });
    }

    /// `state.1` or `state.name`
    std::optional<Value> tryGetState(const Node * node, const Scope & scope) const
    {
        node = node->getWithoutAlias();
        if (loop && node->type == ActionsDAG::ActionType::INPUT)
        {
            /// A lambda function captures the whole expression.
            for (const auto * inputs : {&scope.inputs, &scope.input_numbers})
                if (const auto it = inputs->find(node->result_name); it != inputs->end())
                    if (std::ranges::contains(loop->states, it->second.number, &TensorLoop::State::current))
                        return it->second;
            return {};
        }
        const auto index = loop ? tryGetTupleElement(*node) : std::nullopt;
        if (!index)
            return {};
        const auto * tuple = node->children[0]->getWithoutAlias();
        if (tuple->type != ActionsDAG::ActionType::INPUT || scope.accumulator.empty() || tuple->result_name != scope.accumulator)
            return {};
        const auto & state = loop->states.at(*index);
        return Value{.number = state.current, .is_mapped = false, .offset = state.offset};
    }

    /// `UInt32` that depends on the states, or an array to which such numbers are appended.
    std::optional<Value> translateNumbers(const Node * node, Scope & scope)
    {
        checkStackSize();
        node = node->getWithoutAlias();
        if (const auto it = scope.numbers.find(node); it != scope.numbers.end())
            return it->second;
        const auto value = translateNumbersImpl(node, scope);
        if (value)
            scope.numbers.emplace(node, *value);
        return value;
    }

    std::optional<Value> translateNumbersImpl(const Node * node, Scope & scope)
    {
        if (auto state = tryGetState(node, scope))
            return state;
        if (node->type == ActionsDAG::ActionType::INPUT)
        {
            if (const auto it = scope.input_numbers.find(node->result_name); it != scope.input_numbers.end())
                return it->second;
            const auto it = scope.elements.find(node->result_name);
            if (it == scope.elements.end())
                return {};
            loop->used_arrays.insert(it->second);
            return addExpression(fmt::format("(reshape x{} 1)", it->second), {}, {.kind = LoopKind::Element, .number = static_cast<Int64>(it->second)});
        }
        if (node->type != ActionsDAG::ActionType::FUNCTION || node->column)
            return {};
        const String & name = node->function_base->getName();
        if (name == "arrayElement")
        {
            const auto named = translateNamedValues(*node, scope);
            return named ? translateNumbers(named->result, named->scope) : std::nullopt;
        }

        if (isCast(node) || name == "toUInt32" || name == "toUInt64" || name == "toInt64")
        {
            const WhichDataType type(node->result_type);
            if (type.isUInt32() || type.isUInt64() || type.isInt64() || isArrayOfUInt32(node->result_type) || isTensorOfUInt32(node->result_type))
                return translateNumbers(node->children.at(0), scope);
            return {};
        }
        if (name == "if")
            return translateIf(*node, scope);
        if (name == "arrayTopK")
            return translateTopK(*node, scope);
        if (name == "arrayConcat" || name == "arrayPushBack")
            return translateAppend(*node, scope, /*has_numbers=*/ true);
        if (name == "plus" || name == "minus")
        {
            const auto number = translateNumbers(node->children.at(0), scope);
            const auto addend = tryGetInteger(node->children.at(1), scope);
            if (!number || !addend || !isInteger(node->children.at(0)->result_type))
                return {};
            auto result = *number;
            result.offset += static_cast<UInt32>(name == "plus" ? *addend : -*addend);
            return result;
        }
        /// The same for the first smallest element.
        if (name == "arrayMaxIndex" || name == "arrayMinIndex")
        {
            const auto * array = node->children.at(0);
            if (node->children.size() != 1 || getRank(array->result_type) != 1 || !isSupportedType(array->result_type))
                return {};
            auto value = translate(array, scope);
            if (!value || value->is_mapped || value->grown_state)
                return {};
            if (name == "arrayMinIndex")
                value = addElementwise("neg", {*value});
            auto result = addExpression("(top_k_indices $0 1)", {value->number}, {.kind = LoopKind::LargestPosition});
            result.offset = 1;
            return result;
        }
        /// The position of the first largest element, from 1.
        if (name == "indexOf")
        {
            const auto * array = node->children.at(0)->getWithoutAlias();
            const auto * largest = node->children.at(1)->getWithoutAlias();
            if (!isTensorType(array->result_type) || getRank(array->result_type) != 1 || getElementType(array->result_type) != element_type
                || !isFunction(largest, "arrayMax") || largest->children.size() != 1 || largest->children[0]->getWithoutAlias() != array)
                return {};
            const auto value = translate(array, scope);
            if (!value || value->is_mapped)
                return {};
            auto result = addExpression("(top_k_indices $0 1)", {value->number}, {.kind = LoopKind::LargestPosition});
            result.offset = 1;
            return result;
        }
        return {};
    }

    /// `UInt32`, or a `FixedArray` of it.
    static bool isTensorOfUInt32(const DataTypePtr & type)
    {
        const auto * fixed_array = typeid_cast<const DataTypeFixedArray *>(type.get());
        return fixed_array && WhichDataType(fixed_array->getNestedType()).isUInt32();
    }

    bool isNumbers(const DataTypePtr & type) const { return loop && (WhichDataType(type).isUInt32() || isTensorOfUInt32(type)); }

    /// `if(condition, number, number)`, see `translateCondition`.
    std::optional<Value> translateIf(const Node & node, Scope & scope)
    {
        const auto condition = translateCondition(*node.children.at(0)->getWithoutAlias(), scope);
        if (!condition || !WhichDataType(node.result_type).isUInt32())
            return {};

        std::optional<UInt32> offset;
        std::array<std::optional<Value>, 2> branches;
        for (size_t i = 0; i < 2; ++i)
        {
            if (tryGetInteger(node.children.at(i + 1), scope))
                continue;
            branches[i] = translateNumbers(node.children.at(i + 1), scope);
            if (!branches[i] || branches[i]->grown_state || (offset && *offset != branches[i]->offset))
                return {};
            offset = branches[i]->offset;
        }
        for (size_t i = 0; i < 2; ++i)
        {
            if (branches[i])
                continue;
            TensorOperation operation;
            operation.indices.push_back(static_cast<UInt32>(*tryGetInteger(node.children.at(i + 1), scope)) - offset.value_or(0));
            branches[i] = addOperation(std::move(operation), /*is_mapped=*/ false);
        }
        /// The condition is 0 or 1.
        auto result = addExpression(
            "(gather (concat (reshape $1 1) (reshape $0 1) 0) (reshape $2 1) 0)", {branches[0]->number, branches[1]->number, *condition},
            {.kind = LoopKind::Choice});
        result.offset = offset.value_or(0);
        return result;
    }

    /// `arrayTopK((position, x) -> x, k, range(1, n + 1), tensor)`: the positions of the largest elements, from 1.
    std::optional<Value> translateTopK(const Node & node, Scope & scope)
    {
        if (node.children.size() != 4)
            return {};
        const auto * tensor = node.children[3]->getWithoutAlias();
        const auto lambda = tryGetLambda(node.children[0], &scope);
        const auto size = tryGetInteger(node.children[1], scope);
        const auto positions = tryGetConstant(node.children[2], &scope);
        if (!lambda || !size || !positions || !isTensorType(tensor->result_type) || getRank(tensor->result_type) != 1 || !isSupportedType(tensor->result_type))
            return {};
        const size_t num_elements = tryGetTensorLayout(tensor->result_type)->num_elements;
        if (*size <= 0 || static_cast<size_t>(*size) > num_elements)
            return {};

        const auto * key = tryGetResult(*lambda);
        if (!key || key->type != ActionsDAG::ActionType::INPUT || lambda->capture.lambda_arguments.size() != 2
            || key->result_name != lambda->capture.lambda_arguments.back().name)
            return {};

        const auto * type = typeid_cast<const DataTypeArray *>(positions->type.get());
        const ColumnPtr data = type ? getConstantData(positions->column) : nullptr;
        const auto * array = data && !data->empty() ? typeid_cast<const ColumnArray *>(data.get()) : nullptr;
        if (!array || !WhichDataType(type->getNestedType()).isNativeUInt() || array->getOffsets()[0] != num_elements)
            return {};
        for (size_t i = 0; i < num_elements; ++i)
            if (array->getData().getUInt(i) != i + 1)
                return {};

        const auto value = translate(tensor, scope);
        if (!value || value->is_mapped)
            return {};
        auto result = addExpression(fmt::format("(top_k_indices $0 {})", *size), {value->number}, {.kind = LoopKind::LargestPositions, .number = *size});
        result.offset = 1;
        return result;
    }

    /// `arrayMap(i -> tensor[i], numbers)`: the rows with these positions.
    std::optional<Value> translateSelection(const Node & node, Scope & scope)
    {
        const auto shape = tryGetTensorShape(node.result_type);
        const auto lambda = shape && !shape->hasUnknownSizes() ? tryGetLambda(node.children.at(0), &scope) : std::nullopt;
        const auto * body = lambda ? tryGetResult(*lambda) : nullptr;
        if (!body || !isFunction(body, "arrayElement"))
            return {};
        const auto * index = body->children.at(1)->getWithoutAlias();
        if (index->type != ActionsDAG::ActionType::INPUT || index->result_name != lambda->capture.lambda_arguments.front().name)
            return {};
        const auto & type = body->children.at(0)->result_type;
        if ((!isTensorType(type) || !isSupportedType(type)) && !isInt8Tensor(type))
            return {};

        const auto numbers = translateNumbers(node.children.at(1), scope);
        if (!numbers || numbers->offset != 1)
            return {};
        Scope lambda_scope = makeScope(*lambda);
        const auto tensor = translate(body->children.at(0), lambda_scope);
        if (!tensor || tensor->is_mapped)
            return {};
        return addExpression("(gather $0 $1 0)", {tensor->number, numbers->number}, {.kind = LoopKind::Selection});
    }

    static std::optional<Int64> tryGetInteger(const Node * node, const Scope & scope)
    {
        const auto constant = tryGetConstant(node, &scope);
        if (!constant || !isInteger(constant->type) || !isNativeNumber(constant->type))
            return {};
        const ColumnPtr data = getConstantData(constant->column);
        if (data->empty())
            return {};
        const Int64 value = WhichDataType(constant->type).isNativeInt() ? data->getInt(0) : static_cast<Int64>(data->getUInt(0));
        /// Larger numbers would not be equal modulo 2^32.
        if (value < 0 ? value < -static_cast<Int64>(max_integer) : value > static_cast<Int64>(max_integer))
            return {};
        return value;
    }

    /// `has(array, number)`, `number IN (...)` or `number = constant`. The result is not zero if the condition is true.
    std::optional<size_t> translateCondition(const Node & node, Scope & scope)
    {
        if (node.type == ActionsDAG::ActionType::INPUT)
        {
            const auto it = scope.conditions.find(node.result_name);
            return it == scope.conditions.end() ? std::nullopt : std::optional(it->second);
        }

        VectorWithMemoryTracking<UInt64> numbers;
        const Node * number_node = nullptr;
        if (isFunction(&node, "has"))
        {
            const auto constant = tryGetConstant(node.children.at(0), &scope);
            const auto * type = constant ? typeid_cast<const DataTypeArray *>(constant->type.get()) : nullptr;
            const ColumnPtr data = type ? getConstantData(constant->column) : nullptr;
            const auto * array = data && !data->empty() ? typeid_cast<const ColumnArray *>(data.get()) : nullptr;
            if (!array || !WhichDataType(type->getNestedType()).isNativeUInt())
                return {};
            for (size_t i = 0; i < array->getOffsets()[0]; ++i)
                numbers.push_back(array->getData().getUInt(i));
            number_node = node.children.at(1);
        }
        else if (isFunction(&node, "in"))
        {
            const auto constant = tryGetConstant(node.children.at(1), &scope);
            const auto * set = constant ? typeid_cast<const ColumnSet *>(getConstantData(constant->column).get()) : nullptr;
            const auto * elements = set ? typeid_cast<const FutureSetFromTuple *>(set->getData().get()) : nullptr;
            if (!elements)
                return {};
            /// They have the type of the number.
            const Columns columns = elements->getKeyColumns();
            if (columns.size() != 1 || !typeid_cast<const ColumnUInt32 *>(columns[0].get()))
                return {};
            for (size_t i = 0; i < columns[0]->size(); ++i)
                numbers.push_back(columns[0]->getUInt(i));
            number_node = node.children.at(0);
        }
        else if (isFunction(&node, "equals"))
        {
            for (size_t i = 0; i < 2 && !number_node; ++i)
            {
                const auto constant = tryGetInteger(node.children.at(i), scope);
                if (!constant || *constant < 0)
                    continue;
                numbers.push_back(*constant);
                number_node = node.children.at(1 - i);
            }
        }
        if (!number_node)
            return {};

        const auto number = translateNumbers(number_node, scope);
        if (!number || number->grown_state || !WhichDataType(number_node->result_type).isUInt32())
            return {};
        TensorOperation operation;
        for (UInt64 value : numbers)
            if (value <= std::numeric_limits<UInt32>::max())
                operation.indices.push_back(static_cast<UInt32>(value) - number->offset);
        if (operation.indices.empty())
            return {};
        const auto set = addOperation(std::move(operation), /*is_mapped=*/ false);
        return addExpression("(contains $0 (reshape $1 1))", {set.number, number->number}, {.kind = LoopKind::Contains}).number;
    }

    using LoopKind = TensorLoopExpression::Kind;

    Value addExpression(String expression, VectorWithMemoryTracking<size_t> operands, TensorLoopExpression loop_expression)
    {
        TensorOperation operation;
        operation.expression = std::move(expression);
        operation.operands = std::move(operands);
        operation.loop_expression = std::move(loop_expression);
        return addOperation(std::move(operation), /*is_mapped=*/ false);
    }

    /// `arrayConcat(state, tensor)`, `arrayConcat(state, [element])` or `arrayPushBack(state, element)`
    std::optional<Value> translateAppend(const Node & node, Scope & scope, bool has_numbers)
    {
        const auto state = node.children.size() == 2 ? tryGetState(node.children[0], scope) : std::nullopt;
        if (!state)
            return {};
        const size_t state_number
            = std::ranges::find(loop->states, state->number, &TensorLoop::State::current) - loop->states.begin();
        const auto & type = loop->states[state_number].type;
        if (loop->states[state_number].kind != TensorLoop::State::Kind::Array)
            return {};
        const auto & element_data_type = assert_cast<const DataTypeArray &>(*type).getNestedType();

        const auto * appended = node.children[1]->getWithoutAlias();
        const bool is_push = node.function_base->getName() == "arrayPushBack";
        const bool is_element = is_push || (isFunction(appended, "array") && appended->children.size() == 1);
        if (is_element && !is_push)
            appended = appended->children[0]->getWithoutAlias();
        const auto value = has_numbers ? (is_element ? translateNumbers(appended, scope) : std::nullopt)
            : isSupportedType(appended->result_type)     ? translate(appended, scope)
                                                         : std::nullopt;
        if (!value || value->is_mapped || value->grown_state)
            return {};

        Value rows = *value;
        if (has_numbers)
        {
            if (!isInteger(appended->result_type))
                return {};
            rows = addExpression("(reshape $0 1)", {value->number}, {.kind = LoopKind::Rows, .number = 1});
        }
        else if (is_element)
        {
            const auto & shape = isTensorType(element_data_type) ? tryGetTensorLayout(element_data_type)->shape : VectorWithMemoryTracking<UInt64>{};
            if (shape.empty() ? getRank(appended->result_type) != 0 : !isSameShape(appended->result_type, element_data_type))
                return {};
            rows = addExpression(
                fmt::format("(reshape $0 1 {})", fmt::join(shape, " ")), {value->number}, {.kind = LoopKind::Rows, .number = 1, .shape = shape});
        }
        else
        {
            /// Every step appends the same number of elements.
            if (!isTensorType(appended->result_type) || !isSameShape(appended->result_type, type))
                return {};
            /// An operand could not be an output of the graph.
            const auto shape = tryGetTensorLayout(appended->result_type)->shape;
            rows = addExpression(
                fmt::format("(reshape $0 {})", fmt::join(shape, " ")), {value->number},
                {.kind = LoopKind::Rows, .number = static_cast<Int64>(shape[0]), .shape = {shape.begin() + 1, shape.end()}});
        }

        auto result = addExpression("(concat $0 $1 0)", {state->number, rows.number}, {.kind = LoopKind::Append});
        result.grown_state = state_number;
        result.appended = rows.number;
        result.offset = value->offset;
        return result;
    }

    /// `tensor[number]`, where the number is `UInt32` that depends on the states, or `length(state) + 1`.
    std::optional<Value> translateRow(const Node & node, Scope & scope)
    {
        const auto & type = node.children.at(0)->result_type;
        const auto result_shape = tryGetTensorShape(node.result_type);
        if ((!isTensorType(type) || !isSupportedType(type)) && !isInt8Tensor(type))
            return {};
        /// A number is a tensor of the shape `[1]`.
        if (!result_shape && !isSupportedType(node.result_type))
            return {};
        const auto tensor = translate(node.children[0], scope);
        if (!tensor || tensor->is_mapped)
            return {};
        const String shape = result_shape ? fmt::format("{}", fmt::join(result_shape->sizes, " ")) : "1";

        /// The number of elements before the current step.
        const auto * index = node.children.at(1)->getWithoutAlias();
        Int64 begin = -1;
        while (isFunction(index, "plus") || isFunction(index, "minus"))
        {
            const auto addend = tryGetInteger(index->children.at(1), scope);
            if (!addend)
                return {};
            begin += isFunction(index, "plus") ? *addend : -*addend;
            index = index->children.at(0)->getWithoutAlias();
        }
        if (isFunction(index, "length"))
        {
            const auto state = tryGetState(index->children.at(0), scope);
            const bool is_array = state && std::ranges::any_of(loop->states, [&](const auto & other)
                { return other.current == state->number && other.kind == TensorLoop::State::Kind::Array; });
            if (!is_array || begin < 0)
                return {};
            return addExpression(
                fmt::format("(reshape (slice $0 0 (add (size $1 0) {}) 1) {})", begin, shape), {tensor->number, state->number},
                {.kind = LoopKind::RowAtLength, .number = begin});
        }

        const auto number = translateNumbers(node.children[1], scope);
        /// Positions are from 1 in the query, and from 0 in the graph.
        if (!number || number->grown_state || number->offset != 1)
            return {};
        return addExpression(fmt::format("(reshape (gather $0 (reshape $1 1) 0) {})", shape), {tensor->number, number->number}, {.kind = LoopKind::Row});
    }

    std::optional<Value> translate(const Node * node, Scope & scope)
    {
        checkStackSize();

        node = node->getWithoutAlias();
        if (const auto it = scope.values.find(node); it != scope.values.end())
            return it->second;
        auto value = translateImpl(*node, scope);
        if (!value)
            return {};
        if (value->sizes.empty() && !value->is_mapped)
            value->sizes = getSizes(node->result_type);
        scope.values.emplace(node, *value);
        return value;
    }

    std::optional<Value> translateImpl(const Node & node, Scope & scope)
    {
        if (node.column)
            return addConstant(node.column, node.result_type);

        if (node.type == ActionsDAG::ActionType::INPUT)
        {
            const auto it = scope.inputs.find(node.result_name);
            if (it == scope.inputs.end())
                return {};
            return it->second;
        }
        if (node.type != ActionsDAG::ActionType::FUNCTION)
            return {};

        const String & name = node.function_base->getName();
        if (name == "arrayMap" && node.children.size() == 2 && isNumbers(node.children[1]->result_type))
            return translateSelection(node, scope);
        if (name == "arrayMap")
            return translateNestedArrayMap(node, scope);
        if (name == "arrayFold")
            return translateNestedArrayFold(node, scope);
        if (isReduction(name))
            return translateReduction(node, scope);
        if (name == "einsum" || name == "matmul")
            return translateProduct(node, scope);
        if (loop)
        {
            if (name == "tupleElement" || name == "getSubcolumn")
                return isSupportedType(node.result_type) ? tryGetState(&node, scope) : std::nullopt;
            if ((name == "arrayConcat" || name == "arrayPushBack") && isSupportedType(node.result_type))
                if (const auto value = translateAppend(node, scope, /*has_numbers=*/ false))
                    return value;
            if (name == "arrayElement")
            {
                if (const auto named = translateNamedValues(node, scope))
                {
                    const auto value = isSupportedType(named->result->result_type) ? translate(named->result, named->scope) : std::nullopt;
                    return value && !value->is_mapped ? value : std::nullopt;
                }
                if (const auto value = translateRow(node, scope))
                    return value;
            }
        }
        if (isTranslatedCall(node))
            return translateCall(node, scope);

        /// All intermediate values have the type of the elements, so a cast to it does nothing.
        /// Arithmetic with integers is not translated, because it has a different overflow.
        const bool is_cast = name == "_CAST" || name == "CAST" || name == "toFloat32" || name == "toFloat64";
        const TypeIndex result_element_type = getElementType(node.result_type);
        if (result_element_type != element_type && (is_cast || result_element_type != TypeIndex::Float64))
            return {};

        if (is_cast && isInt8Tensor(node.children.at(0)->result_type) && isSameShape(node.children[0]->result_type, node.result_type, /*same_type=*/ false))
        {
            const auto operand = translate(node.children[0], scope);
            return operand ? std::optional(addExpression("(dequantize $0)", {operand->number}, {.kind = LoopKind::Dequantize})) : std::nullopt;
        }

        const bool is_softmax = name == "softmax";
        const std::string_view operation_name = is_softmax ? name : tryGetElementwiseTensorOperation(name);
        if (operation_name.empty() && !is_cast)
            return {};

        TensorOperation operation;
        /// The names in the operations must outlive the nodes.
        operation.name = is_softmax ? std::string_view("softmax") : operation_name;
        Value result{.number = 0, .is_mapped = false};
        bool has_array = false;
        VectorWithMemoryTracking<Sizes> tensors;
        const size_t num_operands = is_cast ? 1 : node.children.size();
        for (size_t i = 0; i < num_operands; ++i)
        {
            const auto & type = node.children[i]->result_type;
            if (!isTranslatable(node.children[i], scope))
                return {};
            const auto operand = translate(node.children[i], scope);
            if (!operand || (operand->is_mapped && getRank(type) != getRank(node.result_type)))
                return {};
            if (is_cast)
            {
                /// It would check the sizes of the arrays.
                if (hasUnknownSizes(type) && !isSameShape(type, node.result_type) && !hasSizes(*operand, node.result_type))
                    return {};
                return operand;
            }
            if (getRank(type) != 0)
            {
                has_array |= hasUnknownSizes(type);
                tensors.push_back(operand->sizes);
            }
            operation.operands.push_back(operand->number);
            result.is_mapped |= operand->is_mapped;
            result.sizes = broadcastSizes(result.sizes, operand->sizes);
        }
        /// Tensor Engine would repeat a dimension of the size 1, while different sizes of an `Array` are an error in the query.
        if (has_array && tensors.size() > 1
            && (std::ranges::contains(tensors[0], TensorShape::UNKNOWN_SIZE)
                || std::ranges::any_of(tensors, [&](const auto & sizes) { return sizes != tensors[0]; })))
            return {};
        result.number = addOperation(std::move(operation), result.is_mapped).number;
        return result;
    }

    /// Whether the last dimensions of the value are the ones of the type, all of which are known.
    static bool hasSizes(const Value & value, const DataTypePtr & type)
    {
        const auto sizes = getSizes(type);
        return !sizes.empty() && sizes.size() <= value.sizes.size() && !std::ranges::contains(sizes, TensorShape::UNKNOWN_SIZE)
            && std::ranges::equal(sizes, value.sizes | std::views::drop(value.sizes.size() - sizes.size()));
    }

    /// The sum over the last dimension.
    std::optional<Value> addSum(const Value & array)
    {
        auto operation = tryGetTensorSum(array.sizes);
        if (!operation)
            return {};
        operation->operands.push_back(array.number);
        auto result = addOperation(std::move(*operation), array.is_mapped);
        result.sizes.assign(array.sizes.begin(), array.sizes.end() - 1);
        return result;
    }

    Value addScalar(Float64 number)
    {
        return addOperation({.name = "scalar", .einsum = nullptr, .operands = {}, .number = number}, /*is_mapped=*/ false);
    }

    /// `name` is one of the elementwise operations. The operands are broadcast.
    Value addElementwise(std::string_view name, const Values & operands)
    {
        TensorOperation operation;
        operation.name = name;
        Value result{.number = 0, .is_mapped = false};
        for (const auto & operand : operands)
        {
            operation.operands.push_back(operand.number);
            result.is_mapped |= operand.is_mapped;
            result.sizes = broadcastSizes(result.sizes, operand.sizes);
        }
        result.number = addOperation(std::move(operation), result.is_mapped).number;
        return result;
    }

    /// The operands are vectors, with the additional dimensions if they are mapped.
    std::optional<Value> addDistance(std::string_view name, const Values & vectors)
    {
        /// Different sizes are an error, which the function reports.
        if (vectors.size() > 1
            && (vectors[0].sizes.back() == TensorShape::UNKNOWN_SIZE || vectors[0].sizes.back() != vectors[1].sizes.back()))
            return {};

        const auto dot_product = [&](const Value & x, const Value & y) { return addSum(addElementwise("mul", {x, y})); };
        if (name == "dotProduct" || name == "arrayDotProduct")
            return dot_product(vectors.at(0), vectors.at(1));
        if (name == "cosineDistance")
        {
            const auto product = dot_product(vectors.at(0), vectors.at(1));
            const auto lhs = dot_product(vectors[0], vectors[0]);
            const auto rhs = dot_product(vectors[1], vectors[1]);
            if (!product || !lhs || !rhs)
                return {};
            const auto similarity = addElementwise("div", {*product, addElementwise("sqrt", {addElementwise("mul", {*lhs, *rhs})})});
            return addElementwise("sub", {addScalar(1), similarity});
        }

        const auto vector = vectors.size() == 1 ? vectors[0] : addElementwise("sub", vectors);
        const auto squared = dot_product(vector, vector);
        if (!squared || name == "L2SquaredNorm" || name == "L2SquaredDistance")
            return squared;
        auto norm = addElementwise("sqrt", {*squared});
        if (name != "L2Normalize")
            return norm;
        /// A number for the vector has to be aligned with its elements. If it is not mapped, it already has a dimension of the size 1.
        if (norm.is_mapped)
        {
            auto sizes = norm.sizes;
            sizes.push_back(1);
            norm = addRearrangement({norm}, std::move(sizes), [&](size_t num_steps_dimensions)
            {
                String dimensions;
                for (size_t i = 0; i < norm.sizes.size() + num_steps_dimensions; ++i)
                    dimensions += fmt::format("(size {}) ", i);
                return fmt::format("(reshape $0 {}1)", dimensions);
            });
        }
        return addElementwise("div", {vector, norm});
    }

    static bool areKnown(const Sizes & sizes) { return !std::ranges::contains(sizes, TensorShape::UNKNOWN_SIZE); }

    /// An operation that does not change the elements. `get_expression` returns it for operands with the given number, 0 or 1, of dimensions
    /// for the steps of a loop before the others. The operands that are not lists of positions either all are mapped, or none is.
    template <typename GetExpression>
    Value addRearrangement(const Values & operands, Sizes sizes, GetExpression && get_expression)
    {
        VectorWithMemoryTracking<size_t> numbers;
        for (const auto & operand : operands)
            numbers.push_back(operand.number);
        auto result = addExpression(
            get_expression(0), std::move(numbers),
            {.kind = LoopKind::Rearrangement, .number = static_cast<Int64>(sizes.size()), .with_steps = get_expression(1)});
        result.is_mapped = operands.at(0).is_mapped;
        result.sizes = std::move(sizes);
        return result;
    }

    /// The dimensions for `reshape`. A number is a tensor of the shape `[1]`.
    static String formatDimensions(const Sizes & sizes, size_t num_steps_dimensions)
    {
        if (sizes.empty())
            return num_steps_dimensions ? "(size 0)" : "1";
        return fmt::format("{}{}", num_steps_dimensions ? "(size 0) " : "", fmt::join(sizes, " "));
    }

    Value addReshape(const Value & value, Sizes sizes)
    {
        const auto get_expression = [&](size_t num_steps_dimensions)
        { return fmt::format("(reshape $0 {})", formatDimensions(sizes, num_steps_dimensions)); };
        return addRearrangement({value}, sizes, get_expression);
    }

    Value addPart(const Value & array, size_t axis, size_t begin, size_t size)
    {
        auto sizes = array.sizes;
        sizes[axis] = size;
        return addRearrangement({array}, std::move(sizes), [&](size_t num_steps_dimensions)
            { return fmt::format("(slice $0 {} {} {})", axis + num_steps_dimensions, begin, size); });
    }

    using Positions = VectorWithMemoryTracking<UInt32>;

    /// The elements with these positions, from 0, along the axis.
    Value addSelection(const Value & array, size_t axis, Positions positions)
    {
        const bool is_part = std::ranges::adjacent_find(positions, [](UInt32 lhs, UInt32 rhs) { return lhs + 1 != rhs; }) == positions.end();
        if (is_part)
            return addPart(array, axis, positions.at(0), positions.size());

        auto sizes = array.sizes;
        sizes[axis] = positions.size();
        TensorOperation operation;
        operation.indices = std::move(positions);
        const auto indices = addOperation(std::move(operation), /*is_mapped=*/ false);
        return addRearrangement({array, indices}, std::move(sizes), [&](size_t num_steps_dimensions)
            { return fmt::format("(gather $0 $1 {})", axis + num_steps_dimensions); });
    }

    /// The operands have the same sizes, except for the one of the axis.
    Value addConcat(const Value & lhs, const Value & rhs, size_t axis)
    {
        auto sizes = lhs.sizes;
        sizes[axis] += rhs.sizes[axis];
        return addRearrangement({lhs, rhs}, std::move(sizes), [&](size_t num_steps_dimensions)
            { return fmt::format("(concat $0 $1 {})", axis + num_steps_dimensions); });
    }

    /// A constant tensor of equal elements.
    std::optional<Value> addFilled(Float64 number, const Sizes & sizes)
    {
        const TensorShape shape{.element_type = element_type, .sizes = sizes};
        if (!areKnown(sizes) || !isTensorType(makeTensorType(shape)))
            return {};
        auto & value = filled_values[std::make_pair(number, sizes)];
        if (value)
            return value;
        auto layout = std::make_shared<const TensorLayout>(element_type, sizes);
        ColumnPtr column = layout->dispatchByElementType([&](auto element) -> ColumnPtr
            { return ColumnVector<decltype(element)>::create(layout->num_elements, static_cast<decltype(element)>(number)); });
        for (UInt64 size : sizes | std::views::reverse)
            column = ColumnFixedArray::create(column, size);
        TensorOperation operation;
        operation.constant = TensorConstant{.column = std::move(column), .index = 0, .layout = std::move(layout)};
        value = addOperation(std::move(operation), /*is_mapped=*/ false);
        value->sizes = sizes;
        return value;
    }

    /// The value repeated along the dimensions that it does not have or that have the size 1 in it.
    std::optional<Value> addRepeated(const Value & value, const Sizes & sizes)
    {
        const auto ones = addFilled(1, sizes);
        return ones ? std::optional(addElementwise("mul", {*ones, value})) : std::nullopt;
    }

    /// `size` elements along the axis, each of which is `element`. The other sizes are those of `array`.
    std::optional<Value> addElements(const Value & array, size_t axis, Value element, size_t size)
    {
        const Sizes element_sizes(array.sizes.begin() + axis + 1, array.sizes.end());
        const size_t num_outer = element.is_mapped ? axis : 0;
        if (!areKnown(element.sizes) || element.sizes.size() != num_outer + element_sizes.size()
            || !std::ranges::equal(element.sizes | std::views::drop(num_outer), element_sizes))
            return {};
        Sizes sizes = array.sizes;
        if (element.is_mapped)
        {
            sizes = element.sizes;
            sizes.insert(sizes.begin() + axis, 1);
            element = addReshape(element, sizes);
        }
        sizes[axis] = size;
        return addRepeated(element, sizes);
    }

    /// The values one after another along the first dimension of the arrays, which have `rank` dimensions without the additional ones.
    std::optional<Value> addConcat(Values values, size_t rank)
    {
        Sizes outer_sizes;
        bool is_mapped = false;
        for (const auto & value : values)
        {
            if (value.sizes.size() < rank || !areKnown(value.sizes))
                return {};
            if (!value.is_mapped)
                continue;
            is_mapped = true;
            outer_sizes.assign(value.sizes.begin(), value.sizes.end() - rank);
        }
        for (auto & value : values)
        {
            const auto inner_sizes = value.sizes | std::views::drop(value.sizes.size() - rank);
            const auto first_sizes = values[0].sizes | std::views::drop(values[0].sizes.size() - rank);
            /// The result would have arrays of different sizes.
            if (!std::ranges::equal(inner_sizes | std::views::drop(1), first_sizes | std::views::drop(1)))
                return {};
            if (value.is_mapped != is_mapped)
            {
                auto sizes = outer_sizes;
                sizes.insert(sizes.end(), inner_sizes.begin(), inner_sizes.end());
                const auto repeated = addRepeated(value, sizes);
                if (!repeated)
                    return {};
                value = *repeated;
                value.is_mapped = true;
            }
        }
        Value result = values.at(0);
        for (const auto & value : values | std::views::drop(1))
            result = addConcat(result, value, outer_sizes.size());
        return result;
    }

    /// The array with `size` elements added at the beginning or at the end. They are 0 if there is no `element`.
    std::optional<Value> addPadding(const Value & array, size_t rank, const Value * element, size_t size, bool at_end)
    {
        /// The default value of an array is an empty one.
        if (!element && rank != 1)
            return {};
        const auto padding = addElements(array, array.sizes.size() - rank, element ? *element : addScalar(0), size);
        if (!padding)
            return {};
        return at_end ? addConcat({array, *padding}, rank) : addConcat({*padding, array}, rank);
    }

    /// `arraySlice(array, offset[, length])`
    std::optional<Value> addSlice(const Value & array, size_t axis, Int64 offset, std::optional<Int64> length)
    {
        /// Negative numbers count from the end. What is outside of the array is ignored.
        const Int64 size = array.sizes[axis];
        if (offset == 0)
            return {};
        Int64 begin = offset > 0 ? offset - 1 : size + offset;
        Int64 end = size;
        if (length)
            end = *length >= 0 ? begin + *length : size + *length;
        begin = std::max<Int64>(begin, 0);
        end = std::min(end, size);
        /// There are no empty tensors.
        if (begin >= end)
            return {};
        return addPart(array, axis, begin, end - begin);
    }

    /// The positions of the elements of all shingles, combinations or permutations, one after another. Empty if there are none or too many.
    static Positions getPositionsOfLists(std::string_view name, size_t size, size_t list_size)
    {
        Positions result;
        if (list_size == 0 || list_size > size)
            return result;
        if (name == "arrayShingles")
        {
            if ((size - list_size + 1) * list_size > max_positions)
                return result;
            for (size_t i = 0; i + list_size <= size; ++i)
                for (size_t j = 0; j < list_size; ++j)
                    result.push_back(static_cast<UInt32>(i + j));
            return result;
        }

        /// In lexicographical order. A position is greater than the previous one for combinations, and not equal to others for permutations.
        const bool is_combination = name == "arrayCombinations";
        Positions list;
        size_t next = 0;
        while (true)
        {
            while (next < size && !is_combination && std::ranges::contains(list, next))
                ++next;
            if (next < size)
            {
                list.push_back(static_cast<UInt32>(next));
                next = is_combination ? next + 1 : 0;
                if (list.size() < list_size)
                    continue;
                if (result.size() + list_size > max_positions)
                    return {};
                result.insert(result.end(), list.begin(), list.end());
            }
            if (list.empty())
                return result;
            next = list.back() + 1;
            list.pop_back();
        }
    }

    /// The result for the value of `array`, whose last dimension has the numbers.
    std::optional<Value> addReduction(std::string_view name, const Value & array)
    {
        if (name == "arraySum")
            return addSum(array);
        const UInt64 size = array.sizes.back();
        if (size == TensorShape::UNKNOWN_SIZE)
            return {};
        if (name == "arrayAvg")
        {
            const auto sum = addSum(array);
            return sum ? std::optional(addElementwise("div", {*sum, addScalar(static_cast<Float64>(size))})) : std::nullopt;
        }

        /// `arrayDifference`, whose first element is 0.
        if (size < 2)
            return {};
        const size_t axis = array.sizes.size() - 1;
        const auto difference = addElementwise("sub", {addPart(array, axis, 1, size - 1), addPart(array, axis, 0, size - 1)});
        return addPadding(difference, 1, nullptr, 1, /*at_end=*/ false);
    }

    /// See `getArgumentKinds`. For `ArgumentKind::Shape`, only the sizes of the argument are set, and nothing for constants.
    std::optional<Value> addCall(const Node & node, const Values & arguments, const Scope & scope)
    {
        const String & name = node.function_base->getName();
        if (!isIntermediateType(node.result_type) && name != "arrayEnumerate")
            return {};
        if (isDistance(name))
            return std::ranges::all_of(node.children, [](const auto * child) { return getRank(child->result_type) == 1; })
                ? addDistance(name, arguments) : std::nullopt;

        const auto get_rank = [&](size_t i) { return getRank(node.children[i]->result_type); };
        if (name == "arrayWithConstant" || name == "replicate")
        {
            const bool is_replicate = name == "replicate";
            const auto & element = arguments[is_replicate ? 0 : 1];
            const auto size = is_replicate ? std::optional<Int64>(arguments[1].sizes.at(arguments[1].sizes.size() - get_rank(1)))
                                           : tryGetInteger(node.children[0], scope);
            if (get_rank(is_replicate ? 0 : 1) != 0 || !size || *size <= 0)
                return {};
            auto sizes = element.sizes;
            sizes.push_back(*size);
            return addElements({.number = 0, .is_mapped = element.is_mapped, .sizes = sizes}, sizes.size() - 1, element, *size);
        }

        const size_t array_number = name == "arrayTopK" || name == "arrayBottomK" ? 1 : 0;
        const auto & array = arguments[array_number];
        const size_t rank = get_rank(array_number);
        if (rank == 0 || array.sizes.size() < rank)
            return {};
        const size_t axis = array.sizes.size() - rank;
        const UInt64 size = array.sizes[axis];
        const Sizes outer_sizes(array.sizes.begin(), array.sizes.begin() + axis);
        const Sizes element_sizes(array.sizes.begin() + axis + 1, array.sizes.end());
        const auto with_sizes = [&](const Sizes & inner)
        {
            Sizes sizes = outer_sizes;
            sizes.insert(sizes.end(), inner.begin(), inner.end());
            return sizes;
        };

        /// The next functions do not need the other sizes.
        if (size == TensorShape::UNKNOWN_SIZE)
            return {};
        std::optional<Int64> number;
        if (node.children.size() > 1 && name != "arrayPushBack" && name != "arrayPushFront" && name != "arrayConcat")
        {
            number = tryGetInteger(node.children[1 - array_number], scope);
            if (!number)
                return {};
        }
        if (name == "length")
            return addScalar(static_cast<Float64>(size));
        if (name == "arraySlice")
        {
            const auto length = node.children.size() > 2 ? tryGetInteger(node.children[2], scope) : std::nullopt;
            return node.children.size() > 2 && !length ? std::nullopt : addSlice(array, axis, *number, length);
        }
        if (name == "arrayPopBack")
            return size > 1 ? std::optional(addPart(array, axis, 0, size - 1)) : std::nullopt;
        if (name == "arrayPopFront")
            return size > 1 ? std::optional(addPart(array, axis, 1, size - 1)) : std::nullopt;

        if (!areKnown(array.sizes))
            return {};
        if (name == "arrayFlattenedLength")
        {
            Float64 num_elements = static_cast<Float64>(size);
            for (UInt64 other_size : element_sizes)
                num_elements *= static_cast<Float64>(other_size);
            return addScalar(num_elements);
        }
        if (name == "arrayEnumerate")
        {
            auto data = ColumnFloat64::create();
            for (size_t i = 1; i <= size; ++i)
                data->insertValue(static_cast<Float64>(i));
            const auto type = makeTensorType({.element_type = TypeIndex::Float64, .sizes = {size}});
            const auto tensor_type = makeTensorType({.element_type = element_type, .sizes = {size}});
            return addConstant(castColumn({ColumnFixedArray::create(ColumnPtr(std::move(data)), size), type, ""}, tensor_type), 0, tensor_type);
        }
        if (name == "arrayAvg" || name == "arrayDifference")
            return addReduction(name, array);
        if (name == "arrayConcat")
            return addConcat(arguments, rank);
        if (name == "arrayPushBack" || name == "arrayPushFront")
            return addPadding(array, rank, &arguments[1], 1, /*at_end=*/ name == "arrayPushBack");

        if (name == "arrayElement")
        {
            const Int64 position = *number > 0 ? *number - 1 : static_cast<Int64>(size) + *number;
            if (*number == 0 || position < 0 || position >= static_cast<Int64>(size))
                return {};
            return addRearrangement({array}, with_sizes(element_sizes), [&](size_t num_steps_dimensions)
            {
                return fmt::format(
                    "(reshape (slice $0 {} {} 1) {})", axis + num_steps_dimensions, position,
                    formatDimensions(with_sizes(element_sizes), num_steps_dimensions));
            });
        }
        if (name == "arrayTopK" || name == "arrayBottomK")
        {
            if (rank != 1 || *number <= 0)
                return {};
            const size_t result_size = std::min<UInt64>(*number, size);
            const bool is_bottom = name == "arrayBottomK";
            const auto result = addRearrangement(
                {is_bottom ? addElementwise("neg", {array}) : array}, with_sizes({result_size}),
                [&](size_t) { return fmt::format("(top_k_values $0 {})", result_size); });
            return is_bottom ? addElementwise("neg", {result}) : result;
        }
        if (name == "arrayTranspose")
        {
            if (rank < 2)
                return {};
            auto sizes = array.sizes;
            std::swap(sizes[axis], sizes[axis + 1]);
            return addRearrangement({array}, sizes, [&](size_t num_steps_dimensions)
            {
                VectorWithMemoryTracking<size_t> permutation;
                for (size_t i = 0; i < sizes.size() + num_steps_dimensions; ++i)
                    permutation.push_back(i);
                std::swap(permutation[axis + num_steps_dimensions], permutation[axis + num_steps_dimensions + 1]);
                return fmt::format("(transpose $0 {})", fmt::join(permutation, " "));
            });
        }
        if (name == "arrayFlatten")
        {
            UInt64 num_elements = size;
            for (UInt64 other_size : element_sizes)
                num_elements *= other_size;
            return addReshape(array, with_sizes({num_elements}));
        }

        if (name == "arrayResize")
        {
            const auto * element = node.children.size() > 2 ? &arguments[2] : nullptr;
            const UInt64 result_size = std::abs(*number);
            const bool at_end = *number > 0;
            if (result_size == 0)
                return {};
            if (result_size <= size)
                return addPart(array, axis, at_end ? 0 : size - result_size, result_size);
            return addPadding(array, rank, element, result_size - size, at_end);
        }
        if (name == "arrayShiftLeft" || name == "arrayShiftRight")
        {
            const auto * element = node.children.size() > 2 ? &arguments[2] : nullptr;
            const UInt64 shift = std::abs(*number);
            const bool is_left = (name == "arrayShiftLeft") == (*number >= 0);
            if (shift >= size)
                return {};
            const auto part = addPart(array, axis, is_left ? shift : 0, size - shift);
            return shift == 0 ? part : addPadding(part, rank, element, shift, /*at_end=*/ is_left);
        }

        Positions positions;
        if (name == "arrayReverse")
        {
            for (size_t i = size; i > 0; --i)
                positions.push_back(static_cast<UInt32>(i - 1));
            return addSelection(array, axis, std::move(positions));
        }
        if (name == "arrayRotateLeft" || name == "arrayRotateRight")
        {
            const UInt64 shift = std::abs(*number) % size;
            const bool is_left = (name == "arrayRotateLeft") == (*number >= 0);
            for (size_t i = 0; i < size; ++i)
                positions.push_back(static_cast<UInt32>((i + (is_left ? shift : size - shift)) % size));
            return addSelection(array, axis, std::move(positions));
        }
        if (name == "arrayRemoveAt")
        {
            const Int64 removed = *number > 0 ? *number - 1 : static_cast<Int64>(size) + *number;
            /// The function reports an error for 0, and does nothing for other positions outside of the array.
            if (*number == 0)
                return {};
            for (size_t i = 0; i < size; ++i)
                if (static_cast<Int64>(i) != removed)
                    positions.push_back(static_cast<UInt32>(i));
            return positions.empty() ? std::nullopt : std::optional(addSelection(array, axis, std::move(positions)));
        }

        /// `arrayShingles`, `arrayCombinations`, `arrayPermutations` and `arrayPartialPermutations`
        if (number && *number <= 0)
            return {};
        const UInt64 list_size = number ? *number : size;
        positions = getPositionsOfLists(name, size, list_size);
        if (positions.empty())
            return {};
        Sizes sizes{positions.size() / list_size, list_size};
        sizes.insert(sizes.end(), element_sizes.begin(), element_sizes.end());
        sizes = with_sizes(sizes);
        if (!isTensorType(makeTensorType({.element_type = element_type, .sizes = sizes})))
            return {};
        return addReshape(addSelection(array, axis, std::move(positions)), std::move(sizes));
    }

    std::optional<Value> translateCall(const Node & node, Scope & scope)
    {
        const auto kinds = getArgumentKinds(node);
        Values arguments;
        for (size_t i = 0; i < kinds.size(); ++i)
        {
            auto & argument = arguments.emplace_back();
            if (kinds[i] == ArgumentKind::Constant)
                continue;
            const auto value = isTranslatable(node.children[i], scope) ? translate(node.children[i], scope) : std::nullopt;
            if (!value || value->grown_state)
                return {};
            argument = *value;
        }
        return addCall(node, arguments, scope);
    }

    /// `arraySum(array)` or `arraySum(lambda, array, ...)`, and the other functions of `isReduction`
    std::optional<Value> translateReduction(const Node & node, Scope & scope)
    {
        const String & name = node.function_base->getName();
        if (node.children.size() > 1)
        {
            const auto lambda = tryGetLambda(node.children[0], &scope);
            const auto array = lambda ? translateLambdaOfArrays(node, *lambda, scope) : std::nullopt;
            return array ? addReduction(name, *array) : std::nullopt;
        }
        if (getRank(node.children.at(0)->result_type) != 1 || !isIntermediateType(node.children[0]->result_type))
            return {};
        const auto array = translate(node.children[0], scope);
        return array ? addReduction(name, *array) : std::nullopt;
    }

    /// For example, `arrayMap(row -> arrayMap(x -> exp(x), row), matrix)`.
    /// If one array has the additional dimensions of the outer function, the others are repeated along them.
    std::optional<Value> translateNestedArrayMap(const Node & node, Scope & scope)
    {
        const auto lambda = getRank(node.result_type) != 0 && isIntermediateType(node.result_type) ? tryGetLambda(node.children.at(0), &scope) : std::nullopt;
        return lambda ? translateLambdaOfArrays(node, *lambda, scope) : std::nullopt;
    }

    /// The array of the results of the lambda function, the first argument of `node`, for the elements of the arrays, the other arguments.
    std::optional<Value> translateLambdaOfArrays(const Node & node, const Lambda & lambda, Scope & scope)
    {
        Values arrays;
        std::optional<UInt64> first_size;
        bool is_mapped = false;
        /// The additional dimensions of the outer function.
        Sizes outer_sizes;
        for (size_t i = 1; i < node.children.size(); ++i)
        {
            const auto & type = node.children[i]->result_type;
            const auto value = getRank(type) != 0 && isTranslatable(node.children[i], scope) ? translate(node.children[i], scope) : std::nullopt;
            if (!value)
                return {};
            if (value->is_mapped)
            {
                is_mapped = true;
                outer_sizes.assign(value->sizes.begin(), value->sizes.end() - getRank(type));
            }
            /// Different sizes are an error, which the function reports.
            const UInt64 size = value->sizes.at(value->sizes.size() - getRank(type));
            if (node.children.size() > 2
                && (std::ranges::contains(value->sizes, TensorShape::UNKNOWN_SIZE) || (first_size && *first_size != size)))
                return {};
            first_size = size;
            arrays.push_back(*value);
        }
        for (auto & array : arrays)
        {
            if (is_mapped && !array.is_mapped)
            {
                auto sizes = outer_sizes;
                sizes.insert(sizes.end(), array.sizes.begin(), array.sizes.end());
                const auto repeated = addRepeated(array, sizes);
                if (!repeated)
                    return {};
                array = *repeated;
            }
            array.is_mapped = true;
        }
        auto result = translateLambda(lambda, arrays, /*is_map=*/ true);
        if (result)
            result->is_mapped = is_mapped;
        return result;
    }

    std::optional<Value> translateNestedArrayFold(const Node & node, Scope & scope)
    {
        const auto lambda = tryGetLambda(node.children.at(0), &scope);
        if (!lambda || !isSupportedType(node.result_type))
            return {};
        const auto accumulator = translate(node.children.back(), scope);
        if (!accumulator || accumulator->is_mapped)
            return {};
        return translateFold(node, *lambda, *accumulator, &scope);
    }

    /// `einsum` or `matmul` of tensors without additional dimensions.
    std::optional<Value> translateProduct(const Node & node, Scope & scope)
    {
        ColumnsWithTypeAndName arguments;
        for (const auto * child : node.children)
        {
            auto constant = tryGetConstant(child, &scope);
            ColumnPtr column = constant ? constant->column : nullptr;
            if (column && !isColumnConst(*column))
                column = ColumnConst::create(column->cut(0, 1), 1);
            arguments.emplace_back(std::move(column), child->result_type, child->result_name);
        }
        auto operation = getElementType(node.result_type) == element_type
            ? tryGetTensorOperation(node.function_base->getName(), arguments, node.result_type, loop != nullptr) : std::nullopt;
        if (!operation)
            return {};
        for (size_t i = operation->einsum ? 1 : 0; i < node.children.size(); ++i)
        {
            const auto operand = translate(node.children[i], scope);
            if (!operand || operand->is_mapped)
                return {};
            operation->operands.push_back(operand->number);
        }
        return addOperation(std::move(*operation), /*is_mapped=*/ false);
    }

    static constexpr Int64 max_integer = std::numeric_limits<UInt32>::max();

    const TypeIndex element_type;
    /// Null in `tryTranslateLoop`, which goes by the types.
    const GetShape * get_shape;
    TensorFunction function;
    /// Not null in `tryTranslateLoop`.
    TensorLoop * loop = nullptr;
    UnorderedMapWithMemoryTracking<const Node *, Value> captured_operands;
    MapWithMemoryTracking<std::pair<const IColumn *, size_t>, Value> constant_values;
    /// By the number and the sizes.
    MapWithMemoryTracking<std::pair<Float64, Sizes>, std::optional<Value>> filled_values;
    UnorderedMapWithMemoryTracking<String, size_t> numbers_of_operations;
};

bool isCast(const Node & node)
{
    return node.function_base->getName() == "CAST" || node.function_base->getName() == "_CAST";
}

/// A function for which the types do not tell that its result is a tensor, for example, `minus`, which returns an `Array` for `FixedArray`.
std::optional<TensorFunction> tryGetFunctionByShapes(const Node & node, const GetShape & get_shape)
{
    const String & name = node.function_base->getName();
    const bool is_einsum = name == "einsum";
    const bool is_cast = isCast(node);
    const bool is_sum = name == "arraySum";
    const std::string_view elementwise = tryGetElementwiseTensorOperation(name);
    if (!is_einsum && !is_cast && !is_sum && name != "softmax" && elementwise.empty())
        return {};
    if (is_cast ? !isTensorType(node.result_type) : !TensorLayout::isSupportedElementType(getElementType(node.result_type)))
        return {};
    if (!is_einsum && !is_sum && getRank(node.result_type) == 0)
        return {};

    TensorFunction function;
    TypeIndex element_type = any_element_type;
    VectorWithMemoryTracking<TensorShape> shapes;
    std::optional<Sizes> sizes;
    bool has_same_sizes = true;
    ColumnsWithTypeAndName arguments;
    if (is_einsum)
        arguments.emplace_back(node.children.at(0)->column, node.children[0]->result_type, node.children[0]->result_name);
    for (size_t i = is_einsum ? 1 : 0; i < (is_cast ? 1 : node.children.size()); ++i)
    {
        const auto shape = get_shape(node.children[i]);
        if (!shape)
            return {};
        function.operands.push_back(node.children[i]);
        shapes.push_back(*shape);
        if (shape->sizes.empty())
            continue;
        if (!LambdaTranslator::mergeElementType(element_type, shape->element_type))
            return {};
        has_same_sizes &= !sizes || *sizes == shape->sizes;
        sizes = shape->sizes;
    }
    if (element_type == any_element_type)
        return {};
    for (size_t i = 0; i < shapes.size(); ++i)
    {
        if (!shapes[i].sizes.empty())
            shapes[i].element_type = element_type;
        arguments.emplace_back(nullptr, makeTensorType(shapes[i]), function.operands[i]->result_name);
    }

    std::optional<TensorOperation> operation;
    if (is_einsum)
    {
        operation = tryGetTensorOperation(name, arguments, makeTensorType({.element_type = element_type, .sizes = {}}));
        if (!operation)
            return {};
        sizes = Sizes{};
        for (size_t index : getEinsumSpec(*operation).output)
            sizes->push_back(getEinsumSizes(*operation)[index]);
    }
    else if (is_sum)
    {
        operation = sizes->size() == 1 ? tryGetTensorSum(*sizes) : std::nullopt;
        if (!operation)
            return {};
        sizes = Sizes{};
    }
    else if (is_cast)
    {
        /// It does nothing in the graph, so it is only worth one if it is between other functions.
        if (element_type != getElementType(node.result_type) || *sizes != getSizes(node.result_type))
            return {};
        operation.emplace().expression = fmt::format("(reshape $0 {})", fmt::join(*sizes, " "));
        function.is_cast = true;
    }
    else
    {
        /// Different sizes are an error, which the function reports.
        if (!has_same_sizes)
            return {};
        operation.emplace().name = elementwise.empty() ? std::string_view("softmax") : elementwise;
    }
    for (size_t i = 0; i < function.operands.size(); ++i)
        operation->operands.push_back(i);
    function.operations.push_back(std::move(*operation));
    function.shape = {.element_type = element_type, .sizes = std::move(*sizes)};
    return function;
}

std::optional<TensorFunction> tryGetFunction(const Node & node, const GetShape & get_shape)
{
    /// A node with a column is a constant that has already been computed.
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column)
        return {};
    const String name = node.function_base->getName();
    if (name == "arrayMap" || (LambdaTranslator::isReduction(name) && node.children.size() > 1))
        return LambdaTranslator::tryTranslateMap(node, get_shape);
    if (name == "arrayFold")
        return LambdaTranslator::tryTranslateFold(node, get_shape);
    if (LambdaTranslator::isTranslatedCall(node))
        return LambdaTranslator::tryTranslateCall(node, get_shape);

    ColumnsWithTypeAndName arguments;
    for (const auto * child : node.children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);
    auto operation = tryGetTensorOperation(name, arguments, node.result_type);
    if (!operation)
        return tryGetFunctionByShapes(node, get_shape);

    /// The subscripts of `einsum` are a part of the operation.
    TensorFunction function;
    function.operands.assign(node.children.begin() + (operation->einsum ? 1 : 0), node.children.end());
    for (size_t i = 0; i < function.operands.size(); ++i)
        operation->operands.push_back(i);
    function.operations.push_back(std::move(*operation));
    function.shape = {.element_type = getElementType(node.result_type), .sizes = getSizes(node.result_type)};
    return function;
}

/// The functions of tensors among the nodes. Their shapes follow from those of the functions whose results they use.
class TensorFunctions
{
public:
    /// With `only_if_faster`, the functions that are faster on their own are not included.
    explicit TensorFunctions(bool only_if_faster_) : only_if_faster(only_if_faster_) { }

    /// Null if it is not a function of tensors.
    const TensorFunction * get(const Node * node)
    {
        auto it = functions.find(node);
        if (it == functions.end())
        {
            checkStackSize();
            auto function = tryGetFunction(*node, get_shape);
            if (only_if_faster && function && LambdaTranslator::isDistance(node->function_base->getName())
                && getShape(node->children[0])->sizes[0] < min_size_of_vectors_for_graph)
                function.reset();
            it = functions.emplace(node, std::move(function)).first;
        }
        return it->second ? &*it->second : nullptr;
    }

    /// The type that a graph with elements of `element_type` takes for the node. An `Array` whose shape is known is a `FixedArray` there.
    DataTypePtr getOperandType(const Node * node, TypeIndex element_type)
    {
        auto shape = getShape(node);
        if (!shape || shape->sizes.empty())
            return node->result_type;
        if (shape->element_type == any_element_type)
            shape->element_type = element_type;
        return makeTensorType(*shape);
    }

    std::optional<TensorShape> getShape(const Node * node)
    {
        node = node->getWithoutAlias();
        const auto & type = node->result_type;
        if (isTensorType(type))
            return tryGetTensorShape(type);
        if (const auto * function = get(node))
            return function->shape;
        if (isNativeNumber(type))
            return TensorShape{.element_type = type->getTypeId(), .sizes = {}};
        if (!node->column || !isArrayOfNumbers(type))
            return {};
        auto sizes = tryGetSizesOfConstant(*node->column);
        if (!sizes || !isTensorType(makeTensorType({.element_type = TypeIndex::Float64, .sizes = *sizes})))
            return {};
        return TensorShape{.element_type = any_element_type, .sizes = std::move(*sizes)};
    }

private:
    const bool only_if_faster;
    const GetShape get_shape = [this](const Node * node) { return getShape(node); };
    UnorderedMapWithMemoryTracking<const Node *, std::optional<TensorFunction>> functions;
};

/// The result is an array of `Float64`, while the graph computes `Float32`. It has to be computed as usual if something else than the
/// graph uses it.
bool isWidened(const Node & node, const TensorFunction & function)
{
    return !function.shape.sizes.empty() && getElementType(node.result_type) != function.shape.element_type;
}

/// Children go before their parents. `is_leaf` nodes are included, but their children are not visited.
template <typename IsLeaf, typename GetChildren>
void appendInPostOrder(
    const Node * root,
    UnorderedSetWithMemoryTracking<const Node *> & visited,
    NodeRawConstPtrs & result,
    IsLeaf && is_leaf,
    GetChildren && get_children)
{
    if (!visited.insert(root).second)
        return;
    std::stack<std::pair<const Node *, size_t>> stack;
    stack.emplace(root, 0);
    while (!stack.empty())
    {
        auto & [node, next_child] = stack.top();
        const NodeRawConstPtrs & children = get_children(node);
        if (!is_leaf(node) && next_child < children.size())
        {
            const auto * child = children[next_child++]->getWithoutAlias();
            if (visited.insert(child).second)
                stack.emplace(child, 0);
            continue;
        }
        result.push_back(node);
        stack.pop();
    }
}

/// `root` and the functions whose results it uses as one function. `get_function` returns nullptr for the nodes that stay operands.
template <typename GetFunction>
TensorFunction combineFunctions(const Node * root, GetFunction && get_function)
{
    UnorderedSetWithMemoryTracking<const Node *> visited;
    NodeRawConstPtrs combined_nodes;
    appendInPostOrder(
        root, visited, combined_nodes,
        [&](const Node * node) { return !get_function(node); },
        [&](const Node * node) -> const NodeRawConstPtrs &
        {
            const TensorFunction * function = get_function(node);
            return function ? function->operands : node->children;
        });

    /// The arguments have the first numbers.
    std::ranges::stable_partition(combined_nodes, [&](const Node * node) { return !get_function(node); });
    UnorderedMapWithMemoryTracking<const Node *, size_t> numbers;
    TensorFunction result;
    for (const auto * node : combined_nodes)
    {
        const TensorFunction * function = get_function(node);
        if (!function)
        {
            numbers.emplace(node, result.operands.size());
            result.operands.push_back(node);
            continue;
        }
        const auto & operands = function->operands;
        const size_t first_result = result.operands.size() + result.operations.size();
        for (auto operation : function->operations)
        {
            for (auto & operand : operation.operands)
                operand = operand < operands.size() ? numbers.at(operands[operand]->getWithoutAlias())
                                                    : first_result + operand - operands.size();
            result.operations.push_back(std::move(operation));
        }
        if (node == root)
        {
            result.shape = function->shape;
            result.is_loop = function->is_loop;
        }
        /// The last operation gives the result.
        numbers.emplace(node, result.operands.size() + result.operations.size() - 1);
    }
    return result;
}

}

std::optional<TensorFunction> tryGetTensorFunction(const ActionsDAG::Node & node)
{
    TensorFunctions functions(/*only_if_faster=*/ false);
    const auto * root = functions.get(&node);
    if (!root || isWidened(node, *root))
        return {};
    auto result = combineFunctions(&node, [&](const Node * other) -> const TensorFunction *
    {
        const auto * function = functions.get(other);
        return function && function->shape.element_type == root->shape.element_type ? function : nullptr;
    });
    if (result.operands.empty())
        return {};
    for (const auto * operand : result.operands)
        result.operand_types.push_back(functions.getOperandType(operand, result.shape.element_type));
    return result;
}

/// `arrayFold` with a tuple as the accumulator. If only one element of the result is used, the others are not copied from the device.
void ActionsDAG::fuseTensorLoops(std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
    UnorderedMapWithMemoryTracking<const Node *, size_t> num_uses;
    for (const auto * output : outputs)
        ++num_uses[output->getWithoutAlias()];
    for (const auto & node : nodes)
        if (node.type != ActionType::ALIAS)
            for (const auto * child : node.children)
                ++num_uses[child->getWithoutAlias()];

    const auto is_fold = [](const Node & node)
    { return node.type == ActionType::FUNCTION && !node.column && node.function_base->getName() == "arrayFold"; };

    UnorderedSetWithMemoryTracking<const Node *> replaced_folds;
    bool is_fused = false;
    const auto replace = [&](Node & node, const Node & fold, std::optional<size_t> result_state)
    {
        auto function = LambdaTranslator::tryTranslateLoop(fold, result_state);
        if (!function)
            return;
        ColumnsWithTypeAndName arguments;
        for (const auto * operand : function->operands)
            arguments.emplace_back(operand->column, operand->result_type, operand->result_name);
        auto loop = createTensorLoopFunction(
            std::move(function->operations), std::move(function->loop), function->num_arrays, arguments, node.result_type);

        /// Taken before the first replacement. If it is already set, some functions have been compiled.
        if (unfused_actions_dag && !*unfused_actions_dag)
            *unfused_actions_dag = std::make_shared<ActionsDAG>(clone());

        node.function = loop->prepare(arguments);
        node.function_base = std::move(loop);
        node.children = std::move(function->operands);
        replaced_folds.insert(&fold);
        is_fused = true;
    };

    for (auto & node : nodes)
    {
        const auto element = tryGetTupleElement(node);
        if (!element)
            continue;
        const auto * fold = node.children[0]->getWithoutAlias();
        if (is_fold(*fold) && num_uses[fold] == 1)
            replace(node, *fold, element);
    }
    for (auto & node : nodes)
        if (is_fold(node) && !replaced_folds.contains(&node))
            replace(node, node, {});

    if (is_fused)
        removeUnusedActions(/*allow_remove_inputs = */ false);
}

/** The functions are divided into groups, each of which becomes one function. A function belongs to the group of the functions that use
  * its result if they all are in one group. Otherwise, its result is needed on its own, so it is the last function of its own group.
  * So nothing is computed twice.
  */
void ActionsDAG::fuseTensorFunctions(
    const UnorderedSetWithMemoryTracking<const Node *> & lazy_executed_nodes, std::shared_ptr<const ActionsDAG> * unfused_actions_dag)
{
    fuseTensorLoops(unfused_actions_dag);

    TensorFunctions functions(/*only_if_faster=*/ true);
    size_t num_functions = 0;
    for (const auto & node : nodes)
        if (const auto * function = functions.get(&node))
            num_functions += function->is_loop ? 2 : 1;
    if (num_functions < 2)
        return;

    NodeRawConstPtrs ordered_nodes;
    {
        UnorderedSetWithMemoryTracking<const Node *> visited;
        for (const auto & node : nodes)
            if (node.type != ActionType::ALIAS)
                appendInPostOrder(
                    &node, visited, ordered_nodes,
                    [](const Node *) { return false; },
                    [](const Node * parent) -> const NodeRawConstPtrs & { return parent->children; });
    }

    /// For each function, the last function of its group. Null if there is no group that could include the function.
    UnorderedMapWithMemoryTracking<const Node *, const Node *> groups;
    for (const auto * output : outputs)
        groups[output->getWithoutAlias()] = nullptr;

    UnorderedMapWithMemoryTracking<const Node *, size_t> group_sizes;
    for (const auto * node : std::views::reverse(ordered_nodes))
    {
        /// All functions that use the result have been visited.
        const Node * group = nullptr;
        const auto * function = functions.get(node);
        if (function)
        {
            auto & node_group = groups[node];
            /// Only functions with elements of the same type can be in one graph.
            if (node_group && functions.get(node_group)->shape.element_type != function->shape.element_type)
                node_group = nullptr;
            if (!node_group && !isWidened(*node, *function))
                node_group = node;
            group = node_group;
            /// A loop is worth a graph also on its own.
            if (group)
                group_sizes[group] += function->is_loop ? 2 : (function->is_cast ? 0 : 1);
        }

        /// The values captured by the lambda function of `arrayMap` are used by its node, which is not in the group.
        for (const auto * child_or_alias : node->children)
        {
            const auto * child = child_or_alias->getWithoutAlias();
            /// A function that is skipped for some rows must not be computed for all of them.
            const bool can_be_in_group = group && (!lazy_executed_nodes.contains(child) || lazy_executed_nodes.contains(group));
            const auto [it, inserted] = groups.emplace(child, can_be_in_group ? group : nullptr);
            if (!inserted && (!can_be_in_group || it->second != group))
                it->second = nullptr;
        }
    }

    bool is_fused = false;
    for (auto & node : nodes)
    {
        const auto size = group_sizes.find(&node);
        if (size == group_sizes.end() || size->second < 2)
            continue;

        auto combined = combineFunctions(&node, [&](const Node * other) -> const TensorFunction *
        {
            const auto it = groups.find(other);
            return it != groups.end() && it->second == &node ? functions.get(other) : nullptr;
        });
        /// Everything follows from the shapes.
        if (combined.operands.empty())
            continue;
        ColumnsWithTypeAndName arguments;
        DataTypes tensor_types;
        for (const auto * operand : combined.operands)
        {
            arguments.emplace_back(operand->column, operand->result_type, operand->result_name);
            tensor_types.push_back(functions.getOperandType(operand, combined.shape.element_type));
        }

        auto function = createTensorGraphFunction(
            std::move(combined.operations), arguments, tensor_types, makeTensorType(combined.shape), node.result_type);

        /// Taken before the first replacement. If it is already set, some functions have been compiled.
        if (unfused_actions_dag && !*unfused_actions_dag)
            *unfused_actions_dag = std::make_shared<ActionsDAG>(clone());

        node.function = function->prepare(arguments);
        node.function_base = std::move(function);
        node.children = std::move(combined.operands);
        is_fused = true;
    }

    if (is_fused)
        removeUnusedActions(/*allow_remove_inputs = */ false);
}

}

#endif
