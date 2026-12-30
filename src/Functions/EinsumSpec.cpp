#include <Functions/EinsumSpec.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>

#include <algorithm>
#include <array>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/// The maximum number of different letters in subscripts: a-z and A-Z.
constexpr size_t max_einsum_indices = 52;

EinsumSpec parseEinsumSpec(std::string_view str)
{
    EinsumSpec spec;
    std::array<int, 128> index_of_letter{};
    index_of_letter.fill(-1);
    std::array<size_t, 128> occurrences{};

    auto get_index = [&](char letter)
    {
        auto & index = index_of_letter[static_cast<UInt8>(letter)];
        if (index < 0)
        {
            if (spec.letters.size() == max_einsum_indices)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many different indices in einsum subscripts '{}'", str);
            index = static_cast<int>(spec.letters.size());
            spec.letters.push_back(letter);
        }
        return static_cast<size_t>(index);
    };

    std::optional<VectorWithMemoryTracking<size_t>> output;
    spec.inputs.emplace_back();

    for (size_t pos = 0; pos < str.size(); ++pos)
    {
        char c = str[pos];
        if (isWhitespaceASCII(c))
            continue;

        if (isAlphaASCII(c))
        {
            if (output)
            {
                if (index_of_letter[static_cast<UInt8>(c)] < 0)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Index '{}' in the output of einsum subscripts '{}' does not appear in the inputs", c, str);
                size_t index = get_index(c);
                if (std::find(output->begin(), output->end(), index) != output->end())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Index '{}' appears more than once in the output of einsum subscripts '{}'", c, str);
                output->push_back(index);
            }
            else
            {
                spec.inputs.back().push_back(get_index(c));
                ++occurrences[static_cast<UInt8>(c)];
            }
        }
        else if (c == ',' && !output)
            spec.inputs.emplace_back();
        else if (c == '-' && !output && pos + 1 < str.size() && str[pos + 1] == '>')
        {
            output.emplace();
            ++pos;
        }
        else if (c == '.')
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Ellipsis in einsum subscripts '{}' is not supported, all the dimensions have to be named explicitly", str);
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected character '{}' in einsum subscripts '{}'", c, str);
    }

    if (output)
        spec.output = std::move(*output);
    else
    {
        /// The implicit output consists of the indices that appear once, in the alphabetical order.
        VectorWithMemoryTracking<char> once;
        for (char letter : spec.letters)
            if (occurrences[static_cast<UInt8>(letter)] == 1)
                once.push_back(letter);
        std::sort(once.begin(), once.end());
        for (char letter : once)
            spec.output.push_back(static_cast<size_t>(index_of_letter[static_cast<UInt8>(letter)]));
    }

    for (size_t index = 0; index < spec.numIndices(); ++index)
        if (std::find(spec.output.begin(), spec.output.end(), index) == spec.output.end())
            spec.contracted.push_back(index);

    return spec;
}

}
