option (ENABLE_TENSOR_ENGINE "Enable Tensor Engine, which computes the functions on the Tensor data type" ${ENABLE_LIBRARIES})
if (NOT ENABLE_TENSOR_ENGINE)
    message(STATUS "Not using Tensor Engine")
    return()
endif()

clickhouse_add_rust_member(_ch_rust_tensor_engine FEATURE tensor_engine)
target_include_directories(_ch_rust_tensor_engine INTERFACE "${ClickHouse_SOURCE_DIR}/contrib/tensor-engine/tensor-engine/include")
add_library(ch_rust::tensor_engine ALIAS _ch_rust_tensor_engine)
