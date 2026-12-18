include_directories(../../third_party/utf8proc/include)

add_executable(graft graft_main.cpp)

target_link_libraries(graft duckdb_static ${DUCKDB_EXTRA_LINK_FLAGS})
link_threads(graft "")
link_extension_libraries(graft "")

if(WIN32)
  target_link_libraries(graft ws2_32)
endif()

set_target_properties(
  graft
  PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}"
             RUNTIME_OUTPUT_DIRECTORY_DEBUG "${PROJECT_BINARY_DIR}"
             RUNTIME_OUTPUT_DIRECTORY_RELEASE "${PROJECT_BINARY_DIR}"
             RUNTIME_OUTPUT_DIRECTORY_RELWITHDEBINFO "${PROJECT_BINARY_DIR}"
             RUNTIME_OUTPUT_DIRECTORY_MINSIZEREL "${PROJECT_BINARY_DIR}")
