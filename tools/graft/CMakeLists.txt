include_directories(../../third_party/utf8proc/include)

set(GRAFT_VERSION
    ""
    CACHE STRING "Graft version string (defaults to git describe)")
if("${GRAFT_VERSION}" STREQUAL "")
  find_package(Git QUIET)
  if(GIT_FOUND)
    execute_process(
      COMMAND ${GIT_EXECUTABLE} describe --tags --exact-match
      WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
      OUTPUT_VARIABLE _graft_git_version
      OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    if("${_graft_git_version}" STREQUAL "")
      execute_process(
        COMMAND ${GIT_EXECUTABLE} describe --tags --always --dirty
        WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
        OUTPUT_VARIABLE _graft_git_version
        OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    endif()
  endif()
  if("${_graft_git_version}" STREQUAL "")
    set(_graft_version_resolved "v0.1.0-dev")
  else()
    set(_graft_version_resolved "${_graft_git_version}")
  endif()
else()
  set(_graft_version_resolved "${GRAFT_VERSION}")
endif()

add_executable(graft graft_main.cpp)
target_compile_definitions(
  graft PRIVATE GRAFT_VERSION_STRING="${_graft_version_resolved}")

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
