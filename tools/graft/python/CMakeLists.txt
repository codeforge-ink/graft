cmake_minimum_required(VERSION 3.18...3.29)

project(graftdb LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE
      "Release"
      CACHE STRING "Choose the type of build." FORCE)
endif()

# Enable ccache/sccache automatically when available
if(NOT DEFINED CMAKE_C_COMPILER_LAUNCHER)
  find_program(_graft_compiler_launcher NAMES ccache sccache)
  if(_graft_compiler_launcher)
    set(CMAKE_C_COMPILER_LAUNCHER
        "${_graft_compiler_launcher}"
        CACHE STRING "" FORCE)
  endif()
endif()
if(NOT DEFINED CMAKE_CXX_COMPILER_LAUNCHER)
  find_program(_graft_compiler_launcher NAMES ccache sccache)
  if(_graft_compiler_launcher)
    set(CMAKE_CXX_COMPILER_LAUNCHER
        "${_graft_compiler_launcher}"
        CACHE STRING "" FORCE)
  endif()
endif()

# Locate the Graft/DuckDB repository root
get_filename_component(_graft_default_root
                       "${CMAKE_CURRENT_SOURCE_DIR}/../../.." ABSOLUTE)
set(GRAFT_ROOT
    "${_graft_default_root}"
    CACHE PATH "Path to the Graft repository root")
if(NOT EXISTS "${GRAFT_ROOT}/src/include/duckdb.hpp")
  message(
    FATAL_ERROR
      "GRAFT_ROOT='${GRAFT_ROOT}' does not contain src/include/duckdb.hpp")
endif()

# Resolve Graft version string (mirrors tools/graft/CMakeLists.txt)
set(GRAFT_VERSION
    ""
    CACHE STRING "Graft version string (defaults to git describe)")
if("${GRAFT_VERSION}" STREQUAL "")
  find_package(Git QUIET)
  if(GIT_FOUND)
    execute_process(
      COMMAND ${GIT_EXECUTABLE} describe --tags --exact-match
      WORKING_DIRECTORY "${GRAFT_ROOT}"
      OUTPUT_VARIABLE _graft_git_version
      OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    if("${_graft_git_version}" STREQUAL "")
      execute_process(
        COMMAND ${GIT_EXECUTABLE} describe --tags --always --dirty
        WORKING_DIRECTORY "${GRAFT_ROOT}"
        OUTPUT_VARIABLE _graft_git_version
        OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    endif()
  endif()
  if("${_graft_git_version}" STREQUAL "")
    set(_graft_version_resolved "dev")
  else()
    set(_graft_version_resolved "${_graft_git_version}")
  endif()
else()
  set(_graft_version_resolved "${GRAFT_VERSION}")
endif()

# Locate Python and nanobind (Development.SABIModule enables abi3 on CPython >=
# 3.12)
if(CMAKE_VERSION VERSION_LESS 3.26)
  find_package(
    Python 3.10
    COMPONENTS Interpreter Development.Module
    REQUIRED)
else()
  find_package(
    Python 3.10
    COMPONENTS Interpreter Development.Module
    OPTIONAL_COMPONENTS Development.SABIModule
    REQUIRED)
endif()

execute_process(
  COMMAND "${Python_EXECUTABLE}" -m nanobind --cmake_dir
  OUTPUT_STRIP_TRAILING_WHITESPACE
  OUTPUT_VARIABLE _graft_nb_dir
  RESULT_VARIABLE _graft_nb_res)
if(NOT _graft_nb_res EQUAL 0 OR "${_graft_nb_dir}" STREQUAL "")
  message(
    FATAL_ERROR
      "Failed to locate nanobind CMake directory via `${Python_EXECUTABLE} -m nanobind --cmake_dir`"
  )
endif()
list(APPEND CMAKE_PREFIX_PATH "${_graft_nb_dir}")
find_package(nanobind CONFIG REQUIRED)

# Optional fast path: reuse a prebuilt Graft/DuckDB static build directory (only
# auto-detects release/reldebug to avoid pulling sanitizer-instrumented debug
# libs into Python).
option(GRAFT_USE_PREBUILT
       "Link against an existing prebuilt Graft static library when available"
       ON)
set(GRAFT_BUILD_DIR
    ""
    CACHE
      PATH
      "Path to an existing Graft CMake build directory containing src/libduckdb_static.a"
)

set(_graft_prebuilt_dir "")
set(_graft_static_lib "")
set(_lib_prefix "${CMAKE_STATIC_LIBRARY_PREFIX}")
set(_lib_suffix "${CMAKE_STATIC_LIBRARY_SUFFIX}")

function(_graft_find_static_lib BASE_DIR REL_DIR LIB_BASE OUT_VAR)
  set(_candidates
      "${BASE_DIR}/${REL_DIR}/${_lib_prefix}${LIB_BASE}${_lib_suffix}"
      "${BASE_DIR}/${REL_DIR}/Release/${_lib_prefix}${LIB_BASE}${_lib_suffix}"
      "${BASE_DIR}/${REL_DIR}/RelWithDebInfo/${_lib_prefix}${LIB_BASE}${_lib_suffix}"
  )
  foreach(_cand IN LISTS _candidates)
    if(EXISTS "${_cand}")
      set(${OUT_VAR}
          "${_cand}"
          PARENT_SCOPE)
      return()
    endif()
  endforeach()
  set(${OUT_VAR}
      ""
      PARENT_SCOPE)
endfunction()

if(GRAFT_USE_PREBUILT)
  set(_graft_build_candidates "")
  if(NOT "${GRAFT_BUILD_DIR}" STREQUAL "")
    list(APPEND _graft_build_candidates "${GRAFT_BUILD_DIR}")
  elseif(DEFINED ENV{GRAFT_BUILD_DIR} AND NOT "$ENV{GRAFT_BUILD_DIR}" STREQUAL
                                          "")
    list(APPEND _graft_build_candidates "$ENV{GRAFT_BUILD_DIR}")
  else()
    list(APPEND _graft_build_candidates "${GRAFT_ROOT}/build/release"
         "${GRAFT_ROOT}/build/reldebug")
  endif()

  foreach(_dir IN LISTS _graft_build_candidates)
    _graft_find_static_lib("${_dir}" "src" "duckdb_static" _cand_static)
    if(NOT "${_cand_static}" STREQUAL "")
      set(_graft_prebuilt_dir "${_dir}")
      set(_graft_static_lib "${_cand_static}")
      break()
    endif()
  endforeach()
endif()

# OpenSSL 3 detection (mirrors root CMakeLists.txt)
if(NOT WIN32)
  if(APPLE
     AND NOT DEFINED OPENSSL_ROOT_DIR
     AND NOT DEFINED ENV{OPENSSL_ROOT_DIR})
    foreach(_graft_ossl_dir
            "/opt/homebrew/opt/openssl@3" "/usr/local/opt/openssl@3"
            "/opt/homebrew/opt/openssl" "/usr/local/opt/openssl")
      if(EXISTS "${_graft_ossl_dir}/include/openssl/ssl.h")
        set(OPENSSL_ROOT_DIR "${_graft_ossl_dir}")
        break()
      endif()
    endforeach()
  endif()
  find_package(OpenSSL QUIET)
endif()

find_package(Threads REQUIRED)

# Build the nanobind Python extension module. STABLE_ABI targets Python 3.12+
# abi3 (Py_LIMITED_API=0x030C0000) and automatically falls back on 3.10/3.11.
set(GRAFT_PY_SOURCES src/graft_py_module.cpp src/graft_arrow_out.cpp
                     src/graft_arrow_in.cpp)

nanobind_add_module(
  _graft_core
  STABLE_ABI
  NB_STATIC
  NOMINSIZE
  NB_DOMAIN
  graftdb
  ${GRAFT_PY_SOURCES})

target_compile_definitions(
  _graft_core PRIVATE GRAFT_VERSION_STRING="${_graft_version_resolved}")

if(WIN32)
  target_compile_definitions(_graft_core PRIVATE DUCKDB_STATIC_BUILD)
endif()

if(OpenSSL_FOUND)
  target_compile_definitions(_graft_core PRIVATE GRAFT_HAS_OPENSSL=1)
  target_include_directories(_graft_core SYSTEM
                             PRIVATE "${OPENSSL_INCLUDE_DIR}")
endif()

# Include paths mirroring root CMakeLists.txt + tools/graft/CMakeLists.txt
target_include_directories(
  _graft_core
  PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src"
          "${GRAFT_ROOT}/src/include"
          "${GRAFT_ROOT}/third_party/utf8proc/include"
          "${GRAFT_ROOT}/third_party/yyjson/include"
          "${GRAFT_ROOT}/third_party/fmt/include"
          "${GRAFT_ROOT}/third_party/httplib"
          "${GRAFT_ROOT}/third_party/zstd/include"
          "${GRAFT_ROOT}/third_party/mbedtls/include"
          "${GRAFT_ROOT}/third_party/re2"
          "${GRAFT_ROOT}/third_party/miniz"
          "${GRAFT_ROOT}/third_party/jemalloc/include")

if(NOT "${_graft_prebuilt_dir}" STREQUAL "")
  message(
    STATUS
      "graftdb: linking against prebuilt Graft static libraries in ${_graft_prebuilt_dir}"
  )

  set(_graft_static_archives "")
  set(_graft_linked_extensions "")

  # Capabilities + core static extensions (matches tools/graft/CMakeLists.txt
  # link_extension_libraries)
  set(_graft_ext_specs
      "httplib|src/main/http|duckdb_httplib"
      "loadable_extensions|src/main/extension|duckdb_loadable_extensions"
      "local_extension_repository|src/main/extension/local_extension_repository|duckdb_local_extension_repository"
      "core_functions|extension/core_functions|core_functions_extension"
      "parquet|extension/parquet|parquet_extension"
      "json|extension/json|json_extension"
      "icu|extension/icu|icu_extension")

  foreach(_spec IN LISTS _graft_ext_specs)
    string(REPLACE "|" ";" _parts "${_spec}")
    list(GET _parts 0 _ext_name)
    list(GET _parts 1 _ext_rel)
    list(GET _parts 2 _ext_lib)
    _graft_find_static_lib("${_graft_prebuilt_dir}" "${_ext_rel}" "${_ext_lib}"
                           _ext_archive)
    if(NOT "${_ext_archive}" STREQUAL "")
      list(APPEND _graft_static_archives "${_ext_archive}")
      list(APPEND _graft_linked_extensions "${_ext_name}")
    endif()
  endforeach()

  # Generate the static extension loader for the exact archives present, plus
  # autoregister hook
  if(_graft_linked_extensions)
    set(LINK_EXTENSION_LIST "")
    set(DESCRIBE_DECLARATIONS "")
    set(DESCRIBE_REGISTRATIONS "")
    foreach(_ext_name IN LISTS _graft_linked_extensions)
      string(APPEND LINK_EXTENSION_LIST " ${_ext_name}")
      string(
        APPEND
        DESCRIBE_DECLARATIONS
        "int32_t duckdb_extension_${_ext_name}_describe(duckdb_extension_descriptor *descriptor);\n"
      )
      string(
        APPEND
        DESCRIBE_REGISTRATIONS
        "\tif (duckdb_register_static_extension(duckdb_extension_${_ext_name}_describe) != 0) {\n\t\tresult = 1;\n\t}\n"
      )
    endforeach()
    string(STRIP "${LINK_EXTENSION_LIST}" LINK_EXTENSION_LIST)
    string(REGEX REPLACE "\n$" "" DESCRIBE_DECLARATIONS
                         "${DESCRIBE_DECLARATIONS}")
    string(REGEX REPLACE "\n$" "" DESCRIBE_REGISTRATIONS
                         "${DESCRIBE_REGISTRATIONS}")

    set(_graft_loader_c
        "${CMAKE_CURRENT_BINARY_DIR}/_graft_core_static_extension_loader.c")
    configure_file("${GRAFT_ROOT}/extension/loader/static_extension_loader.c.in"
                   "${_graft_loader_c}" @ONLY)
    target_sources(
      _graft_core
      PRIVATE "${_graft_loader_c}"
              "${GRAFT_ROOT}/extension/loader/static_extension_autoregister.cpp"
    )
    message(
      STATUS
        "graftdb: statically registering extensions [${LINK_EXTENSION_LIST}]")
  endif()

  list(APPEND _graft_static_archives "${_graft_static_lib}")

  _graft_find_static_lib("${_graft_prebuilt_dir}" "third_party/zstd"
                         "duckdb_zstd" _zstd_archive)
  if(NOT "${_zstd_archive}" STREQUAL "")
    list(APPEND _graft_static_archives "${_zstd_archive}")
  endif()

  if(UNIX AND NOT APPLE)
    if(CMAKE_VERSION VERSION_GREATER_EQUAL 3.24)
      target_link_libraries(
        _graft_core PRIVATE "$<LINK_GROUP:RESCAN,${_graft_static_archives}>")
    else()
      target_link_libraries(
        _graft_core PRIVATE -Wl,--start-group ${_graft_static_archives}
                            -Wl,--end-group)
    endif()
  else()
    target_link_libraries(_graft_core PRIVATE ${_graft_static_archives})
  endif()

  target_link_libraries(_graft_core PRIVATE Threads::Threads ${CMAKE_DL_LIBS})
  if(OpenSSL_FOUND)
    target_link_libraries(_graft_core PRIVATE OpenSSL::SSL OpenSSL::Crypto)
  endif()
  if(WIN32)
    target_link_libraries(_graft_core PRIVATE ws2_32 rstrtmgr secur32 crypt32)
    if(MSVC)
      target_link_libraries(_graft_core PRIVATE bcrypt)
    endif()
  endif()
else()
  message(
    STATUS
      "graftdb: building Graft static core from source via add_subdirectory(${GRAFT_ROOT})"
  )

  set(BUILD_UNITTESTS
      OFF
      CACHE BOOL "" FORCE)
  set(ENABLE_UNITTEST_CPP_TESTS
      OFF
      CACHE BOOL "" FORCE)
  set(BUILD_SHELL
      OFF
      CACHE BOOL "" FORCE)
  set(BUILD_BENCHMARKS
      OFF
      CACHE BOOL "" FORCE)
  set(BUILD_MAIN_DUCKDB_LIBRARY
      ON
      CACHE BOOL "" FORCE)
  set(EXTENSION_STATIC_BUILD
      ON
      CACHE BOOL "" FORCE)
  set(CMAKE_POSITION_INDEPENDENT_CODE
      ON
      CACHE BOOL "" FORCE)

  add_subdirectory("${GRAFT_ROOT}" "${CMAKE_CURRENT_BINARY_DIR}/graft_core"
                   EXCLUDE_FROM_ALL)

  set(DUCKDB_MODULE_BASE_DIR "${GRAFT_ROOT}")
  duckdb_link_extensions(
    _graft_core
    PRIVATE
    httplib
    loadable_extensions
    local_extension_repository
    core_functions
    parquet
    json
    icu)
  target_link_libraries(
    _graft_core PRIVATE duckdb_static ${DUCKDB_EXTRA_LINK_FLAGS}
                        Threads::Threads)
  if(OpenSSL_FOUND)
    target_link_libraries(_graft_core PRIVATE OpenSSL::SSL OpenSSL::Crypto)
  endif()
  if(WIN32)
    target_link_libraries(_graft_core PRIVATE ws2_32)
  endif()
endif()

# Strict symbol isolation: hide all DuckDB/C++ symbols and export ONLY
# PyInit__graft_core so `import duckdb` and `import graftdb` coexist in the same
# Python process with zero symbol collision.
set_target_properties(
  _graft_core
  PROPERTIES C_VISIBILITY_PRESET hidden
             CXX_VISIBILITY_PRESET hidden
             VISIBILITY_INLINES_HIDDEN ON)

if(NOT MSVC)
  target_compile_options(
    _graft_core
    PRIVATE -fvisibility=hidden
            $<$<COMPILE_LANGUAGE:CXX>:-fvisibility-inlines-hidden>
            -ffunction-sections -fdata-sections)
endif()

if(APPLE)
  set(_graft_exports_macos
      "${CMAKE_CURRENT_SOURCE_DIR}/cmake/graft_exports_macos.txt")
  target_link_options(
    _graft_core PRIVATE -Wl,-exported_symbols_list,${_graft_exports_macos}
    -Wl,-dead_strip)
  set_property(
    TARGET _graft_core
    APPEND
    PROPERTY LINK_DEPENDS "${_graft_exports_macos}")
elseif(UNIX)
  set(_graft_exports_map "${CMAKE_CURRENT_SOURCE_DIR}/cmake/graft_exports.map")
  target_link_options(
    _graft_core PRIVATE -Wl,--exclude-libs,ALL
    -Wl,--version-script=${_graft_exports_map} -Wl,--gc-sections)
  set_property(
    TARGET _graft_core
    APPEND
    PROPERTY LINK_DEPENDS "${_graft_exports_map}")
endif()

install(TARGETS _graft_core LIBRARY DESTINATION graftdb)
