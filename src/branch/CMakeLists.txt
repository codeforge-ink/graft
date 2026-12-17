add_library_unity(duckdb_branch OBJECT branch_types.cpp branch_manager.cpp
                  branch_functions.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_branch>
    PARENT_SCOPE)
