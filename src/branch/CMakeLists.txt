add_library_unity(
  duckdb_branch
  OBJECT
  branch_types.cpp
  branch_manager.cpp
  branch_functions.cpp
  branch_diff_merge.cpp
  pg_wire/pg_protocol.cpp
  pg_wire/pg_client.cpp
  pg_overlay/pg_overlay.cpp
  pg_overlay/pg_overlay_dml.cpp
  server/pg_wire_server.cpp)
set(ALL_OBJECT_FILES
    ${ALL_OBJECT_FILES} $<TARGET_OBJECTS:duckdb_branch>
    PARENT_SCOPE)
