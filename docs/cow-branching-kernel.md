# Single-File Copy-on-Write Branching Kernel

Graft embeds a Git-style Copy-on-Write (CoW) branching layer directly inside DuckDB 2.0's single-file block storage (`SingleFileStorageManager` / `SingleFileBlockManager`). All branches, commits, catalog snapshots, frozen tables, and local overlay deltas live inside one portable `.graft` / `.db` file.

## On-Disk Storage Layout

### `DatabaseHeader` Extension

In `src/include/duckdb/storage/storage_info.hpp`, DuckDB's dual ping-pong `DatabaseHeader` (where checkpoints alternate headers and increment `iteration`) is extended with two CoW branching fields:

- `branch_magic` (`uint64_t`): Set to `0x4752414654434F57ULL` (`"GRAFTCOW"`). Legacy `"PGBRANCH"` (`0x50474252414E4348ULL`) headers remain readable via `DatabaseHeader::IsBranchMagic`.
- `branch_root_meta_block` (`idx_t`): Pointer to the head `MetaBlockPointer` of the serialized `BranchSuperblock` metadata chain.

When a persistent database is opened, `BranchManager::LoadFromStorage` detects the branch magic and deserializes the `BranchSuperblock` chain from `branch_root_meta_block`.

### `BranchSuperblock` & Commit DAG

Defined in `src/include/duckdb/branch/branch_types.hpp`, the superblock stores the complete branch graph:

```cpp
struct CommitEntry {
	branch_commit_id_t commit_id;
	vector<branch_commit_id_t> parent_ids;   // 1 parent normally; 2 parents for MERGE commits
	MetaBlockPointer catalog_meta_block;     // Root of the immutable DuckDB catalog snapshot
	timestamp_t timestamp;
	string author;
	string message;
};

struct BranchRef {
	string name;
	branch_commit_id_t head_commit_id;
	timestamp_t created_at;
};

struct BranchSuperblock {
	uint32_t format_version = 1;
	string active_branch = "main";
	branch_commit_id_t next_commit_id = 1;
	unordered_map<string, BranchRef> branches;
	unordered_map<branch_commit_id_t, CommitEntry> commits;
};
```

Because each `CommitEntry` points only to its root `catalog_meta_block` (a `MetaBlockPointer`), creating a branch is an **O(1) pointer operation** that duplicates zero table data blocks.

## Checkpoint Integration & Immutable Sealing

Branch commits integrate with DuckDB's checkpoint lifecycle via `BranchManager::OnCheckpointWriteHeader`:

1. When `COMMIT BRANCH`, `CREATE BRANCH`, `USE BRANCH`, or `MERGE BRANCH` needs to seal the current working state, `BranchManager` triggers a DuckDB checkpoint on the active branch while passing pending commit metadata (`message`, `author`, and any second parent ID for merge commits).
2. `SingleFileCheckpointWriter` writes modified data segments and catalog metadata into newly allocated CoW blocks without overwriting blocks referenced by earlier commits.
3. Right before `WriteHeader`, `OnCheckpointWriteHeader` records the new `CommitEntry` with the freshly written `catalog_meta_block`, advances the active `BranchRef::head_commit_id`, serializes the updated `BranchSuperblock` to a new metadata chain, and stamps `header.branch_magic` and `header.branch_root_meta_block`.
4. The header switch commits atomically via DuckDB's standard ping-pong header iteration protocol.

### Branch Switching (`USE BRANCH`) & Rewind (`RESET BRANCH`)

- `SwitchBranch` checkpoints any pending WAL changes on the active branch (if needed), updates `superblock.active_branch`, reloads the live `DuckCatalog` from the target branch's `head_commit_id` via `ReloadActiveBranchCatalogLocked`, and persists the superblock atomically.
- `ResetBranch` moves a branch's `head_commit_id` to an existing commit ID in the DAG; if the target branch is currently active, it immediately reloads the active catalog to match that commit.
- Both operations require `EnsureNoActiveTransactionOnDB` to verify that neither the caller nor any concurrent connection holds an open explicit transaction or uncommitted changes on the database.

### Branch Name Validation

`ValidateBranchName` enforces safe branch identifiers across SQL, CLI, and wire protocols:

- Non-empty, max length 128 characters.
- Disallows ASCII control characters, whitespace, quotes (`'`, `"`, `` ` ``), and semicolons (`;`).
- Disallows the reserved ref name `HEAD` (case-insensitive) and purely numeric names (to avoid ambiguity with commit IDs).

## Snapshot Catalog LRU Cache & Time Travel (`AT`)

To evaluate cross-branch queries (`SELECT ... FROM tbl AT (BRANCH => 'main')`), commit time-travel (`AT (COMMIT => 3)`), and `DIFF`/`MERGE` without switching the active branch, `BranchManager` maintains a bounded `SharedLruCache<branch_commit_id_t, DuckCatalog>` (`MAX_SNAPSHOT_CACHE_ENTRIES = 32`):

1. `ResolveAtClauseCatalog` / `ResolveBranchCatalog` resolves a branch name or commit ID (including session-aware `HEAD` resolution) to a `branch_commit_id_t`.
2. `GetOrLoadSnapshotCatalogLocked` returns a cached read-only `DuckCatalog` instance loaded directly from `CommitEntry::catalog_meta_block`, or materializes and caches it on miss.
3. Multiple queries can join tables across different branches and commits within a single SQL statement while the database's active writable catalog remains untouched.

## Mark-and-Sweep Garbage Collection (`VACUUM BRANCHES`)

Deleting or rewinding branches leaves orphaned commits and unreferenced storage blocks in the single database file. `BranchManager::GarbageCollect` reclaims them safely in four phases:

1. **Reachable Commit Mark (BFS)**: Starting from every live `BranchRef::head_commit_id`, traverse `CommitEntry::parent_ids` (including both parents of merge commits) to build `reachable_commits`. When `prune_unreachable_commits` is enabled (the default), unreachable commits are erased from `superblock.commits`.
2. **Cache Eviction & Block Mark**: Clear `snapshot_catalog_cache`, then for every retained commit call `CollectCommitReachableBlocks`. This loads each commit's catalog metadata chain and collects:
   - Catalog metadata block IDs
   - Row-group and column segment data block IDs
   - Overflow string block IDs
   - Serialized index allocator block IDs
   - Active `current_superblock_pointers`
3. **Sweep**:
   - `metadata_manager.PruneUnreachableMetadataBlocks(live_meta_blocks)` frees dead metadata blocks.
   - `block_manager.ReclaimUnreachableBlocks(context, live_blocks)` returns unreferenced disk blocks to the free list.
4. **Atomic Persist**: `PersistSuperblockLocked` writes the pruned `BranchSuperblock` and updated `free_list` atomically, returning `BranchGCStats` (`total_blocks_before`, `total_blocks_after`, `live_blocks`, `reclaimed_blocks`, `reachable_commits`, `pruned_commits`).

## Native SQL PEG Grammar Integration

Graft defines all branching and mount statements as first-class DuckDB 2.0 PEG grammar rules in `src/parser/peg/grammar/statements/branch.gram` (supporting unquoted slash/hyphen branch names like `feature/pricing-v2` via `BranchUnquotedName`):

- **Branch lifecycle**: `CREATE BRANCH`, `USE BRANCH`, `DROP BRANCH`, `COMMIT BRANCH`, `RESET BRANCH ... TO COMMIT`, `SHOW BRANCHES`, `SHOW BRANCH LOG`, `VACUUM BRANCHES`
- **Overlay lifecycle**: `MOUNT`, `FREEZE TABLE`, `SHOW MOUNTED TABLES`
- **Data PR workflow**: `MERGE BRANCH ... [WITH STRATEGY ...]`, `EXPORT PATCH FROM ... TO ... [TABLE ...]`, `PUSH BRANCH ... [TO ...] [TABLE ...]`

Each rule is compiled into DuckDB's generated PEG parser tables and mapped via the PEG transformer into Graft statement execution routines in `src/branch/`.
