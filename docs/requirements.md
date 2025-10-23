# HyDFS Requirements

## Project Overview
Build **HyDFS (Hybrid Distributed File System)** - a hybrid between HDFS and Cassandra running on **10 VMs**. The system must tolerate **up to 2 simultaneous failures** and uses **consistent hashing** with a ring topology.

## Core Architecture
- **Consistent hashing ring**: Maps both nodes and files to ring positions using predetermined hash function
- **Replication strategy**: Files replicated on first n successor nodes (minimum replicas to tolerate 2 failures = 3 replicas)
- **Membership protocol**: Reuse MP2's distributed group membership for maintaining full membership list at each node
- **Routing**: O(1) time routing to file replicas using only membership list (no file-node mapping storage needed)

## Node Identification
- Node IDs constructed from IP + port + timestamp/version number
- When node fails and rejoins, must use new ID and delete all stored file blocks before rejoining

## File Operations to Implement

### Primary Operations
1. **create** `localfilename HyDFSfilename`: Create file in HyDFS, copy local content. First create succeeds, subsequent ones fail
2. **get** `HyDFSfilename localfilename`: Fetch entire file from HyDFS to local directory
3. **append** `localfilename HyDFSfilename`: Append local file content to existing HyDFS file (destination must exist)
4. **merge** `HyDFSfilename`: Force all replicas to become identical by merging versions while preserving all completed appends

### Demo/Debug Operations
5. **ls** `HyDFSfilename`: List all VM addresses, their ring IDs, and fileID storing this file
6. **liststore**: At any VM, list all files (with fileIDs) stored locally on HyDFS + VM's ring ID
7. **getfromreplica** `VMaddress HyDFSfilename localfilename`: Fetch file from specific replica without further processing
8. **list_mem_ids**: Augment MP2's list_mem to show ring ID for each node, sorted by nodeID
9. **multiappend** `(HyDFSfilename, VMi,...VMj, localfilenamei,...localfilenamej)`: Launch simultaneous appends from multiple VMs

## Mandatory Consistency Guarantees

### 1. Per-Client Append Ordering
If client completes append A then issues append B to same file, A must appear before B in the file. Example: append 'xxx' then 'yyy' results in `...xxx...yyy...` or `...xxxyyy...`.

### 2. Eventual Consistency
Once system quiesces (no updates/failures), all replicas contain identical copy with appends in same order.

### 3. Read-My-Writes
Get operation must return file reflecting client's own most recent completed appends (need not reflect other clients' appends immediately).

## Failure Handling & Re-replication

### Failure Tolerance
- Tolerate **up to 2 simultaneous failures**
- After failure(s), automatically **re-replicate data** to maintain replication level
- Subsequent failures only occur after system stabilizes
- Use **crash/fail-stop model**

### Node Join/Re-balancing
- When new machine joins, **re-balance data** (like Chord/Cassandra)
- During re-replication/re-balancing, ensure data stored only in first n successors
- Don't over-replicate - use minimum replicas needed

### System Robustness
- System must not hang under any failure scenario
- Print terminal messages showing operation completion at initiating client
- For creates/appends, list VMs where file was replicated
- At replicas, print when request received and when operation completed

## Implementation Design Considerations

### File Storage Strategy
- Files can be 100s of MBs - need efficient comparison/merge
- Suggested: Store files in **smaller blocks/chunks**, each storing data from one append
- Each replica needs metadata to maintain correctness guarantees

### Replication Design Decisions
- Choose: Replicate entire file or shard and replicate shards?
- Active vs passive replication?
- How are reads processed?
- How to leverage MP2's membership list?
- Quorum size selection

### Background Merge
- Implement periodic background merge to satisfy guarantees
- Explicit merge command for demo waits for completion
- Assume no updates/failures during merge execution

## Integration Requirements

### MP1 Integration (Logging)
- Create verbose logs on each machine
- Minimum: Log when file operation received and when completed
- Use MP1 query mechanism to view log entries during demo

### MP2 Integration (Membership)
- Use MP2 code for membership list maintenance and failure detection
- Demo may invoke MP2 commands like list membership

## Performance Measurements Required

All measurements must use **real numbers** (not calculated), with **3-5 readings** per data point, plotting **averages and standard deviations**:

1. **(Overheads)**: Re-replication time and bandwidth on 1 node failure. Test with 100 preloaded files, 5 different sizes up to 1 MiB
2. **(Rebalancing overheads)**: Bandwidth when new node joins. Preload X files (128KiB each), vary X: 10, 50, 100, 200
3. **(Merge performance)**: Concurrent appends to 128KiB+ file, then merge. Vary clients: 1, 2, 5, 10. Test with 4KiB and 32KiB appends
4. **(Subsequent-merge performance)**: Call merge twice, compare first vs second merge completion times

## System Constraints
- **Flat file system**: No directories (filenames may contain slashes)
- **Any VM**: Can act as both client and server for all commands
- **10 VMs**: Must use all 10 CS VM Cluster machines
- **No persistent storage**: VMs lack persistent storage, use git for code management

## Key Deliverables
- **Code**: Working implementation with MP1 and MP2 integration
- **Report** (≤3 pages): Design, MP reuse, LLM usage, measurements with plots and discussion
- **Demo**: Live demonstration on all 10 VMs with both partners contributing

## Critical Implementation Tips
- **Start with design** before coding
- **KISS principle**: Keep design and implementation simple
- **Incremental development**: Build small pieces, run, then grow (don't write everything then compile)
- **Unit tests**: Recommended for basic operations, ensure long series of operations work
- **LLM usage**: Design first, then use LLM for small code pieces (not entire spec)
