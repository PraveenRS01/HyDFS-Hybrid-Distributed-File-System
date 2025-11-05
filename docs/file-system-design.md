# HyDFS: Simplified Distributed File System Design

## Architecture Overview

HyDFS is a decentralized distributed file system where **every node acts as both coordinator and replica**. There is no distinction between coordinator and replica nodes - all nodes are peers that can initiate operations and serve data.

```
┌────────────────────────────────────────────────────────────┐
│                      NODE (Every Node)                      │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Module 1: Membership & Failure Detection           │  │
│  │  - Gossip protocol                                    │  │
│  │  - Emits MembershipSnapshot on changes               │  │
│  │  - Provides: SortedNodeIDs (ascending)               │  │
│  └────────────────┬─────────────────────────────────────┘  │
│                   │ MembershipSnapshot                      │
│                   ▼                                          │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Module 2: Routing (Uses Module 1's SortedIDs)      │  │
│  │  - Hash filename → find successors                   │  │
│  │  - No separate ring construction                     │  │
│  └────────────────┬─────────────────────────────────────┘  │
│                   │ Replica addresses                       │
│                   ▼                                          │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Module 3: File Operations (Every node does both)   │  │
│  │  - Initiate operations (coordinator role)            │  │
│  │  - Handle incoming requests (replica role)           │  │
│  │  - LocalStore: disk I/O                              │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Unified RPC Server (Single Port)                    │  │
│  │  - Gossip messages                                    │  │
│  │  - File operations (create, get, append)             │  │
│  └──────────────────────────────────────────────────────┘  │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐  │
│  │  Background Services                                  │  │
│  │  - Re-replicate (on membership changes)              │  │
│  │  - Merge (periodic + CLI)                            │  │
│  └──────────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────────┘
```

***

## Module 1: Membership & Failure Detection

### Purpose
Maintain live membership list via gossip and emit changes to upper layers.

### Data Structures

```go
type NodeID = uint64  // SHA1(IP:Port:Timestamp) mod 2^64

type MembershipEntry struct {
    NodeID    uint64
    IP        string
    Port      uint16
    Timestamp int64      // Unix timestamp at node start
    Heartbeat uint64     // Increments every gossip interval
    Status    NodeStatus // ALIVE, SUSPECTED, FAILED
}

type NodeStatus int
const (
    ALIVE NodeStatus = iota
    SUSPECTED
    FAILED
)

// Emitted to Module 2/3 on every change
type MembershipSnapshot struct {
    Members   map[NodeID]MembershipEntry  // Full membership map
    SortedIDs []NodeID                    // Sorted ascending (ALIVE only)
    Timestamp int64                       // Snapshot creation time
}
```

### Algorithm

#### Node Initialization
```
1. Compute NodeID = SHA1(IP:Port:CurrentTimestamp) mod 2^64
2. Initialize Members map with self as ALIVE
3. SortedIDs = [self.NodeID]
4. Start gossip timer (every 500ms)
5. Start failure scan timer (every 250ms)
6. If not introducer: Join(introducerAddr)
```

#### Gossip Protocol
```
Every T_gossip (500ms):
1. Heartbeat++
2. Update self in Members map
3. Select 3 random ALIVE peers from SortedIDs
4. For each peer:
   - Send GOSSIP{sender_id, sender_hb, membership=full Members map}
```

#### On Receiving Gossip
```
1. For each entry in received membership:
   a) If entry.NodeID not in local Members:
      - Add to Members as ALIVE
   b) Else if entry.Heartbeat > local.Heartbeat:
      - Update local entry (heartbeat, status, timestamp)
      - Reset LastUpdateNs to now()

2. If membership changed:
   a) Recompute SortedIDs = sort(Members.keys where Status==ALIVE)
   b) Emit MembershipSnapshot to Module 2/3
```

#### Failure Detection
```
Every T_scan (250ms):
1. now = current_time()
2. For each entry in Members (except self):
   a) delta = now - entry.LastUpdateNs
   b) If Status==ALIVE and delta >= T_suspect (1.5s):
      - Mark as SUSPECTED
   c) If delta >= T_fail (2.5s):
      - Mark as FAILED

3. If any status changed:
   a) Recompute SortedIDs (exclude FAILED)
   b) Emit MembershipSnapshot
```

#### Rejoin Rule
```
When node crashes and restarts:
1. Generate NEW NodeID with fresh timestamp
2. Delete all local files before rejoining
3. Join as new node (old NodeID will be marked FAILED by others)
```

### API for Module 2/3

```go
func GetSnapshot() MembershipSnapshot
func SubscribeChanges() <-chan MembershipSnapshot
```

***

## Module 2: Routing (Reuses Module 1's Ring)

### Purpose
Determine which nodes store a file using consistent hashing. **Does not create separate ring** - directly uses Module 1's `SortedIDs`.

### Data Structures

```go
type RingSnapshot = MembershipSnapshot  // Just alias Module 1's output

type Endpoint struct {
    NodeID uint64
    IP     string
    Port   uint16
}

type Quorum struct {
    N int  // Total replicas (e.g., 3)
    R int  // Read quorum (e.g., 2)
    W int  // Write quorum (e.g., 2)
}
```

### Core Algorithm: Find File Replicas

```
Input: filename, MembershipSnapshot, N (replication factor)

1. Compute fileID = SHA1(filename) mod 2^64

2. Use Module 1's SortedIDs (already sorted ascending):
   sortedNodes = snapshot.SortedIDs

3. Binary search to find first node >= fileID:
   pos = lowerBound(sortedNodes, fileID)
   if pos == len(sortedNodes):
       pos = 0  // Wrap around ring

4. Pick N consecutive successors clockwise:
   replicas = []
   for i = 0 to N-1:
       idx = (pos + i) % len(sortedNodes)
       replicas.append(sortedNodes[idx])

5. Look up IP:Port from snapshot.Members map

6. Return: replica NodeIDs and addresses
```

### Helper Functions

```go
// Determine if current node is primary (first successor)
func PrimaryOfFile(snap MembershipSnapshot, fileID string, N int, selfNodeID uint64) bool {
    replicas, _ := ResolveReplicas(snap, fileID, N)
    return len(replicas) > 0 && replicas[0] == selfNodeID
}

// Determine if current node should store this file
func IsIntendedForFile(snap MembershipSnapshot, fileID string, N int, selfNodeID uint64) bool {
    replicas, _ := ResolveReplicas(snap, fileID, N)
    for _, id := range replicas {
        if id == selfNodeID {
            return true
        }
    }
    return false
}
```

### No Ring Construction
Module 2 **never constructs a separate ring**. It directly uses:
- `snapshot.SortedIDs` (provided by Module 1)
- `snapshot.Members` (to map NodeID → IP:Port)

When Module 1 emits new `MembershipSnapshot`, Module 2 operations automatically use the updated ring.

***

## Module 3: File Operations

Every node implements **both roles**:
- **Initiator role**: Starts operations (create, get, append)
- **Handler role**: Responds to incoming RPC requests

### Data Structures

```go
type FileID = string  // hex(SHA1(filename))

// Metadata stored on each replica
type FileMeta struct {
    FileID       string
    Length       int64           // Total file size in bytes
    Appends      []AppendEntry   // Ordered log of appends
    LastUpdateTS int64           // Unix timestamp of last update
}

type AppendEntry struct {
    AppendID  string   // "{ClientID}_{Counter}"
    ClientID  string   // NodeID of initiating client
    Counter   uint64   // Per-client monotonic counter
    Timestamp int64    // When append completed
    Offset    int64    // Byte offset in file
    Length    int64    // Bytes appended
}

// Local storage interface
type LocalStore interface {
    WriteFile(fileID string, data []byte) error
    AppendToFile(fileID string, data []byte) error
    ReadFile(fileID string) ([]byte, error)
    FileExists(fileID string) bool
    DeleteFile(fileID string) error
    
    WriteMeta(fileID string, meta FileMeta) error
    ReadMeta(fileID string) (FileMeta, error)
    MetaExists(fileID string) bool
    
    ListFiles() []string
}

// RPC message types (no checksums)
type CreateFileReq struct {
    FileID string
    Data   []byte
}

type AppendFileReq struct {
    FileID string
    Data   []byte
}

type ReadFileReq struct {
    FileID string
}
```

***

## Operation 1: CREATE

### Initiator Logic (Any Node Can Initiate)

```
Input: filename, fileData

1. Compute fileID = SHA1(filename)

2. Get current ring snapshot:
   snap = Module1.GetSnapshot()

3. Resolve intended replicas:
   replicaIDs, replicaAddrs = Module2.ResolveReplicas(snap, fileID, N=3)

4. Send create RPC to all N replicas in parallel:
   acks = 0
   for each addr in replicaAddrs:
       resp = SendCreateFileRPC(addr, CreateFileReq{fileID, fileData})
       if resp.OK:
           acks++
       if acks >= W (e.g., 2):
           break  // Quorum met

5. If acks < W:
       return error("create quorum not met")

6. Create initial metadata (empty append log):
   meta = FileMeta{
       FileID: fileID,
       Length: len(fileData),
       Appends: [],
       LastUpdateTS: now()
   }

7. Send metadata to W replicas:
   metaAcks = 0
   for each addr in replicaAddrs:
       resp = SendWriteMetaRPC(addr, meta)
       if resp.OK:
           metaAcks++
       if metaAcks >= W:
           break

8. If metaAcks < W:
       return error("meta quorum not met")

9. Print: "Created file {filename} on replicas: {replicaIDs}"
10. Return success
```

### Handler Logic (Receives Create Request)

```
On receiving CreateFileReq{fileID, data}:

1. Check if file already exists:
   if LocalStore.FileExists(fileID):
       return {OK: true}  // Idempotent

2. Write file to local disk:
   err = LocalStore.WriteFile(fileID, data)
   if err != nil:
       return {OK: false, Err: err.Error()}

3. Print: "Stored file {fileID}, size {len(data)} bytes"
4. Return {OK: true}
```

***

## Operation 2: GET

### Initiator Logic

```
Input: filename

1. Compute fileID = SHA1(filename)

2. Get ring snapshot:
   snap = Module1.GetSnapshot()

3. Resolve replicas:
   _, replicaAddrs = Module2.ResolveReplicas(snap, fileID, N=3)

4. Fetch metadata from R replicas to find freshest:
   metas = []
   for each addr in replicaAddrs:
       resp = SendReadMetaRPC(addr, fileID)
       if resp.OK:
           metas.append(resp.Meta)
       if len(metas) >= R:
           break

5. If len(metas) < R:
       return error("metadata quorum not met")

6. Select replica with highest LastUpdateTS:
   latestMeta = metas[0]
   for each m in metas[1:]:
       if m.LastUpdateTS > latestMeta.LastUpdateTS:
           latestMeta = m

7. Fetch file data from any R replicas:
   for each addr in replicaAddrs:
       resp = SendReadFileRPC(addr, fileID)
       if resp.OK:
           return resp.Data

8. Return error("file not found")
```

### Handler Logic

```
On receiving ReadFileReq{fileID}:

1. data = LocalStore.ReadFile(fileID)
   if error:
       return {OK: false}

2. Return {OK: true, Data: data}

On receiving ReadMetaReq{fileID}:

1. meta = LocalStore.ReadMeta(fileID)
   if error:
       return {OK: false}

2. Return {OK: true, Meta: meta}
```

***

## Operation 3: APPEND

### Initiator Logic

```
Input: filename, appendData

Each node maintains:
- appendCounters: map[filename → counter]

1. Compute fileID = SHA1(filename)

2. Get ring snapshot and resolve replicas:
   snap = Module1.GetSnapshot()
   _, replicaAddrs = Module2.ResolveReplicas(snap, fileID, N=3)

3. Fetch current metadata:
   metaResp = SendReadMetaRPC(replicaAddrs[0], fileID)  // Try primary
   if not OK:
       for each addr in replicaAddrs[1:]:
           metaResp = SendReadMetaRPC(addr, fileID)
           if OK: break

4. If metadata not found:
       return error("file not found")

5. Increment per-client append counter:
   myClientID = fmt("node%d", myNodeID)
   counter = appendCounters[filename]
   appendCounters[filename]++

6. Create append entry metadata:
   appendEntry = AppendEntry{
       AppendID: fmt("%s_%d", myClientID, counter),
       ClientID: myClientID,
       Counter: counter,
       Timestamp: now(),
       Offset: metaResp.Meta.Length,
       Length: len(appendData)
   }

7. Send append data to W replicas:
   acks = 0
   for each addr in replicaAddrs:
       resp = SendAppendFileRPC(addr, AppendFileReq{fileID, appendData})
       if resp.OK:
           acks++
       if acks >= W:
           break

8. If acks < W:
       return error("append quorum not met")

9. Update metadata with new append entry:
   metaResp.Meta.Appends.append(appendEntry)
   metaResp.Meta.Length += len(appendData)
   metaResp.Meta.LastUpdateTS = now()

10. Write updated metadata to W replicas:
    metaAcks = 0
    for each addr in replicaAddrs:
        resp = SendWriteMetaRPC(addr, metaResp.Meta)
        if resp.OK:
            metaAcks++
        if metaAcks >= W:
            break

11. If metaAcks < W:
        return error("meta update failed")

12. Print: "Appended {len(appendData)} bytes to {filename} (counter={counter})"
13. Return success
```

### Handler Logic

```
On receiving AppendFileReq{fileID, data}:

1. if not LocalStore.FileExists(fileID):
       return {OK: false, Err: "file not found"}

2. err = LocalStore.AppendToFile(fileID, data)
   if err != nil:
       return {OK: false, Err: err.Error()}

3. Print: "Appended {len(data)} bytes to {fileID}"
4. Return {OK: true}
```

***

## Background Service 1: RE-REPLICATE

### Purpose
Automatically repair/rebalance files when membership changes.

### Algorithm

```
Runs when Module 1 emits MembershipSnapshot:

1. Wait T_stabilize (e.g., 2 seconds) for gossip convergence

2. snap = Module1.GetSnapshot()

3. localFiles = LocalStore.ListFiles()

4. For each fileID in localFiles:
   
   a) Compute intended replicas:
      intendedIDs, intendedAddrs = Module2.ResolveReplicas(snap, fileID, N=3)
   
   b) Am I the primary?
      if intendedIDs[0] == myNodeID:
          // Primary's job: ensure all successors have the file
          myData = LocalStore.ReadFile(fileID)
          myMeta = LocalStore.ReadMeta(fileID)
          
          for each addr in intendedAddrs:
              SendCreateFileRPC(addr, {fileID, myData})
              SendWriteMetaRPC(addr, myMeta)
   
   c) Am I still an intended replica?
      isIntended = false
      for each id in intendedIDs:
          if id == myNodeID:
              isIntended = true
              break
      
      if not isIntended:
          // I should no longer store this file
          // Safe delete: confirm intended replica has it
          hasIntended = false
          for each addr in intendedAddrs:
              resp = SendReadMetaRPC(addr, fileID)
              if resp.OK:
                  hasIntended = true
                  break
          
          if hasIntended:
              LocalStore.DeleteFile(fileID)
              Print: "Deleted {fileID} (no longer intended)"
```

***

## Background Service 2: MERGE

### Purpose
Reconcile divergent replicas by ordering appends per-client and ensuring all replicas converge to identical state.

### Manual Merge (CLI-Triggered)

```
Triggered by CLI command: merge <filename>

Input: filename

1. Compute fileID = SHA1(filename)

2. Acquire file-level merge lock:
   if activeMerges[fileID] == true:
       return error("merge already in progress")
   activeMerges[fileID] = true
   defer: delete(activeMerges[fileID])

3. Get ring snapshot:
   snap = Module1.GetSnapshot()

4. Resolve intended replicas:
   _, replicaAddrs = Module2.ResolveReplicas(snap, fileID, N=3)

5. Fetch metadata from ALL replicas:
   metas = []
   for each addr in replicaAddrs:
       resp = SendReadMetaRPC(addr, fileID)
       if resp.OK:
           metas.append(resp.Meta)

6. If len(metas) == 0:
       return error("no metadata found")

7. Union all append entries by AppendID (removes duplicates):
   appendMap = map[AppendID → AppendEntry]
   for each meta in metas:
       for each entry in meta.Appends:
           appendMap[entry.AppendID] = entry

8. Convert to slice and sort by timestamp:
   sortedAppends = values(appendMap)
   sort sortedAppends by Timestamp (ascending)

9. Create merged metadata and distribute to all replicas:
   mergedMeta = FileMeta{
       FileID: fileID,
       Appends: sortedAppends,
       Length: baseFileLength + sum(append lengths),
       LastUpdateTS: now()
   }
   for each addr in replicaAddrs:
       SendMergeMetadataRPC(addr, mergedMeta)

10. Collect append file inventory (which files exist on which replicas):
    inventory = map[replicaID → map[appendFile → exists]]
    for each addr in replicaAddrs:
        for each append in sortedAppends:
            resp = SendCheckAppendFileExistsRPC(addr, append.AppendFile)
            inventory[addr][append.AppendFile] = resp.Exists

11. Identify missing files per replica:
    missingFiles = map[replicaID → list of missing append files]
    for each replica, files in inventory:
        for each appendFile, exists in files:
            if not exists:
                missingFiles[replica].append(appendFile)

12. Transfer missing files between replicas (peer-to-peer):
    for each destReplica, missingList in missingFiles:
        for each missingFile in missingList:
            // Find source replica that has the file
            sourceReplica = findReplicaWithFile(missingFile, inventory)
            // Transfer from source to destination
            SendSendAppendFileToReplicaRPC(sourceReplica, {
                appendFile: missingFile,
                destAddr: destReplica
            })

13. Request all replicas to reconstruct complete files:
    for each addr in replicaAddrs:
        SendReconstructFileRPC(addr, fileID)
        // Each replica:
        //   - Reads base file
        //   - Appends all append files in sorted order
        //   - Writes complete file back
        //   - Deletes individual append files

14. Distribute clean metadata (empty append list):
    cleanMeta = FileMeta{
        FileID: fileID,
        Appends: [],  // Empty after reconstruction
        Length: totalLength,
        LastUpdateTS: now()
    }
    for each addr in replicaAddrs:
        SendMergeMetadataRPC(addr, cleanMeta)

15. Print: "Successfully merged {filename}"
16. Return success
```

### Automatic Background Merge (Periodic Service)

```
Runs on every node as background service:

1. Start ticker (every 30 seconds):
   ticker = time.NewTicker(30 * time.Second)

2. On each tick:
   scanAndMergeLocalFiles()

3. Scan and merge logic:
   a) Get current membership snapshot
   b) List all local files
   c) For each local file:
      
      i) Check if current node is PRIMARY replica:
         replicaIDs, _ = Module2.ResolveReplicas(snap, fileID, N=3)
         if len(replicaIDs) == 0 or replicaIDs[0] != selfNodeID:
             continue  // Not primary, skip
      
      ii) Read local metadata:
          meta = LocalStore.ReadMeta(fileID)
      
      iii) Check if file has pending appends:
           if len(meta.Appends) == 0:
               continue  // No appends, skip
      
      iv) Check time threshold (avoid merging recently updated files):
          timeSinceUpdate = now() - meta.LastUpdateTS
          if timeSinceUpdate < 60 seconds:
              continue  // Too recent, skip
      
      v) Trigger merge (respects file-level lock):
         err = MergeFile(fileID)
         // If merge already in progress, will be skipped automatically

4. File-level lock prevents concurrent merges:
   - Manual merge acquires lock → auto-merge skips
   - Auto-merge acquires lock → manual merge waits/fails
   - Multiple files can merge simultaneously (different locks)

5. Configuration:
   - Scan interval: 30 seconds (how often to check)
   - Time threshold: 60 seconds (min time since last update)
```

### Merge Coordination (Prevents Concurrent Merges)

```
MergeCoordinator maintains file-level locks:

type MergeCoordinator struct {
    activeMerges map[string]bool  // filename → isActive
    mergeMutex   sync.Mutex       // Protects activeMerges
}

func MergeFile(filename string) error {
    // Acquire lock
    mc.mergeMutex.Lock()
    if mc.activeMerges[filename] {
        mc.mergeMutex.Unlock()
        return error("merge already in progress")
    }
    mc.activeMerges[filename] = true
    mc.mergeMutex.Unlock()
    
    // Release lock on completion
    defer func() {
        mc.mergeMutex.Lock()
        delete(mc.activeMerges, filename)
        mc.mergeMutex.Unlock()
    }()
    
    // Execute 9-phase merge algorithm
    // ...
}
```

### Key: Per-Client Ordering
Sorting by `Timestamp` ensures:
- Appends are ordered by when they were issued
- Per-client ordering is preserved (each client generates monotonic timestamps)
- Deterministic ordering across all replicas

This satisfies the **per-client append ordering** guarantee.

### Merge Scenarios

**Scenario 1: Manual Merge (User Command)**
- User issues `merge food.txt`
- Any node can initiate
- Immediate execution
- Blocks if auto-merge in progress

**Scenario 2: Automatic Merge (Background Service)**
- Triggered every 30s on primary replicas only
- Only merges files with appends > 60s old
- Skips if manual merge in progress
- Runs continuously in background

**Scenario 3: Concurrent Merge Prevention**
- Manual merge starts → auto-merge skips (logs `MERGE_SKIPPED`)
- Auto-merge starts → manual merge fails (returns error)
- Different files can merge simultaneously

***

## Consistency Guarantees

### 1. Per-Client Append Ordering
- Each client maintains `appendCounters[filename]`
- Counter increments monotonically per file per client
- Merge sorts by `(ClientID, Counter)`
- **Result**: Client's appends always appear in issued order

### 2. Eventual Consistency
- Merge unions all append entries across replicas
- Deterministic sort produces canonical order
- All replicas receive identical merged file
- **Result**: Eventually all replicas converge

### 3. Read-My-Writes
- Get operation fetches metadata from R replicas
- Selects replica with highest `LastUpdateTS`
- Initiating client's append updated timestamp
- **Result**: Client sees own appends immediately

***

## Unified RPC Server

Every node runs **one server on one port** handling all message types:

```go
type UnifiedServer struct {
    Port           int
    MembershipNode *Module1.Node
    LocalStore     *storage.DiskStore
    AppendCounters map[string]uint64
}

func (s *UnifiedServer) Start() {
    listener = net.Listen("tcp", fmt(":%d", s.Port))
    
    for {
        conn = listener.Accept()
        go s.handleRequest(conn)
    }
}

func (s *UnifiedServer) handleRequest(conn) {
    // Read message type header
    msgType = readMessageType(conn)
    
    switch msgType {
    case "GOSSIP":
        s.MembershipNode.HandleGossip(conn)
    
    case "CREATE_FILE":
        req = decode(CreateFileReq)
        resp = s.handleCreateFile(req)
        send(conn, resp)
    
    case "READ_FILE":
        req = decode(ReadFileReq)
        resp = s.handleReadFile(req)
        send(conn, resp)
    
    case "APPEND_FILE":
        req = decode(AppendFileReq)
        resp = s.handleAppendFile(req)
        send(conn, resp)
    
    case "READ_META":
        req = decode(ReadMetaReq)
        resp = s.handleReadMeta(req)
        send(conn, resp)
    
    case "WRITE_META":
        req = decode(WriteMetaReq)
        resp = s.handleWriteMeta(req)
        send(conn, resp)
    }
}
```

***

## CLI Commands

```bash
# Create file
$ hydfs create localfile.txt remotefile.txt
> Created remotefile.txt on replicas: [node1, node3, node5]

# Get file (automatic routing, freshness selection)
$ hydfs get remotefile.txt localcopy.txt
> Retrieved remotefile.txt (1024 bytes)

# Get file from specific replica (direct access, no routing)
$ hydfs getfromreplica 172.22.156.10:5000 remotefile.txt localcopy.txt
> Successfully retrieved 'remotefile.txt' from replica 172.22.156.10:5000 (1024 bytes)

# Get file from replica (localhost testing with different ports)
$ hydfs getfromreplica 127.0.0.1:5001 remotefile.txt localcopy.txt
> Successfully retrieved 'remotefile.txt' from replica 127.0.0.1:5001 (1024 bytes)

# Append to file
$ hydfs append appenddata.txt remotefile.txt
> Appended 512 bytes to remotefile.txt

# List file locations
$ hydfs ls remotefile.txt
> File: remotefile.txt
> FileID: a3b5c7d9...
> Replicas:
>   NodeID: 12345, Address: 10.0.0.1:5000
>   NodeID: 23456, Address: 10.0.0.3:5000
>   NodeID: 34567, Address: 10.0.0.5:5000

# List local files
$ hydfs liststore
> VM NodeID: 12345
> Files stored locally:
>   file1.txt (FileID: abc123)
>   file2.txt (FileID: def456)

# Merge file (manual, immediate)
$ hydfs merge remotefile.txt
> Merged remotefile.txt: 2048 bytes, 5 appends
# Note: Automatic background merge runs every 30s on primary replicas

# List membership
$ hydfs list_mem_ids
> NodeID: 11111, Address: 10.0.0.1:5000, Status: ALIVE
> NodeID: 22222, Address: 10.0.0.2:5000, Status: ALIVE
> NodeID: 33333, Address: 10.0.0.3:5000, Status: FAILED
```

***

## Operation 4: GET FROM REPLICA (Debug Tool)

### Purpose
Direct file retrieval from specific replica VM for debugging and verification, bypassing routing and quorum.

### Initiator Logic

```
Input: vmAddress (IP:Port or IP), filename

1. Parse VM address:
   parts = split(vmAddress, ":")
   if len(parts) == 1:
       ip = parts[0]
       port = 5000  // Default port
   else if len(parts) == 2:
       ip = parts[0]
       port = atoi(parts[1])
   else:
       return error("invalid address format")

2. Validate port range:
   if port < 1 or port > 65535:
       return error("port out of range")

3. Create endpoint for target replica:
   endpoint = Endpoint{
       IP: ip,
       Port: port,
       NodeID: 0  // Not used for direct access
   }

4. Send GET_FILE RPC directly to this replica:
   req = GetFileReq{FileID: filename}
   resp = SendGetFileRPC(endpoint, req)

5. If not resp.OK:
       return error(resp.Err)

6. Return resp.Data
```

### Handler Logic

Same as normal GET operation handler - replica reconstructs file and returns it.

### Key Differences from Standard GET

| Aspect | Standard GET | GET FROM REPLICA |
|--------|--------------|------------------|
| Routing | Uses consistent hashing | Direct VM address |
| Replicas | Contacts all N | Contacts 1 specified |
| Quorum | R=2 required | None |
| Selection | Highest LastUpdateTS | N/A (single replica) |
| Use Case | Production | Debugging/verification |

### Use Cases

1. **Verify Replica Consistency**: Fetch same file from all replicas, compare locally
2. **Debug Re-Replication**: Check if new node received replicated file
3. **Inspect After Append**: Verify specific replica has append
4. **Manual Verification**: Check file state on individual VMs

### Network Compatibility

Works with both:
- **Localhost Testing**: `127.0.0.1:5001`, `127.0.0.1:5002`, etc.
- **VM Deployment**: `172.22.156.10:5000`, `172.22.156.11:5000`, etc.

The operation is network-agnostic and uses existing TCP/RPC infrastructure.

***

## Testing Strategy

### Unit Tests (Component Isolation)

1. **Module 1: Membership**
   - Mock gossip messages
   - Test failure detection timeouts
   - Verify SortedIDs correctness

2. **Module 2: Routing**
   - Mock MembershipSnapshot
   - Test hash → successor lookup
   - Verify ring wraparound

3. **Module 3: File Operations**
   - Mock LocalStore
   - Test quorum logic
   - Verify append counter increments

### Integration Tests (Multi-Node)

1. **3-Node Cluster**
   - Start 3 nodes
   - Create file, verify on all 3
   - Kill 1 node, verify re-replication

2. **Concurrent Appends**
   - 2 clients append simultaneously
   - Run merge
   - Verify per-client ordering preserved

3. **Node Join/Leave**
   - Start with 3 nodes
   - Add 4th node
   - Verify rebalancing
   - Remove 1 node
   - Verify cleanup

***

## Implementation Checklist

### Phase 1: Module 1
- [ ] NodeID computation with timestamp
- [ ] Gossip message exchange
- [ ] Failure detection with timeouts
- [ ] SortedIDs computation
- [ ] MembershipSnapshot emission

### Phase 2: Module 2
- [ ] Hash filename to ring position
- [ ] Binary search (lowerBound)
- [ ] Successor selection with wraparound
- [ ] ResolveReplicas function
- [ ] PrimaryOfFile helper
- [ ] IsIntendedForFile helper

### Phase 3: Module 3 - CREATE
- [ ] Initiator: resolve replicas
- [ ] Initiator: parallel RPC fanout
- [ ] Initiator: quorum wait
- [ ] Handler: write file to disk
- [ ] Handler: write metadata

### Phase 4: Module 3 - GET
- [ ] Initiator: fetch metadata
- [ ] Initiator: select freshest replica
- [ ] Initiator: fetch file data
- [ ] Handler: serve file
- [ ] Handler: serve metadata

### Phase 5: Module 3 - APPEND
- [ ] Initiator: maintain append counters
- [ ] Initiator: create append entry
- [ ] Initiator: append to file
- [ ] Initiator: update metadata
- [ ] Handler: append to local file

### Phase 6: Background Services
- [ ] Re-replicate on membership change
- [ ] Primary push logic
- [ ] Follower safe delete
- [ ] Merge: union append entries
- [ ] Merge: sort by (ClientID, Counter)
- [ ] Merge: rebuild canonical file

### Phase 7: CLI
- [ ] create command
- [ ] get command
- [ ] append command
- [ ] ls command
- [ ] liststore command
- [ ] merge command
- [ ] list_mem_ids command

***

## Key Design Decisions

1. **No Checksums**: Simplified - trust network layer
2. **Every Node = Coordinator + Replica**: Symmetric design, no special nodes
3. **Reuse Module 1's SortedIDs**: No duplicate ring construction
4. **Quorum-based**: W=2 writes, R=2 reads for 2-failure tolerance
5. **Per-client counters**: Simple append ordering without complex vector clocks
6. **Append-only metadata**: FileMeta.Appends log preserves history
7. **Single port server**: Unified handler for all message types

This design is **simple, testable, and correct** for a 10-node distributed file system with 2-failure tolerance.

[1](https://www.dremio.com/wiki/distributed-file-system/)
[2](https://www.geeksforgeeks.org/system-design/distributed-coordination-based-systems/)
[3](https://arxiv.org/pdf/2403.15701.pdf)
[4](https://hadoop.apache.org/docs/r1.2.1/hdfs_design.html)
[5](https://www.weka.io/learn/guide/distributed-file-systems/distributed-file-system/)
[6](https://www.systemdesignhandbook.com/blog/exploring-distributed-file-systems/)
[7](https://www.nutanix.com/info/distributed-file-systems)
[8](https://www.cohesity.com/glossary/distributed-file-system/)