# HyDFS File Operations Module Documentation

## Overview

The File Operations module is the core component of HyDFS Module 3 that implements distributed file operations with consistency guarantees. This module includes CREATE, GET, and APPEND operations that ensure files are created, retrieved, and modified across multiple replicas with proper quorum-based consensus, duplicate file prevention, freshness-based replica selection, and eventual consistency.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Component Breakdown](#component-breakdown)
3. [Data Flow](#data-flow)
4. [Implementation Details](#implementation-details)
5. [Error Handling](#error-handling)
6. [Integration Points](#integration-points)
7. [Configuration](#configuration)
8. [Testing & Debugging](#testing--debugging)
9. [GET Operation Documentation](#get-operation-documentation)
10. [APPEND Operation Documentation](#append-operation-documentation)
11. [Performance Analysis](#performance-analysis)
12. [Future Enhancements](#future-enhancements)

## Architecture Overview

The File Operations module follows a **coordinator-replica pattern** with the following key principles:

- **Distributed Consensus**: Uses quorum-based replication (N=3, W=2, R=2)
- **Consistent Hashing**: Files are placed on replicas using consistent hashing
- **Hybrid Communication**: TCP for file operations, UDP for gossip
- **Local Storage**: Each node maintains its own file system
- **Duplicate Prevention**: Files cannot be created if they already exist
- **Freshness Selection**: GET operations select the replica with the highest LastUpdateTS
- **File Reconstruction**: Each replica reconstructs complete files locally before sending
- **Eventual Consistency**: APPEND operations maintain per-client ordering and eventual consistency
- **Local Metadata Updates**: Each replica handles its own metadata updates independently

### High-Level Architecture

#### CREATE Operation Flow
1. Coordinator computes file hash and resolves replica locations
2. Coordinator sends CREATE requests to all replicas via TCP
3. Each replica checks if file exists, writes file data and metadata if not
4. Coordinator collects responses and checks quorum (W=2 successes)
5. Returns success if quorum met, error otherwise

#### GET Operation Flow
1. Coordinator computes file hash and resolves replica locations
2. Coordinator sends GET requests to all replicas via TCP in parallel
3. Each replica reads metadata, reconstructs complete file with appends
4. Each replica returns complete file data with LastUpdateTS
5. Coordinator selects replica with highest LastUpdateTS
6. Returns file data from selected replica

#### APPEND Operation Flow
1. Coordinator computes file hash and resolves replica locations
2. Coordinator generates unique timestamp and client ID
3. Coordinator sends APPEND requests to all replicas via TCP
4. Each replica writes append data to separate file and updates local metadata
5. Coordinator collects responses and checks quorum (W=2 successes)
6. Returns success if quorum met, error otherwise

## Component Breakdown

### 1. CreateCoordinator (`create.go`)

**Purpose**: Orchestrates the distributed CREATE operation from the client side.

**Key Responsibilities**:
- Resolve replica locations using consistent hashing
- Send CREATE requests to all replicas
- Collect responses and enforce quorum
- Handle failures and retries

**Core Functions**:

```go
type CreateCoordinator struct {
    routingManager *routing.RoutingManager  // Module 2 integration
    rpcClient      *RPCClient               // TCP communication
    logger         *logger.Logger
}

func (cc *CreateCoordinator) CreateFile(filename string, data []byte) error
```

**Algorithm**:
1. Compute file hash using consistent hashing
2. Check if membership ring is empty
3. Resolve replica locations (N=3 replicas)
4. Send CREATE requests to ALL replicas via TCP
5. Collect responses and count successes
6. Check quorum: require W=2 successes out of N=3 replicas
7. Return success if quorum met, error otherwise

### 2. CreateHandler (`create.go`)

**Purpose**: Handles incoming CREATE requests at the replica level.

**Key Responsibilities**:
- Check if file already exists locally
- Prevent duplicate file creation
- Write file data and metadata to disk
- Return success/failure response

**Core Functions**:

```go
type CreateHandler struct {
    localStore LocalStore
    logger     *logger.Logger
}

func (ch *CreateHandler) HandleCreateFile(req CreateFileReq) CreateFileResp
```

**Algorithm**:
1. Check if file exists using `localStore.FileExists()`
2. If file exists, return error response
3. If file doesn't exist:
   - Write file data to disk using `localStore.WriteFile()`
   - Create and write metadata using `localStore.WriteMeta()`
   - Return success response

### 3. GetCoordinator (`get.go`)

**Purpose**: Orchestrates the distributed GET operation from the client side.

**Key Responsibilities**:
- Resolve replica locations using consistent hashing
- Send GET requests to all replicas in parallel
- Collect responses and select freshest copy
- Handle failures gracefully

**Core Functions**:

```go
type GetCoordinator struct {
    routingManager *routing.RoutingManager
    rpcClient      *RPCClient
    localStore     LocalStore  // For saving files locally
    logger         *logger.Logger
}

func (gc *GetCoordinator) GetFile(filename string) ([]byte, error)
```

**Algorithm**:
1. Compute file hash using consistent hashing
2. Check if membership ring is empty
3. Resolve replica locations (N=3 replicas)
4. Send GET requests to ALL replicas via TCP in parallel
5. Collect responses and filter successful ones
6. Select replica with highest LastUpdateTS
7. Return file data from selected replica

### 4. GetHandler (`get.go`)

**Purpose**: Handles incoming GET requests at the replica level.

**Key Responsibilities**:
- Check if file exists locally
- Read file metadata and original data
- Reconstruct complete file with append ordering
- Return complete file with metadata

**Core Functions**:

```go
type GetHandler struct {
    localStore LocalStore
    logger     *logger.Logger
}

func (gh *GetHandler) HandleGetFile(req GetFileReq) GetFileResp
```

**Algorithm**:
1. Check if file exists using `localStore.FileExists()`
2. If file doesn't exist, return error response
3. If file exists:
   - Read metadata using `localStore.ReadMeta()`
   - Read original file data using `localStore.ReadFile()`
   - Reconstruct complete file with append ordering
   - Return success response with complete file and metadata

### 5. AppendCoordinator (`append.go`)

**Purpose**: Orchestrates the distributed APPEND operation from the client side.

**Key Responsibilities**:
- Resolve replica locations using consistent hashing
- Generate unique timestamp and client ID
- Send APPEND requests to all replicas
- Collect responses and enforce quorum
- Handle failures gracefully

**Core Functions**:

```go
type AppendCoordinator struct {
    routingManager *routing.RoutingManager
    rpcClient      *RPCClient
    logger         *logger.Logger
}

func (ac *AppendCoordinator) AppendFile(filename string, data []byte) error
```

**Algorithm**:
1. Compute file hash using consistent hashing
2. Check if membership ring is empty
3. Resolve replica locations (N=3 replicas)
4. Generate unique timestamp for this append request
5. Create append filename and client ID
6. Send APPEND requests to ALL replicas via TCP
7. Collect responses and count successes
8. Check quorum: require W=2 successes out of N=3 replicas
9. Return success if quorum met, error otherwise

### 6. AppendHandler (`append.go`)

**Purpose**: Handles incoming APPEND requests at the replica level.

**Key Responsibilities**:
- Check if original file exists locally
- Write append data to separate append file
- Read current local metadata
- Update local metadata with new append entry
- Write updated metadata locally

**Core Functions**:

```go
type AppendHandler struct {
    localStore LocalStore
    logger     *logger.Logger
}

func (ah *AppendHandler) HandleAppendFile(req AppendFileReq) AppendFileResp
```

**Algorithm**:
1. Check if original file exists using `localStore.FileExists()`
2. If file doesn't exist, return error response
3. Write append data to separate append file using `localStore.WriteAppendFile()`
4. Read current local metadata using `localStore.ReadMeta()`
5. Create append entry with ClientID, Timestamp, Offset, Length, AppendFile
6. Update local metadata: append to Appends array, add to Length, update LastUpdateTS
7. Write updated metadata locally using `localStore.WriteMeta()`
8. Return success response

### 7. RPCClient (`rpc.go`)

**Purpose**: Handles TCP-based communication between coordinator and replicas for CREATE, GET, and APPEND operations.

**Key Responsibilities**:
- Establish TCP connections to replicas
- Send JSON-encoded requests
- Receive and parse JSON responses
- Handle connection failures

**Core Functions**:

```go
type RPCClient struct {
    tcpServer *network.TCPServer
    logger    *logger.Logger
}

func (c *RPCClient) SendCreateFileRPC(endpoint routing.Endpoint, req CreateFileReq) CreateFileResp
func (c *RPCClient) SendGetFileRPC(endpoint routing.Endpoint, req GetFileReq) GetFileResp
func (c *RPCClient) SendAppendFileRPC(endpoint routing.Endpoint, req AppendFileReq) AppendFileResp
```

**Algorithm**:
1. Calculate TCP port (UDP port + 1000)
2. Establish TCP connection to replica
3. Encode request as JSON and send
4. Decode response from JSON
5. Close connection and return response

### 8. FileSystemHandler (`handler.go`)

**Purpose**: Routes incoming TCP connections to appropriate handlers for CREATE, GET, and APPEND operations.

**Key Responsibilities**:
- Accept TCP connections
- Parse incoming JSON requests
- Route requests to correct handlers
- Send responses back to clients

**Core Functions**:

```go
type FileSystemHandler struct {
    createHandler *CreateHandler
    getHandler    *GetHandler
    appendHandler *AppendHandler
    localStore    LocalStore
    logger        *logger.Logger
}

func (h *FileSystemHandler) HandleTCPConnection(conn net.Conn)
```

**Algorithm**:
1. Accept TCP connection
2. Create JSON decoder/encoder
3. Read raw JSON message
4. Determine message type based on fields:
   - Has `data` field + `timestamp` + `append_filename` → APPEND_FILE request
   - Has `data` field only → CREATE_FILE request
   - Has `file_id` field only → GET_FILE request
   - Has `file_id` + other fields → Legacy READ_FILE request
5. Route to appropriate handler
6. Send response back
7. Close connection

### 9. DiskStore (`storage.go`)

**Purpose**: Implements local file system operations including append file management.

**Key Responsibilities**:
- Create node-specific storage directories
- Write/read file data and metadata
- Write/read append file data
- Check file existence
- Manage file operations atomically

**Core Functions**:

```go
type DiskStore struct {
    baseDir string  // Node-specific directory
    logger  *logger.Logger
}

func (ds *DiskStore) WriteFile(fileID string, data []byte) error
func (ds *DiskStore) ReadFile(fileID string) ([]byte, error)
func (ds *DiskStore) FileExists(fileID string) bool
func (ds *DiskStore) WriteMeta(fileID string, meta FileMeta) error
func (ds *DiskStore) ReadMeta(fileID string) (FileMeta, error)
func (ds *DiskStore) WriteAppendFile(appendFileID string, data []byte) error
func (ds *DiskStore) ReadAppendFile(appendFileID string) ([]byte, error)
func (ds *DiskStore) AppendFileExists(appendFileID string) bool
func (ds *DiskStore) ListAppendFiles(originalFileID string) []string
```

**Storage Structure**:
```
storage/
├── 127.0.0.1_5001/
│   ├── file1.txt.data
│   ├── file1.txt.meta
│   ├── file1.txt_client_1234567890_1234567890.data
│   ├── file1.txt_client_1234567891_1234567891.data
│   ├── file2.txt.data
│   └── file2.txt.meta
├── 127.0.0.1_5002/
│   └── ...
└── 127.0.0.1_5003/
    └── ...
```

### 10. FileSystem (`filesystem.go`)

**Purpose**: Main orchestrator that wires all components together for CREATE, GET, and APPEND operations.

**Key Responsibilities**:
- Initialize all components
- Provide public API for file operations
- Manage TCP server lifecycle
- Integrate with other modules

**Core Functions**:

```go
type FileSystem struct {
    createCoordinator *CreateCoordinator
    getCoordinator    *GetCoordinator
    appendCoordinator *AppendCoordinator
    handler           *FileSystemHandler
    localStore        LocalStore
    routingManager    *routing.RoutingManager
    tcpServer         *network.TCPServer
    logger            *logger.Logger
}

func NewFileSystem(udpServer *network.UDPServer, nodeIDStr string, logger *logger.Logger) *FileSystem
func (fs *FileSystem) CreateFile(filename string, data []byte) error
func (fs *FileSystem) GetFile(filename string) ([]byte, error)
func (fs *FileSystem) AppendFile(filename string, data []byte) error
```

## Data Flow

### Complete CREATE Operation Flow

1. CLI Client calls `CreateFile("test.txt", data)`
2. FileSystem delegates to CreateCoordinator
3. CreateCoordinator resolves replica locations using consistent hashing
4. CreateCoordinator sends CREATE requests to all replicas via TCP
5. Each replica checks if file exists, writes file + metadata if not
6. Each replica returns success/failure response
7. CreateCoordinator collects responses and checks quorum (W=2 successes)
8. Returns success if quorum met, error otherwise

### Complete GET Operation Flow

1. CLI Client calls `GetFile("test.txt")`
2. FileSystem delegates to GetCoordinator
3. GetCoordinator resolves replica locations using consistent hashing
4. GetCoordinator sends GET requests to all replicas via TCP in parallel
5. Each replica reads metadata + original data, reconstructs complete file
6. Each replica returns complete file data with LastUpdateTS
7. GetCoordinator selects replica with highest LastUpdateTS
8. Returns file data from selected replica

### Complete APPEND Operation Flow

1. CLI Client calls `AppendFile("test.txt", data)`
2. FileSystem delegates to AppendCoordinator
3. AppendCoordinator resolves replica locations using consistent hashing
4. AppendCoordinator generates unique timestamp and client ID
5. AppendCoordinator sends APPEND requests to all replicas via TCP
6. Each replica writes append data to separate file and updates local metadata
7. Each replica returns success/failure response
8. AppendCoordinator collects responses and checks quorum (W=2 successes)
9. Returns success if quorum met, error otherwise

### Duplicate File Prevention Flow

1. CLI Client calls `CreateFile("existing.txt", data)`
2. FileSystem delegates to CreateCoordinator
3. CreateCoordinator sends CREATE requests to all replicas
4. Each replica checks if file exists → returns "file already exists" error
5. CreateCoordinator collects responses (all failures)
6. CreateCoordinator checks quorum (0/3 successes < 2)
7. Returns error: "file already exists"

## Implementation Details

### Message Types (`types.go`)

```go
// CREATE operation messages
type CreateFileReq struct {
    FileID string `json:"file_id"`  // Filename
    Data   []byte `json:"data"`     // File content
}

type CreateFileResp struct {
    OK  bool   `json:"ok"`           // Success/failure
    Err string `json:"err,omitempty"` // Error message if failed
}

// GET operation messages
type GetFileReq struct {
    FileID string `json:"file_id"`
}

type GetFileResp struct {
    OK           bool   `json:"ok"`
    Data         []byte `json:"data,omitempty"`
    LastUpdateTS int64  `json:"last_update_ts,omitempty"`
    FileLength   int64  `json:"file_length,omitempty"`
    AppendCount  int    `json:"append_count,omitempty"`
    Err          string `json:"err,omitempty"`
}

// APPEND operation messages
type AppendFileReq struct {
    FileID        string `json:"file_id"`
    Data          []byte `json:"data"`
    Timestamp     int64  `json:"timestamp"`
    AppendFilename string `json:"append_filename"`
    ClientID      string `json:"client_id"`
}

type AppendFileResp struct {
    OK  bool   `json:"ok"`
    Err string `json:"err,omitempty"`
}

// File metadata stored on each replica
type FileMeta struct {
    FileID       string        `json:"file_id"`
    Length       int64         `json:"length"`
    Appends      []AppendEntry `json:"appends"`
    LastUpdateTS int64         `json:"last_update_ts"`
}

// Append entry for tracking individual appends
type AppendEntry struct {
    AppendID   string `json:"append_id"`
    ClientID   string `json:"client_id"`
    Timestamp  int64  `json:"timestamp"`
    Offset     int64  `json:"offset"`
    Length     int64  `json:"length"`
    AppendFile string `json:"append_file"`
}
```

### Port Configuration

- **UDP Port**: Used for gossip protocol (Module 1)
- **TCP Port**: UDP Port + 1000 (used for file operations)
- **Example**: Node on UDP port 5001 uses TCP port 6001

### Quorum Configuration

```go
var DefaultQuorum = Quorum{
    N: 3,  // Total replicas
    R: 2,  // Read quorum
    W: 2,  // Write quorum
}
```

- **N=3**: Total number of replicas
- **W=2**: Minimum replicas that must succeed for write operations
- **R=2**: Minimum replicas that must respond for read operations

### File Storage Format

Each file is stored as multiple files:
- **`filename.data`**: Contains the original file content
- **`filename.meta`**: Contains JSON metadata with append entries
- **`filename_clientID_timestamp.data`**: Contains individual append data

Example metadata:
```json
{
    "file_id": "test.txt",
    "length": 1048789,
    "appends": [
        {
            "append_id": "client_1234567890_1234567890",
            "client_id": "client_1234567890",
            "timestamp": 1234567890,
            "offset": 1048576,
            "length": 75,
            "append_file": "test.txt_client_1234567890_1234567890"
        }
    ],
    "last_update_ts": 1761344988
}
```

## Error Handling

### Error Types and Handling

1. **File Already Exists**
   - **Detection**: `localStore.FileExists()` returns true
   - **Response**: `CreateFileResp{OK: false, Err: "file already exists"}`
   - **Coordinator Action**: Count as failure, check quorum

2. **Network Failures**
   - **Detection**: TCP connection fails or timeout
   - **Response**: `CreateFileResp{OK: false, Err: "connection failed"}`
   - **Coordinator Action**: Count as failure, check quorum

3. **Disk Write Failures**
   - **Detection**: `os.WriteFile()` returns error
   - **Response**: `CreateFileResp{OK: false, Err: "disk write failed"}`
   - **Coordinator Action**: Count as failure, check quorum

4. **Quorum Not Met**
   - **Detection**: Success count < W (write quorum)
   - **Response**: Return error to client
   - **Example**: Only 1/3 replicas succeed, need 2/3

5. **Original File Not Found (APPEND)**
   - **Detection**: `localStore.FileExists()` returns false
   - **Response**: `AppendFileResp{OK: false, Err: "original file not found"}`
   - **Coordinator Action**: Count as failure, check quorum

6. **Metadata Read Failure (APPEND)**
   - **Detection**: `localStore.ReadMeta()` returns error
   - **Response**: `AppendFileResp{OK: false, Err: "metadata read failed"}`
   - **Coordinator Action**: Count as failure, check quorum

7. **Metadata Write Failure (APPEND)**
   - **Detection**: `localStore.WriteMeta()` returns error
   - **Response**: `AppendFileResp{OK: false, Err: "metadata write failed"}`
   - **Coordinator Action**: Count as failure, check quorum

### Error Recovery

- **No Retries**: CREATE operations are not retried (idempotent)
- **Graceful Degradation**: System continues operating with fewer replicas
- **Logging**: All errors are logged with context for debugging

## Integration Points

### Module 1 Integration (Membership)

```go
// Subscribe to membership changes
func (fs *FileSystem) SubscribeToMembershipChanges(gossipNode *membership.GossipNode) {
    fs.routingManager.SubscribeToMembershipChanges(gossipNode)
}
```

- **Membership Updates**: Routing manager receives membership changes via channels
- **Ring Updates**: Consistent hash ring is updated when nodes join/leave
- **Replica Resolution**: New replica locations are computed automatically

### Module 2 Integration (Routing)

```go
// Get replica locations for a file
replicaIDs, endpoints := cc.routingManager.GetReplicas(filename)
```

- **Consistent Hashing**: Files are mapped to replicas using SHA1 hash
- **Ring Management**: Routing manager maintains sorted list of alive nodes
- **Replica Selection**: First N successors are selected as replicas

### Network Integration

```go
// TCP server for file operations
tcpServer := network.NewTCPServer(tcpPort, logger)

// UDP server for gossip (handled by Module 1)
udpServer := network.NewUDPServer(udpPort)
```

- **Hybrid Communication**: TCP for file operations, UDP for gossip
- **Port Management**: TCP port = UDP port + 1000
- **Connection Handling**: Each TCP connection handles one request-response pair

## Configuration

### Environment Variables

- **Storage Directory**: `./storage` (configurable)
- **Log Directory**: `./logs` (configurable)
- **TCP Port Offset**: +1000 from UDP port (hardcoded)

### Node Configuration

```go
// Node ID format: "IP:Port:Timestamp"
nodeID := "127.0.0.1:5001:1703123456"

// Storage directory: "storage/IP_PORT/"
storageDir := "storage/127.0.0.1_5001"

// TCP port: UDP port + 1000
tcpPort := 5001 + 1000  // = 6001
```

### Quorum Configuration

```go
// Default quorum settings
quorum := Quorum{
    N: 3,  // Total replicas
    R: 2,  // Read quorum
    W: 2,  // Write quorum
}
```

## Testing & Debugging

### Logging

All operations are logged with structured format:
```
[timestamp] [duration] [node_id] [event_type] [message]
```

**Key Log Events**:

**CREATE Operations**:
- `CREATE_START`: Coordinator begins CREATE operation
- `CREATE_REPLICA_SUCCESS`: Replica successfully created file
- `CREATE_REPLICA_FAILED`: Replica failed to create file
- `CREATE_SUCCESS`: Coordinator completed CREATE operation
- `CREATE_QUORUM_FAILED`: Quorum not met
- `CREATE_FILE_EXISTS`: File already exists on replica
- `TCP_CREATE_REQUEST`: Received CREATE request via TCP

**GET Operations**:
- `GET_START`: Coordinator begins GET operation
- `GET_REPLICA_SUCCESS`: Replica successfully returned file
- `GET_REPLICA_FAILED`: Replica failed to return file
- `GET_SELECTED_REPLICA`: Coordinator selected freshest replica
- `GET_SUCCESS`: Coordinator completed GET operation
- `GET_FILE_NOT_FOUND`: File not found on replica
- `GET_FILE_SUCCESS`: Replica successfully reconstructed file
- `TCP_GET_FILE_REQUEST`: Received GET request via TCP

**APPEND Operations**:
- `APPEND_START`: Coordinator begins APPEND operation
- `APPEND_REPLICA_SUCCESS`: Replica successfully appended data
- `APPEND_REPLICA_FAILED`: Replica failed to append data
- `APPEND_SUCCESS`: Coordinator completed APPEND operation
- `APPEND_QUORUM_FAILED`: Quorum not met for append
- `APPEND_FILE_NOT_FOUND`: Original file not found on replica
- `APPEND_FILE_SUCCESS`: Replica successfully created append file and updated metadata
- `TCP_APPEND_REQUEST`: Received APPEND request via TCP

**Common Events**:
- `TCP_RESPONSE_SENT`: Sent response via TCP
- `RPC_SEND_GET_FILE_TCP`: Sending GET request via TCP
- `RPC_RECEIVED_RESPONSE`: Received response from replica

### Testing Commands

```bash
# Start introducer
./hydfs -id="127.0.0.1:5000:1703123456" -port=5000 -introducer=true

# Start nodes
./hydfs -id="127.0.0.1:5001:1703123457" -port=5001 -introducer=false -introducer-host=127.0.0.1 -introducer-port=5000
./hydfs -id="127.0.0.1:5002:1703123458" -port=5002 -introducer=false -introducer-host=127.0.0.1 -introducer-port=5000
./hydfs -id="127.0.0.1:5003:1703123459" -port=5003 -introducer=false -introducer-host=127.0.0.1 -introducer-port=5000

# Test CREATE operation
> join
> create test_10mb.txt remote_file.txt

# Test APPEND operation
> append append1.txt remote_file.txt
> append append2.txt remote_file.txt
> append append3.txt remote_file.txt

# Test GET operation
> get remote_file.txt localcopy.txt
```

### Debugging Tips

1. **Check Logs**: Each node logs to its own file in `logs/`
2. **Verify Storage**: Check `storage/IP_PORT/` directories for files
3. **Network Issues**: Look for `RPC_CONNECT_ERROR` or `TCP_DECODE_ERROR`
4. **Quorum Issues**: Look for `CREATE_QUORUM_FAILED` events
5. **File Conflicts**: Look for `CREATE_FILE_EXISTS` events

### Common Issues

**CREATE Operation Issues**:
1. **"Ring is empty"**: Membership not established, run `join` command
2. **"Quorum not met"**: Not enough replicas available or responding
3. **"File already exists"**: Trying to create duplicate file
4. **"Connection failed"**: Network issues or replica not running
5. **"TCP decode error"**: JSON parsing issues in message handling

**GET Operation Issues**:
1. **"File not found on any replica"**: File doesn't exist in the system
2. **"Ring is empty"**: Membership not established, run `join` command
3. **"No replicas found"**: Consistent hashing couldn't find replicas
4. **"Failed to reconstruct file"**: Metadata corruption or append issues
5. **"Connection failed"**: Network issues or replica not running

**APPEND Operation Issues**:
1. **"Original file not found"**: Trying to append to non-existent file
2. **"Ring is empty"**: Membership not established, run `join` command
3. **"Quorum not met"**: Not enough replicas available or responding
4. **"Metadata read failed"**: Corrupted metadata on replica
5. **"Metadata write failed"**: Disk write issues on replica
6. **"Connection failed"**: Network issues or replica not running

## APPEND Operation Documentation

### Overview

The APPEND operation implements distributed file appending with eventual consistency guarantees. This implementation uses a **local metadata update approach** where each replica handles its own metadata updates independently, ensuring per-client append ordering and eventual consistency across all replicas.

### Key Design Principles

1. **Local Metadata Updates**: Each replica updates its own metadata independently
2. **Per-Client Ordering**: Timestamps ensure ordering within the same client
3. **Eventual Consistency**: All replicas eventually converge to identical state
4. **Separate Append Files**: Each append is stored in its own file
5. **Quorum-Based Writes**: Requires W replicas to succeed before completion

### Append File Naming Convention

Append files follow the naming pattern: `{original_filename}_{clientID}_{timestamp}.data`

Example: `test.txt_client_1761353116237709000_1761353116237708000.data`

### Metadata Accumulation Algorithm

The `HandleAppendFile` function implements the core metadata update logic:

```go
func (ah *AppendHandler) HandleAppendFile(req AppendFileReq) AppendFileResp {
    // 1. Check if original file exists
    if !ah.localStore.FileExists(req.FileID) {
        return AppendFileResp{OK: false, Err: "original file not found"}
    }
    
    // 2. Write append data to separate append file
    err := ah.localStore.WriteAppendFile(req.AppendFilename, req.Data)
    if err != nil {
        return AppendFileResp{OK: false, Err: err.Error()}
    }
    
    // 3. Read current local metadata
    currentMeta, err := ah.localStore.ReadMeta(req.FileID)
    if err != nil {
        return AppendFileResp{OK: false, Err: err.Error()}
    }
    
    // 4. Create append entry
    appendEntry := AppendEntry{
        AppendID:   fmt.Sprintf("%s_%d", req.ClientID, req.Timestamp),
        ClientID:   req.ClientID,
        Timestamp:  req.Timestamp,
        Offset:     currentMeta.Length, // Use local metadata length
        Length:     int64(len(req.Data)),
        AppendFile: req.AppendFilename,
    }
    
    // 5. Update local metadata
    currentMeta.Appends = append(currentMeta.Appends, appendEntry)
    currentMeta.Length += int64(len(req.Data))
    currentMeta.LastUpdateTS = time.Now().Unix()
    
    // 6. Write updated metadata locally
    err = ah.localStore.WriteMeta(req.FileID, currentMeta)
    if err != nil {
        return AppendFileResp{OK: false, Err: err.Error()}
    }
    
    return AppendFileResp{OK: true}
}
```

### Per-Client Ordering Guarantee

The system guarantees per-client append ordering through:

1. **Coordinator-Generated Timestamps**: Each append gets a unique timestamp from the coordinator
2. **Client ID Tracking**: Each append is associated with a client ID
3. **Timestamp-Based Sorting**: During file reconstruction, appends are sorted by (ClientID, Timestamp)

### Eventual Consistency Mechanism

The system achieves eventual consistency through:

1. **Independent Metadata Updates**: Each replica updates its metadata independently
2. **Consistent Append Tracking**: All replicas receive the same ClientID and Timestamp
3. **Future Merge Operation**: Background merge will reconcile differences between replicas

### File Reconstruction with Appends

The GET operation reconstructs complete files by:

1. Reading original file data
2. Reading metadata with append entries
3. Sorting appends by (ClientID, Timestamp)
4. Reading each append file and appending to original data
5. Returning complete reconstructed file

### Error Handling

#### Original File Not Found
- **Detection**: `localStore.FileExists()` returns false
- **Response**: `AppendFileResp{OK: false, Err: "original file not found"}`
- **Coordinator Action**: Count as failure, check quorum

#### Metadata Read Failure
- **Detection**: `localStore.ReadMeta()` returns error
- **Response**: `AppendFileResp{OK: false, Err: "metadata read failed"}`
- **Coordinator Action**: Count as failure, check quorum

#### Metadata Write Failure
- **Detection**: `localStore.WriteMeta()` returns error
- **Response**: `AppendFileResp{OK: false, Err: "metadata write failed"}`
- **Coordinator Action**: Count as failure, check quorum

### Performance Characteristics

#### Latency
- **Parallel Requests**: All replicas contacted simultaneously
- **Local Metadata Updates**: No centralized metadata management
- **Network Bound**: Limited by slowest replica response

#### Throughput
- **Quorum-Based**: Requires W replicas to succeed
- **Independent Processing**: Each replica processes independently
- **No Centralized Bottlenecks**: No single point of failure

#### Scalability
- **Replica Count**: Fixed at N=3 (configurable)
- **Append File Size**: Limited by memory and network capacity
- **Metadata Growth**: Append entries accumulate over time

### Testing & Validation

#### Test Scenarios

1. **Basic APPEND**: Append data to existing file
2. **Multiple Appends**: Append multiple times to same file
3. **Per-Client Ordering**: Verify ordering within same client
4. **Original File Not Found**: Attempt to append to non-existent file
5. **Quorum Failures**: Some replicas fail, others succeed

#### Log Events

**Key Log Events for APPEND Operations**:
- `APPEND_START`: Coordinator begins APPEND operation
- `APPEND_REPLICA_SUCCESS`: Replica successfully appended data
- `APPEND_REPLICA_FAILED`: Replica failed to append data
- `APPEND_SUCCESS`: Coordinator completed APPEND operation
- `APPEND_QUORUM_FAILED`: Quorum not met for append
- `APPEND_FILE_NOT_FOUND`: Original file not found on replica
- `APPEND_FILE_SUCCESS`: Replica successfully created append file and updated metadata
- `TCP_APPEND_REQUEST`: Received APPEND request via TCP

#### Example Log Output

```
[19:45:16.243] [APPEND_START] Appending to file 'test.txt' (ID=5787706880973229383) on 3 replicas as 'test.txt_client_1761353116237709000_1761353116237708000'
[19:45:16.244] [APPEND_REPLICA_SUCCESS] Replica 1 (NodeID=6688985890421579287) appended successfully to test.txt_client_1761353116237709000_1761353116237708000
[19:45:16.244] [APPEND_REPLICA_SUCCESS] Replica 2 (NodeID=9361107415331390734) appended successfully to test.txt_client_1761353116237709000_1761353116237708000
[19:45:16.245] [APPEND_REPLICA_SUCCESS] Replica 3 (NodeID=13801719715083460484) appended successfully to test.txt_client_1761353116237709000_1761353116237708000
[19:45:16.245] [APPEND_SUCCESS] Appended 75 bytes to 'test.txt' as 'test.txt_client_1761353116237709000_1761353116237708000' (timestamp=1761353116237708000) on 3/3 replicas
```

### CLI Integration

The APPEND operation is integrated into the CLI with the following command:

```bash
> append <localfile> <remotefile>
```

**Example Usage**:
```bash
# Create a file first
> create test_10mb.txt remote_file.txt
Successfully created 'remote_file.txt' (10485760 bytes)

# Append data to the file
> append append1.txt remote_file.txt
Successfully appended 'append1.txt' (75 bytes) -> 'remote_file.txt'

# Append more data
> append append2.txt remote_file.txt
Successfully appended 'append2.txt' (65 bytes) -> 'remote_file.txt'

# Get the complete file
> get remote_file.txt localcopy.txt
Successfully retrieved 'remote_file.txt' (10485900 bytes) -> 'localcopy.txt'
```

### Comparison with Traditional Append Systems

| Aspect | Traditional Append | HyDFS APPEND |
|--------|-------------------|--------------|
| **Metadata Management** | Centralized | Local per replica |
| **Consistency** | Strong | Eventual |
| **Ordering** | Global | Per-client |
| **Fault Tolerance** | Single point of failure | Distributed |
| **Merge Operation** | Not needed | Required for convergence |

## Performance Considerations

### File Size Limits

- **TCP Buffer**: Limited by TCP buffer sizes
- **Memory Usage**: Large files are loaded entirely into memory
- **Network Timeout**: No explicit timeouts (relies on TCP defaults)

### Scalability

- **Replica Count**: Fixed at N=3 (configurable)
- **Concurrent Operations**: Each TCP connection handles one operation
- **Storage**: Each node maintains its own file system

### Optimization Opportunities

1. **Chunked Transfer**: For very large files (>100MB)
2. **Connection Pooling**: Reuse TCP connections
3. **Async Operations**: Parallel replica operations
4. **Compression**: Compress file data before transfer

## GET Operation Documentation

### Overview

The GET operation implements distributed file retrieval with freshness-based replica selection. Unlike traditional quorum-based reads, this implementation uses a **replica reconstruction approach** where each replica reconstructs the complete file locally and sends it back to the coordinator, which then selects the freshest copy based on LastUpdateTS.

### Key Design Principles

1. **Parallel Replica Requests**: All replicas are contacted simultaneously
2. **Local File Reconstruction**: Each replica reconstructs the complete file locally
3. **Freshness Selection**: Coordinator selects replica with highest LastUpdateTS
4. **No Quorum Requirement**: Any successful replica response is sufficient
5. **Client Append Ordering**: Maintains per-client append ordering during reconstruction

### File Reconstruction Algorithm

The `reconstructFileWithAppends` function implements the core reconstruction logic:

```go
func (gh *GetHandler) reconstructFileWithAppends(originalData []byte, appends []AppendEntry) ([]byte, error) {
    if len(appends) == 0 {
        return originalData, nil
    }

    // Sort appends by (ClientID, Counter) to maintain per-client ordering
    sortedAppends := make([]AppendEntry, len(appends))
    copy(sortedAppends, appends)

    sort.Slice(sortedAppends, func(i, j int) bool {
        if sortedAppends[i].ClientID == sortedAppends[j].ClientID {
            return sortedAppends[i].Counter < sortedAppends[j].Counter
        }
        return sortedAppends[i].ClientID < sortedAppends[j].ClientID
    })

    // Start with original data
    completeFile := make([]byte, len(originalData))
    copy(completeFile, originalData)

    // Apply appends in order
    for _, appendEntry := range sortedAppends {
        appendData := []byte(fmt.Sprintf("APPEND_%s_%d", appendEntry.ClientID, appendEntry.Counter))
        completeFile = append(completeFile, appendData...)
    }

    return completeFile, nil
}
```

### LastUpdateTS Mechanism

The LastUpdateTS field ensures freshness selection:

1. **CREATE Operations**: Set LastUpdateTS to current timestamp
2. **APPEND Operations**: Update LastUpdateTS on each append
3. **GET Operations**: Compare LastUpdateTS across replicas
4. **Selection**: Choose replica with highest LastUpdateTS

### Error Handling

#### File Not Found
- **Detection**: `localStore.FileExists()` returns false
- **Response**: `GetFileResp{OK: false, Err: "file not found"}`
- **Coordinator Action**: Count as failure, continue with other replicas

#### Metadata Corruption
- **Detection**: `localStore.ReadMeta()` returns error
- **Response**: `GetFileResp{OK: false, Err: "metadata not found"}`
- **Coordinator Action**: Count as failure, continue with other replicas

#### File Reconstruction Failure
- **Detection**: `reconstructFileWithAppends()` returns error
- **Response**: `GetFileResp{OK: false, Err: "failed to reconstruct file"}`
- **Coordinator Action**: Count as failure, continue with other replicas

#### No Successful Replicas
- **Detection**: All replicas fail or return errors
- **Response**: Return error to client
- **Example**: All 3 replicas fail, no file data available

### Performance Characteristics

#### Latency
- **Parallel Requests**: All replicas contacted simultaneously
- **Network Bound**: Limited by slowest replica response
- **Reconstruction Time**: Minimal overhead for files without appends

#### Throughput
- **No Quorum Wait**: First successful response can be used
- **Bandwidth**: Each replica sends complete file
- **Memory**: Complete file loaded into memory per replica

#### Scalability
- **Replica Count**: Fixed at N=3 (configurable)
- **File Size**: Limited by memory and network capacity
- **Concurrent Operations**: Each TCP connection handles one operation

### Testing & Validation

#### Test Scenarios

1. **Basic GET**: Retrieve file created with CREATE operation
2. **File Not Found**: Attempt to get non-existent file
3. **Partial Failures**: Some replicas fail, others succeed
4. **All Failures**: All replicas fail
5. **Freshness Selection**: Files with different LastUpdateTS values

#### Log Events

**Key Log Events for GET Operations**:
- `GET_START`: Coordinator begins GET operation
- `GET_REPLICA_SUCCESS`: Replica successfully returned file
- `GET_REPLICA_FAILED`: Replica failed to return file
- `GET_SELECTED_REPLICA`: Coordinator selected freshest replica
- `GET_SUCCESS`: Coordinator completed GET operation
- `GET_FILE_NOT_FOUND`: File not found on replica
- `GET_FILE_SUCCESS`: Replica successfully reconstructed file
- `TCP_GET_FILE_REQUEST`: Received GET request via TCP

#### Example Log Output

```
[18:25:31.362] [GET_START] Getting file 'test.txt' (ID=6955969135333503704) from 3 replicas
[18:25:31.440] [GET_REPLICA_SUCCESS] Replica 1 (NodeID=9361107415331390734) returned file (length=10485760, appends=0)
[18:25:31.506] [GET_REPLICA_SUCCESS] Replica 2 (NodeID=13801719715083460484) returned file (length=10485760, appends=0)
[18:25:31.567] [GET_REPLICA_SUCCESS] Replica 3 (NodeID=13955407534250859226) returned file (length=10485760, appends=0)
[18:25:31.567] [GET_SELECTED_REPLICA] Selected replica with LastUpdateTS=1761348287, length=10485760, appends=0
[18:25:31.567] [GET_SUCCESS] Retrieved file 'test.txt' (10485760 bytes, 0 appends) from 3/3 replicas
```

### CLI Integration

The GET operation is integrated into the CLI with the following command:

```bash
> get <remotefile> <localfile>
```

**Example Usage**:
```bash
# Create a file first
> create test_10mb.txt remote_file.txt
Successfully created 'remote_file.txt' (10485760 bytes)

# Get the file back
> get remote_file.txt localcopy.txt
Successfully retrieved 'remote_file.txt' (10485760 bytes) -> 'localcopy.txt'
```

### Comparison with Traditional Quorum Reads

| Aspect | Traditional Quorum | HyDFS GET |
|--------|-------------------|-----------|
| **Replica Selection** | Any R replicas | All N replicas |
| **File Reconstruction** | Coordinator | Each replica |
| **Freshness** | No guarantee | LastUpdateTS-based |
| **Latency** | R replicas | Slowest replica |
| **Bandwidth** | R × file_size | N × file_size |
| **Consistency** | Eventual | Eventual + freshness |

## Performance Analysis

### Measured Performance

Based on testing with 10MB files:

- **Total Operation Time**: ~205ms
- **Success Rate**: 100% (3/3 replicas)
- **File Size**: 10,485,760 bytes
- **Network Protocol**: TCP (reliable)
- **Replica Selection**: All replicas had identical LastUpdateTS

### Performance Bottlenecks

1. **Network Latency**: TCP connection establishment
2. **File Size**: Large files require more bandwidth
3. **Memory Usage**: Complete file loaded into memory
4. **Disk I/O**: Reading original file + metadata

### Optimization Opportunities

1. **Chunked Transfer**: For very large files (>100MB)
2. **Connection Pooling**: Reuse TCP connections
3. **Compression**: Compress file data before transfer
4. **Caching**: Cache frequently accessed files
5. **Parallel Processing**: Process multiple files simultaneously

## Re-Replication Service Documentation

### Overview

The Re-Replication Service is a background service that automatically maintains proper file replication across the cluster when membership changes occur. It ensures that files are replicated to new successor nodes and removed from nodes that are no longer intended replicas, maintaining the desired replication factor (N=3) and fault tolerance.

### Key Design Principles

1. **Event-Driven**: Triggered by membership change events, not periodic polling
2. **Primary-Follower Pattern**: Primary replica ensures replication, followers handle cleanup
3. **Single Message Replication**: Sends complete file (base + appends + metadata) in one RPC
4. **Existence Check**: Only replicates files that don't already exist on target replicas
5. **Safe Deletion**: Directly deletes files from non-intended replicas without safety checks
6. **Channel Fan-Out**: Uses routing manager as event distributor to avoid channel contention

### Architecture Overview

#### Channel Subscription Pattern

The re-replication service uses a **fan-out pattern** to avoid channel contention:

```
Membership Module (Module 1)
           ↓ (single channel)
    Routing Manager (Module 2)
           ↓ (fan-out to subscribers)
    Re-Replication Service
```

**Why This Design?**
- **Problem**: Multiple services consuming from same channel causes message loss
- **Solution**: Only routing manager consumes from membership channel, then distributes to subscribers
- **Benefit**: Guaranteed delivery to all services, no message contention

#### Component Integration

```go
// FileSystem integration
func (fs *FileSystem) SubscribeToMembershipChanges(gossipNode *membership.GossipNode) {
    // Only routing manager subscribes to membership changes
    fs.routingManager.SubscribeToMembershipChanges(gossipNode)
    
    // Re-replication service subscribes to routing changes
    fs.reReplicationService.SubscribeToRoutingChanges(fs.routingManager)
}
```

### Core Components

#### 1. ReReplicationService (`rereplication.go`)

**Purpose**: Manages background re-replication tasks triggered by membership changes.

**Key Responsibilities**:
- Subscribe to routing manager's membership changes
- Process all local files for re-replication logic
- Ensure complete replication to successor nodes
- Delete files from non-intended replicas
- Handle file existence checks before replication

**Core Structure**:
```go
type ReReplicationService struct {
    routingManager *routing.RoutingManager
    rpcClient      *RPCClient
    localStore     LocalStore
    logger         *logger.Logger
    selfNodeID     routing.NodeID
    membershipCh   chan membership.MembershipSnapshot  // Internal event channel
    isRunning      bool
    stopChan       chan struct{}
}
```

#### 2. ReplicateHandler (`replicate.go`)

**Purpose**: Handles incoming REPLICATE_FILE requests from other nodes.

**Key Responsibilities**:
- Receive complete file replication requests
- Write base file, append files, and metadata to local storage
- Return success/failure response

**Core Functions**:
```go
type ReplicateHandler struct {
    localStore LocalStore
    logger     *logger.Logger
}

func (rh *ReplicateHandler) HandleReplicateFile(req ReplicateFileReq) ReplicateFileResp
```

#### 3. RPC Extensions (`rpc.go`)

**Purpose**: Extends RPC client to support replication operations.

**New Message Types**:
```go
// REPLICATE operation messages
type ReplicateFileReq struct {
    FileID      string            `json:"file_id"`
    BaseFile    []byte            `json:"base_file"`        // Original file content
    AppendFiles map[string][]byte `json:"append_files"`     // append_filename -> content
    Meta        FileMeta          `json:"meta"`             // Complete metadata
}

type ReplicateFileResp struct {
    OK  bool   `json:"ok"`
    Err string `json:"err,omitempty"`
}
```

### Algorithm Flow

#### 1. Event Triggering

```go
// Membership change detected
func (rr *ReReplicationService) handleMembershipChange(snap membership.MembershipSnapshot) {
    // 1. Wait for gossip convergence (2 seconds)
    time.Sleep(2 * time.Second)
    
    // 2. Get current ring snapshot (already updated by Module 2)
    currentSnap := rr.routingManager.GetCurrentSnapshot()
    
    // 3. Process all local files for this membership change
    rr.processLocalFiles(currentSnap)
}
```

#### 2. File Processing Loop

```go
func (rr *ReReplicationService) processLocalFiles(snap membership.MembershipSnapshot) {
    localFiles := rr.localStore.ListFiles()
    
    for _, fileID := range localFiles {
        // Compute intended replicas with current membership
        intendedIDs, intendedAddrs := rr.routingManager.GetReplicas(fileID)
        
        // Check if current node is the primary replica
        if len(intendedIDs) > 0 && intendedIDs[0] == rr.selfNodeID {
            // Primary's job: ensure all successors have the complete file
            rr.ensureCompleteReplication(fileID, intendedAddrs)
        }
        
        // Check if current node is still an intended replica
        if !rr.isIntendedReplica(intendedIDs) {
            // Follower's job: delete if no longer intended
            rr.directDeleteFile(fileID)
        }
    }
}
```

#### 3. Primary Replica: Complete Replication

```go
func (rr *ReReplicationService) ensureCompleteReplication(fileID string, intendedAddrs []routing.Endpoint) {
    // 1. Read base file data
    baseFileData, err := rr.localStore.ReadFile(fileID)
    if err != nil {
        return // Log error and skip
    }
    
    // 2. Read metadata
    meta, err := rr.localStore.ReadMeta(fileID)
    if err != nil {
        return // Log error and skip
    }
    
    // 3. Read all append files into map
    appendFiles := make(map[string][]byte)
    for _, appendEntry := range meta.Appends {
        appendData, err := rr.localStore.ReadAppendFile(appendEntry.AppendFile)
        if err != nil {
            continue // Skip this append file, continue with others
        }
        appendFiles[appendEntry.AppendFile] = appendData
    }
    
    // 4. Create complete replication request
    replicateReq := ReplicateFileReq{
        FileID:      fileID,
        BaseFile:    baseFileData,
        AppendFiles: appendFiles,
        Meta:        meta,
    }
    
    // 5. Check each intended replica and only replicate if file doesn't exist
    for _, addr := range intendedAddrs {
        if addr.NodeID == rr.selfNodeID {
            continue // Skip self
        }
        
        // Check if file already exists on this replica
        exists := rr.checkFileExistsOnReplica(fileID, addr)
        if exists {
            continue // Skip replication
        }
        
        // File doesn't exist, proceed with replication
        resp := rr.rpcClient.SendReplicateFileRPC(addr, replicateReq)
        // Log success/failure
    }
}
```

#### 4. File Existence Check

```go
func (rr *ReReplicationService) checkFileExistsOnReplica(fileID string, addr routing.Endpoint) bool {
    // Use existing GET request to check if file exists
    getReq := GetFileReq{FileID: fileID}
    getResp := rr.rpcClient.SendGetFileRPC(addr, getReq)
    
    return getResp.OK // File exists if GET succeeds
}
```

#### 5. Follower Replica: Direct Deletion

```go
func (rr *ReReplicationService) directDeleteFile(fileID string) {
    // 1. Delete base file and metadata
    err := rr.localStore.DeleteFile(fileID)
    if err != nil {
        // Log error
    }
    
    // 2. Delete all append files for this file
    appendFiles := rr.localStore.ListAppendFiles(fileID)
    for _, appendFile := range appendFiles {
        err := rr.localStore.DeleteAppendFile(appendFile)
        if err != nil {
            // Log error
        }
    }
}
```

### Channel Subscription Details

#### 1. Membership Channel (Module 1 → Module 2)

**Source**: `membership.GossipNode.changeCh`
**Consumer**: Only `RoutingManager`
**Buffer Size**: 5
**Message Type**: `MembershipSnapshot`

```go
// In membership/gossip.go
func (g *GossipNode) SubscribeMembershipChanges() <-chan MembershipSnapshot {
    return g.changeCh  // Single channel, single consumer
}
```

#### 2. Routing Distribution Channel (Module 2 → Services)

**Source**: `RoutingManager.subscribers[]`
**Consumers**: `ReReplicationService` and future services
**Buffer Size**: 5 per subscriber
**Message Type**: `MembershipSnapshot`

```go
// In routing/routing.go
func (rm *RoutingManager) SubscribeToChanges() <-chan membership.MembershipSnapshot {
    ch := make(chan membership.MembershipSnapshot, 5)
    rm.mu.Lock()
    rm.subscribers = append(rm.subscribers, ch)
    rm.mu.Unlock()
    return ch
}
```

#### 3. Re-Replication Internal Channel

**Source**: Routing manager notifications
**Consumer**: Re-replication event loop
**Buffer Size**: 10
**Message Type**: `MembershipSnapshot`

```go
// In rereplication.go
membershipCh: make(chan membership.MembershipSnapshot, 10)
```

### Event Flow Timeline

#### Normal Operation Flow

1. **Membership Change Occurs** (node joins/leaves/fails)
2. **Module 1 Emits Change** → `g.changeCh`
3. **Routing Manager Receives** → Updates internal snapshot
4. **Routing Manager Notifies Subscribers** → `subscribers[]`
5. **Re-Replication Service Receives** → `membershipCh`
6. **Re-Replication Processes** → File replication/deletion logic
7. **Logs Generated** → Comprehensive operation logging

#### Example Timeline

```
[20:51:41.401] [MEMBERSHIP_CHANGE_EMITTED] Emitted membership change with 1 members
[20:51:41.401] [ROUTING_SNAPSHOT_UPDATED] Updated routing snapshot: 1 members (was 0)
[20:51:41.401] [ROUTING_NOTIFY_SUBSCRIBER] Notified subscriber 0
[20:51:41.401] [REREPLICATION_EVENT_TRIGGERED] Membership change detected, starting re-replication

[20:51:41.402] [MEMBERSHIP_CHANGE_EMITTED] Emitted membership change with 5 members
[20:51:41.402] [ROUTING_SNAPSHOT_UPDATED] Updated routing snapshot: 5 members (was 1)
[20:51:41.402] [ROUTING_NOTIFY_SUBSCRIBER] Notified subscriber 0
[20:51:43.403] [REREPLICATION_EVENT_TRIGGERED] Membership change detected, starting re-replication
```

### Error Handling

#### 1. Channel Contention Prevention

**Problem**: Multiple services consuming from same channel
**Solution**: Fan-out pattern through routing manager
**Implementation**: Only routing manager subscribes to membership, others subscribe to routing

#### 2. Slow Subscriber Handling

**Problem**: Slow subscribers blocking event distribution
**Solution**: Non-blocking notification with skip policy
**Implementation**: 
```go
select {
case subscriber <- snap:
    // Successfully sent
default:
    // Subscriber is slow, skip (non-blocking)
}
```

#### 3. File Operation Failures

**Problem**: File read/write failures during replication
**Solution**: Graceful error handling with logging
**Implementation**: Continue processing other files, log errors

#### 4. Network Failures

**Problem**: RPC calls fail during replication
**Solution**: Log failures, continue with other replicas
**Implementation**: Non-blocking error handling

### Logging and Debugging

#### Key Log Events

**Event Triggering**:
- `REREPLICATION_EVENT_TRIGGERED`: Membership change detected
- `REREPLICATION_EVENT_COMPLETE`: Re-replication completed
- `REREPLICATION_PROCESSING`: Processing local files count

**File Processing**:
- `REREPLICATION_FILE_START`: Processing individual file
- `REREPLICATION_PRIMARY_START`: Primary replica starting replication
- `REREPLICATION_PRIMARY_COMPLETE`: Summary with counts

**File Existence Checks**:
- `REREPLICATION_FILE_EXISTS`: File already exists on replica
- `REREPLICATION_FILE_NOT_EXISTS`: File doesn't exist on replica
- `REREPLICATION_SKIP`: Skipped replication (file exists)

**Replication Operations**:
- `REREPLICATION_SUCCESS`: Successfully replicated file
- `REREPLICATION_FAILED`: Failed to replicate file
- `REREPLICATION_ERROR`: Error reading base file/metadata
- `REREPLICATION_APPEND_ERROR`: Error reading append files

**File Deletion**:
- `REREPLICATION_DELETE_START`: Starting file deletion
- `REREPLICATION_DELETE_SUCCESS`: Successfully deleted file
- `REREPLICATION_DELETE_ERROR`: Error deleting file
- `REREPLICATION_DELETE_APPEND_ERROR`: Error deleting append files

**RPC Communication**:
- `RPC_SEND_REPLICATE_TCP`: Sending replication request
- `RPC_RECEIVED_RESPONSE`: Received replication response
- `TCP_REPLICATE_REQUEST`: Received replication request

**Channel Management**:
- `ROUTING_SUBSCRIBER_ADDED`: Added subscriber to routing manager
- `ROUTING_NOTIFY_SUBSCRIBER`: Notified subscriber
- `ROUTING_SUBSCRIBER_SKIP`: Skipped slow subscriber

### Performance Characteristics

#### Latency
- **Event-Driven**: Only processes on membership changes
- **Gossip Convergence**: 2-second wait for stability
- **Parallel Processing**: Processes all local files
- **Network Bound**: Limited by slowest replica response

#### Throughput
- **Single Message**: Complete file sent in one RPC
- **Existence Check**: Avoids unnecessary replication
- **Non-blocking**: Slow replicas don't block others
- **Batch Processing**: Processes all files per event

#### Scalability
- **Fixed Replicas**: N=3 replication factor
- **Event Frequency**: Only on membership changes
- **Memory Usage**: Complete files loaded into memory
- **Storage**: Local file system per node

### Integration Points

#### 1. Module 1 Integration (Membership)

```go
// Re-replication subscribes to routing changes, not membership directly
func (rr *ReReplicationService) SubscribeToRoutingChanges(routingManager *routing.RoutingManager) {
    changeCh := routingManager.SubscribeToChanges()
    // Process membership changes from routing manager
}
```

#### 2. Module 2 Integration (Routing)

```go
// Routing manager distributes membership changes to subscribers
func (rm *RoutingManager) UpdateSnapshot(snap membership.MembershipSnapshot) {
    // Update internal snapshot
    rm.currentSnapshot = snap
    
    // Notify all subscribers
    for _, subscriber := range rm.subscribers {
        select {
        case subscriber <- snap:
        default: // Non-blocking
        }
    }
}
```

#### 3. Module 3 Integration (File Operations)

```go
// Re-replication uses existing file operations
func (rr *ReReplicationService) checkFileExistsOnReplica(fileID string, addr routing.Endpoint) bool {
    getReq := GetFileReq{FileID: fileID}
    getResp := rr.rpcClient.SendGetFileRPC(addr, getReq)
    return getResp.OK
}
```

### Testing and Validation

#### Test Scenarios

1. **Node Join**: New node joins cluster, files replicated to it
2. **Node Leave**: Node leaves cluster, files deleted from it
3. **Node Failure**: Node fails, files replicated to new successors
4. **File Existence**: Files already exist on target replicas
5. **Network Failures**: Some replicas unreachable during replication
6. **Large Files**: Replication of files with multiple appends

#### Validation Commands

```bash
# Start cluster
./hydfs -id="127.0.0.1:5000:1703123456" -port=5000 -introducer=true
./hydfs -id="127.0.0.1:5001:1703123457" -port=5001 -introducer=false -introducer-host=127.0.0.1 -introducer-port=5000
./hydfs -id="127.0.0.1:5002:1703123458" -port=5002 -introducer=false -introducer-host=127.0.0.1 -introducer-port=5000

# Create files
> join
> create test.txt remote_file.txt

# Add new node (triggers re-replication)
./hydfs -id="127.0.0.1:5003:1703123459" -port=5003 -introducer=false -introducer-host=127.0.0.1 -introducer-port=5000
> join

# Check logs for re-replication events
grep "REREPLICATION" logs/127.0.0.1_5003_1703123459_*.log
```

### Comparison with Traditional Replication

| Aspect | Traditional Replication | HyDFS Re-Replication |
|--------|------------------------|---------------------|
| **Trigger** | Periodic polling | Event-driven |
| **Scope** | All files | Only affected files |
| **Efficiency** | High overhead | Minimal overhead |
| **Consistency** | Eventual | Eventual |
| **Fault Tolerance** | Replication factor | N=3 with W=2 |
| **Channel Design** | Multiple consumers | Fan-out pattern |

## MERGE Operation Documentation

### Overview

The MERGE operation is a critical consistency operation that synchronizes append files and metadata across all replicas, ensuring eventual consistency even after partial failures, network partitions, or manual append deletions. The merge algorithm implements a sophisticated multi-phase approach that collects, reconciles, and distributes complete file state across the cluster.

### Key Design Principles

1. **Complete State Collection**: Gathers metadata from ALL replicas (not just quorum)
2. **Union and Sort**: Creates a canonical append list by unioning all metadata and sorting by timestamp
3. **Missing File Detection**: Identifies which append files exist on which replicas
4. **Selective Transfer**: Transfers only missing append files to replicas that need them
5. **Reconstruction**: Ensures all replicas reconstruct complete files locally
6. **Clean Metadata**: Finalizes with consistent metadata across all replicas
7. **No Quorum Required**: Works with any number of available replicas

### Architecture Overview

#### MERGE Operation Flow

1. **Metadata Collection**: Collect metadata from ALL N replicas
2. **Union and Sort**: Create canonical append list by unioning and sorting by timestamp
3. **Metadata Distribution**: Distribute merged metadata to all replicas
4. **Inventory Collection**: Check which append files exist on which replicas
5. **Missing File Detection**: Identify which replicas need which append files
6. **File Transfer**: Transfer missing append files from sources to destinations
7. **File Reconstruction**: Request all replicas to reconstruct complete files
8. **Clean Metadata Distribution**: Distribute final clean metadata to all replicas

### Core Components

#### 1. MergeCoordinator (`merge.go`)

**Purpose**: Orchestrates the entire merge operation from start to finish.

**Key Responsibilities**:
- Collect metadata from all replicas
- Union and sort append entries by timestamp
- Distribute merged metadata to all replicas
- Identify missing append files
- Coordinate file transfers between replicas
- Request file reconstruction
- Distribute final clean metadata

**Core Functions**:
```go
type MergeCoordinator struct {
    routingManager *routing.RoutingManager
    rpcClient      *RPCClient
    logger         *logger.Logger
}

func (mc *MergeCoordinator) MergeFile(filename string) error
```

**Algorithm**:
1. Get replica locations using consistent hashing
2. Collect metadata from ALL N replicas
3. Union and sort appends by timestamp across all metadata
4. Create merged metadata with sorted append list
5. Distribute merged metadata to ALL replicas
6. Collect append file inventory from all replicas
7. Identify missing files per replica
8. Transfer missing files from sources to destinations
9. Wait for reconstruction on ALL replicas
10. Distribute clean metadata to all replicas

#### 2. MergeHandler (`merge.go`)

**Purpose**: Handles incoming merge-related requests at the replica level.

**Key Responsibilities**:
- Handle CHECK_APPEND_FILE_EXISTS requests
- Handle SEND_APPEND_FILE_TO_REPLICA requests (proxy transfers)
- Handle TRANSFER_APPEND_FILE requests (direct transfers)
- Handle MERGE_METADATA requests (update local metadata)
- Handle RECONSTRUCT_FILE requests (reconstruct complete files)

**Core Functions**:
```go
type MergeHandler struct {
    localStore LocalStore
    logger     *logger.Logger
}

func (mh *MergeHandler) HandleCheckAppendFileExists(req CheckAppendFileExistsReq) CheckAppendFileExistsResp
func (mh *MergeHandler) HandleSendAppendFileToReplica(req SendAppendFileToReplicaReq) SendAppendFileToReplicaResp
func (mh *MergeHandler) HandleReconstructFile(req ReconstructFileReq) ReconstructFileResp
func (mh *MergeHandler) HandleMergeMetadata(req MergeMetadataReq) MergeMetadataResp
```

### Detailed Algorithm Flow

#### Phase 1: Metadata Collection (Lines 38-53)

```go
metas, err := mc.collectMetadataFromAllReplicas(filename)
```

- Sends `READ_META` requests to all N replicas
- Collects all metadata responses (not just quorum)
- Each metadata contains: FileID, Length, Appends[], LastUpdateTS
- Appends array contains append entries from local replica

#### Phase 2: Union and Sort (Lines 56-60)

```go
sortedAppends := mc.unionAndSortAppendsByTimestamp(metas)
```

- Unions all append entries from all replicas by AppendID
- Removes duplicates (same AppendID from multiple replicas)
- Sorts by timestamp to create canonical order
- Result: One canonical list of all appends

**Example**:
```
Replica 1 metadata: [A_100, B_200]
Replica 2 metadata: [A_100, C_300]
Replica 3 metadata: [B_200, C_300]
Union result: [A_100, B_200, C_300] (sorted by timestamp)
```

#### Phase 3: Create Merged Metadata (Lines 63-64)

```go
mergedMeta := mc.createMergedMetadata(filename, sortedAppends)
```

- Creates new metadata with sorted append list
- Calculates total file length from all appends
- Sets LastUpdateTS to current time

#### Phase 4: Distribute Merged Metadata (Lines 68-69)

```go
err = mc.distributeMergedMetadata(mergedMeta, replicaAddrs)
```

- Sends merged metadata to ALL replicas
- Each replica updates its local metadata
- All replicas now have the same append list
- This is the "target state" that all replicas should converge to

#### Phase 5: Collect Append File Inventory (Lines 78-84)

```go
inventory, err := mc.collectAppendFileInventory(filename, sortedAppends)
```

- Checks which physical append files exist on which replicas
- Creates map: `replicaID -> appendFile -> exists (bool)`
- Example: `{"127.0.0.1:5000": {"file_client1.data": false}, "127.0.0.1:5002": {"file_client1.data": true}}`

#### Phase 6: Identify Missing Files (Line 86)

```go
missingFiles := mc.identifyMissingFiles(inventory)
```

- Finds which files are missing on which replicas
- Creates map: `replicaID -> [list of missing files]`
- Example: `{"127.0.0.1:5000": ["file_client1.data"], "127.0.0.1:5001": ["file_client1.data"]}`

#### Phase 7: Transfer Missing Files (Lines 122-129)

```go
err = mc.transferMissingFilesWithACK(missingFiles, inventory, replicaAddrs)
```

- Uses inventory to find which replicas have each file (sources)
- Transfers each missing file to every replica that needs it
- No early skipping - transfers to ALL destinations
- Transfers happen directly between replicas (peer-to-peer)

**Transfer Flow**:
1. Find source replica(s) that have the file (from inventory)
2. For each destination replica that needs it:
   - Send `SEND_APPEND_FILE_TO_REPLICA` request to source
   - Source reads append file from local storage
   - Source sends `RECEIVE_APPEND_FILE` message directly to destination
   - Destination writes append file to local storage
   - Destination sends acknowledgment back to source
   - Source forwards acknowledgment to coordinator

#### Phase 8: Wait for Reconstruction (Lines 137-143)

```go
err = mc.waitForReconstructionCompletion(filename, replicaAddrs)
```

- Sends `RECONSTRUCT_FILE` request to ALL replicas
- Each replica:
  1. Reads local metadata
  2. Reconstructs complete file from base + append files
  3. Deletes individual append files (cleanup)
  4. Returns success/failure
- Coordinator waits for all N replicas to complete
- If any replica fails, merge fails

#### Phase 9: Distribute Clean Metadata (Lines 146-152)

```go
err = mc.distributeCleanMetadata(filename, replicaAddrs)
```

- Sends final clean metadata to all replicas
- All append files have been merged into base file
- Appends array should be empty in clean metadata
- This represents the final converged state

### File Transfer Algorithm

#### Key Innovation: Inventory-Based Source Selection

The merge algorithm uses an **inventory-based approach** to efficiently find sources and transfer files to every destination that needs them.

```go
func (mc *MergeCoordinator) transferMissingFilesWithACK(
    missingFiles map[string][]string, 
    inventory map[string]map[string]bool, 
    replicaAddrs []routing.Endpoint) error {
    
    // Step 1: Build fileSources map from inventory
    fileSources := make(map[string][]string)
    for replicaID, files := range inventory {
        for appendFile, exists := range files {
            if exists {
                fileSources[appendFile] = append(fileSources[appendFile], replicaID)
            }
        }
    }
    
    // Step 2: For each destination replica that needs files
    for destReplicaID, missingList := range missingFiles {
        for _, missingFile := range missingList {
            // Step 3: Find sources from inventory
            sources := fileSources[missingFile]
            if len(sources) == 0 {
                continue // No source has this file
            }
            
            // Step 4: Pick first available source
            sourceReplicaID := sources[0]
            
            // Step 5: Transfer from source to destination
            sourceEndpoint := mc.findReplicaByID(sourceReplicaID, replicaAddrs)
            destEndpoint := mc.findReplicaByID(destReplicaID, replicaAddrs)
            
            // Transfer via SEND_APPEND_FILE_TO_REPLICA RPC
            // This triggers direct peer-to-peer transfer
        }
    }
}
```

#### Critical Fix: Per-Destination Transfer

**Previous Bug**: Used global `transferredFiles` map that marked a file as "transferred globally" after first transfer, preventing transfer to other destinations.

**Fixed Approach**: Transfers to EVERY destination replica, even if multiple destinations need the same file.

**Example**:
- File `file_client1.data` exists only on replica 5002
- Replicas 5001 and 5000 both need it
- Old bug: Transfer 5002→5001, mark as transferred, skip 5000 ❌
- Fixed: Transfer 5002→5001, then 5002→5000 ✅

### Message Types for MERGE

```go
// CHECK_APPEND_FILE_EXISTS: Check if append file exists on replica
type CheckAppendFileExistsReq struct {
    MessageType string `json:"message_type"`
    AppendFile  string `json:"append_file"`
}

type CheckAppendFileExistsResp struct {
    OK     bool   `json:"ok"`
    Exists bool   `json:"exists"`
    Err    string `json:"err,omitempty"`
}

// SEND_APPEND_FILE_TO_REPLICA: Request source to send file to destination
type SendAppendFileToReplicaReq struct {
    MessageType string `json:"message_type"`
    AppendFile  string `json:"append_file"`
    DestIP      string `json:"dest_ip"`
    DestPort    int    `json:"dest_port"`
    DestNodeID  uint64 `json:"dest_node_id"`
}

// RECEIVE_APPEND_FILE: Receive file from another replica
type ReceiveAppendFileReq struct {
    MessageType string `json:"message_type"`
    AppendFile  string `json:"append_file"`
    Data        []byte `json:"data"`
}

// MERGE_METADATA: Update local metadata with merged metadata
type MergeMetadataReq struct {
    MessageType string   `json:"message_type"`
    FileID      string   `json:"file_id"`
    Meta        FileMeta `json:"meta"`
}

// RECONSTRUCT_FILE: Request replica to reconstruct complete file
type ReconstructFileReq struct {
    MessageType string   `json:"message_type"`
    FileID      string   `json:"file_id"`
}
```

### Error Handling

#### No Source Found
- **Detection**: No replica has the append file in inventory
- **Response**: Log error, continue with other files
- **Cause**: File was never created or all copies lost

#### Transfer Failure
- **Detection**: RPC transfer fails
- **Response**: Return error, merge operation fails
- **Cause**: Network issues or disk full

#### Reconstruction Failure
- **Detection**: Replica fails to reconstruct file
- **Response**: Return error, merge operation fails
- **Cause**: Missing append files or metadata corruption

#### Quorum Not Met
- **Detection**: Less than N replicas succeed in any phase
- **Response**: Return error
- **Cause**: Network partitions or replica failures

### Use Cases

#### 1. Recovery After Append Deletion

**Scenario**: User manually deletes append file from 2 replicas.

**Flow**:
1. MERGE collects metadata from all 3 replicas
2. Finds that only replica 5002 has the append file
3. Transfers append file from 5002 to 5001
4. Transfers append file from 5002 to 5000
5. Requests all replicas to reconstruct
6. All replicas now have complete files

**Log Example**:
```
[MERGE_START] Starting synchronized merge operation for file 'rtt.txt'
[MERGE_METADATA_COLLECTED] Collected metadata from 3 replicas
[MERGE_APPENDS_MERGED] Merged 1 unique append entries
[MERGE_INVENTORY_COLLECTED] Collected inventory for 1 append files across 3 replicas
[MERGE_MISSING_FILES_IDENTIFIED] Identified 2 missing files across 2 replicas
[MERGE_TRANSFER_SUCCESS] Transferred rtt_client_... from 127.0.0.1:5002 to 127.0.0.1:5001
[MERGE_TRANSFER_SUCCESS] Transferred rtt_client_... from 127.0.0.1:5002 to 127.0.0.1:5000
[MERGE_SUCCESS] Successfully merged file 'rtt.txt'
```

#### 2. Convergence After Network Partition

**Scenario**: Two replicas were partitioned and have different append histories.

**Flow**:
1. MERGE collects metadata from all replicas
2. Unions and sorts all append entries (including duplicates)
3. Distributes canonical append list to all replicas
4. Transfers missing append files to ensure all replicas have all files
5. Reconstructs all files
6. All replicas converge to identical state

#### 3. Manual Consistency Enforcement

**Scenario**: System administrator wants to ensure all replicas are consistent.

**Flow**:
1. Run MERGE operation on the file
2. System collects, reconciles, and distributes complete state
3. All replicas converge to canonical state
4. Returns success when all replicas are consistent

### Performance Characteristics

#### Latency
- **Metadata Collection**: ~3 RPCs in parallel
- **File Transfer**: Sequential transfers (depends on number of missing files)
- **Reconstruction**: ~3 RPCs in parallel, plus local I/O time
- **Total**: Typically 1-2 seconds for files with few appends

#### Throughput
- **Network Bound**: Limited by file transfer speed and replica I/O
- **Sequential Transfers**: Files transferred one at a time
- **Batch Operations**: Processes all missing files per destination

#### Scalability
- **Fixed Replicas**: N=3 replication factor
- **File Size**: Limited by memory (all appends loaded)
- **Concurrent Operations**: One MERGE at a time per file

### Integration Points

#### Module 2 Integration (Routing)

```go
// Get replica locations
replicaIDs, replicaAddrs := mc.routingManager.GetReplicas(filename)
```

- Uses consistent hashing to resolve replicas
- Works with current membership snapshot

#### Module 3 Integration (File Operations)

```go
// Check file existence
resp := mc.rpcClient.SendCheckAppendFileExistsRPC(endpoint, req)

// Transfer file
resp := mc.rpcClient.SendSendAppendFileToReplicaRPC(sourceEndpoint, transferReq)
```

- Uses existing RPC infrastructure
- Leverages peer-to-peer file transfer

### Testing & Validation

#### Test Scenarios

1. **Manual Append Deletion**: Delete appends from 1-2 replicas, run merge
2. **Full Consistency**: All replicas have all appends, merge should be no-op
3. **Missing File Recovery**: Only 1 replica has append, merge should replicate
4. **Reconstruction**: Verify appends are merged into base file
5. **Network Failures**: Some replicas unreachable during merge

#### Log Events

**Key Log Events for MERGE Operations**:
- `MERGE_START`: Coordinator begins merge operation
- `MERGE_METADATA_COLLECTED`: Collected metadata from N replicas
- `MERGE_APPENDS_MERGED`: Merged N unique append entries
- `MERGE_INVENTORY_COLLECTED`: Collected inventory for append files
- `MERGE_MISSING_FILES_IDENTIFIED`: Identified missing files across replicas
- `MERGE_TRANSFER_SUCCESS`: Successfully transferred file from source to destination
- `MERGE_SUCCESS`: Successfully completed merge operation
- `MERGE_ERROR`: Error during merge operation

#### Example Log Output

```
[20:40:32.401] [MERGE_START] Starting synchronized merge operation for file 'rtt.txt'
[20:40:32.408] [MERGE_METADATA_COLLECTED] Collected metadata from 3 replicas
[20:40:32.408] [MERGE_APPENDS_MERGED] Merged 1 unique append entries
[20:40:32.414] [MERGE_INVENTORY_COLLECTED] Collected inventory for 1 append files across 3 replicas
[20:40:32.414] [MERGE_MISSING_FILES_IDENTIFIED] Identified 2 missing files across 2 replicas
[20:40:32.417] [MERGE_TRANSFER_SUCCESS] Transferred rtt_client_... from 127.0.0.1:5002 to 127.0.0.1:5001
[20:40:32.444] [MERGE_SUCCESS] Successfully merged file 'rtt.txt'
```

### Comparison with Traditional Merge Algorithms

| Aspect | Traditional Merge | HyDFS MERGE |
|--------|------------------|-------------|
| **Metadata Collection** | Latest N replicas | ALL replicas |
| **Conflict Resolution** | Last-write-wins | Timestamp-based union |
| **File Transfer** | Re-fetch from all | Selective P2P transfer |
| **Quorum** | R/N replicas | All N replicas |
| **Consistency** | Eventual | Canonical convergence |
| **Reconstruction** | Not performed | Local reconstruction |

### CLI Integration

The MERGE operation is integrated into the CLI with the following command:

```bash
> merge <remotefile>
```

**Example Usage**:
```bash
# Append to file multiple times
> append append1.txt remote_file.txt
> append append2.txt remote_file.txt
> append append3.txt remote_file.txt

# Merge to ensure consistency
> merge remote_file.txt
Successfully merged file 'remote_file.txt'

# Get the merged file
> get remote_file.txt localcopy.txt
Successfully retrieved 'remote_file.txt' (10547104 bytes) -> 'localcopy.txt'
```

## Background Merge Service Documentation

### Overview

The Background Merge Service implements **automatic periodic merging** of file versions across replicas to ensure eventual consistency without manual intervention. This service runs continuously on all nodes and automatically triggers merge operations for files with pending appends after a configurable time threshold.

### Key Design Principles

1. **Periodic Scanning**: Scans local files at regular intervals (default: 30 seconds)
2. **Time-Based Triggering**: Only merges files that haven't been updated recently (default: 60 seconds threshold)
3. **Primary-Only Triggering**: Only the primary replica triggers merge to avoid redundant operations
4. **File-Level Locking**: Prevents concurrent merges on the same file
5. **Non-Blocking**: Manual merges wait for auto-merges to complete

### Architecture Overview

```go
type BackgroundMergeService struct {
    mergeCoordinator   *MergeCoordinator
    localStore         LocalStore
    routingManager     *routing.RoutingManager
    logger             *logger.Logger
    selfNodeID         routing.NodeID
    
    mergeInterval      time.Duration  // Scan interval (e.g., 30s)
    mergeTimeThreshold time.Duration  // Time since last update (e.g., 60s)
    
    isRunning          bool
    stopChan           chan struct{}
    ticker             *time.Ticker
}
```

### Merge Coordination Mechanism

The system uses a **file-level lock** within `MergeCoordinator` to prevent concurrent merges:

```go
type MergeCoordinator struct {
    routingManager *routing.RoutingManager
    rpcClient      *RPCClient
    logger         *logger.Logger
    
    activeMerges   map[string]bool  // filename -> isActive
    mergeMutex     sync.Mutex       // Protects activeMerges
}
```

**Locking Algorithm**:
1. Before starting merge: Acquire lock, check if merge already in progress
2. If merge in progress: Skip and return error
3. If no merge in progress: Mark as active, proceed with merge
4. After merge completes/fails: Release lock by removing from activeMerges

### Background Merge Algorithm

#### Scan and Merge Loop

```go
func (bms *BackgroundMergeService) run() {
    for {
        select {
        case <-bms.ticker.C:
            bms.scanAndMergeLocalFiles()
        case <-bms.stopChan:
            return
        }
    }
}
```

#### File Discovery and Filtering

```go
func (bms *BackgroundMergeService) scanAndMergeLocalFiles() {
    // 1. Get current membership snapshot
    snap := bms.routingManager.GetCurrentSnapshot()
    
    // 2. Discover all local files
    localFiles := bms.localStore.ListFiles()
    
    // 3. For each file, check eligibility for merge
    for _, fileID := range localFiles {
        // 4. Check if current node is primary replica
        replicaIDs, _ := bms.routingManager.GetReplicas(fileID)
        if len(replicaIDs) == 0 || replicaIDs[0] != bms.selfNodeID {
            continue  // Not primary, skip
        }
        
        // 5. Read metadata to check for pending appends
        meta, err := bms.localStore.ReadMeta(fileID)
        if err != nil || len(meta.Appends) == 0 {
            continue  // No appends, skip
        }
        
        // 6. Check time threshold (avoid merging recently updated files)
        timeSinceUpdate := time.Since(time.Unix(meta.LastUpdateTS, 0))
        if timeSinceUpdate < bms.mergeTimeThreshold {
            continue  // Too recent, skip
        }
        
        // 7. Trigger merge (will respect file-level lock)
        err = bms.mergeCoordinator.MergeFile(fileID)
        // Log success/failure
    }
}
```

### Merge Lock Flow

#### Manual Merge Flow

```
User issues: merge food.txt
    ↓
MergeCoordinator.MergeFile("food.txt")
    ↓
Acquire mergeMutex
    ↓
Check activeMerges["food.txt"]
    ↓
If active: Release mutex, return error "merge already in progress"
    ↓
If not active: Mark activeMerges["food.txt"] = true
    ↓
Release mutex
    ↓
Execute merge operation (9 phases)
    ↓
Acquire mutex, delete activeMerges["food.txt"], release mutex
```

#### Auto-Merge Flow

```
Background service ticker fires (every 30s)
    ↓
Scan local files
    ↓
For each eligible file (primary + appends + time threshold)
    ↓
MergeCoordinator.MergeFile(fileID)
    ↓
Acquire mergeMutex
    ↓
Check activeMerges[fileID]
    ↓
If active (manual merge running): Skip, log MERGE_SKIPPED
    ↓
If not active: Mark active, execute merge, release lock
```

### Configuration

**In `filesystem.go`**:
```go
backgroundMergeService := NewBackgroundMergeService(
    mergeCoordinator,
    localStore,
    routingManager,
    logger,
    selfNodeID,
    30*time.Second,  // Scan interval: check every 30 seconds
    60*time.Second,  // Time threshold: only merge if 60s since last update
)
```

**Tunable Parameters**:
- **Scan Interval**: How often to check local files (default: 30s)
- **Time Threshold**: Minimum time since last update before merging (default: 60s)

### Log Events

**Background Merge Service Events**:
- `BACKGROUND_MERGE_SCAN_START`: Started scanning local files
- `BACKGROUND_MERGE_FILE_CHECK`: Checking file eligibility
- `BACKGROUND_MERGE_NOT_PRIMARY`: Skipped (not primary replica)
- `BACKGROUND_MERGE_NO_APPENDS`: Skipped (no pending appends)
- `BACKGROUND_MERGE_TOO_RECENT`: Skipped (recently updated)
- `BACKGROUND_MERGE_TRIGGERED`: Triggered merge for eligible file
- `BACKGROUND_MERGE_SUCCESS`: Successfully merged file
- `BACKGROUND_MERGE_FAILED`: Failed to merge file

**Merge Coordination Events**:
- `MERGE_SKIPPED`: Merge already in progress for file
- `MERGE_LOCK_ACQUIRED`: Acquired merge lock for file
- `MERGE_LOCK_RELEASED`: Released merge lock for file

### Example Log Output

```
[20:51:00.000] [BACKGROUND_MERGE_SCAN_START] Scanning 5 local files for auto-merge
[20:51:00.001] [BACKGROUND_MERGE_FILE_CHECK] Checking 'food1.txt' (primary: true, appends: 3, lastUpdate: 2024-01-01 20:49:30)
[20:51:00.001] [BACKGROUND_MERGE_TRIGGERED] Triggering auto-merge for 'food1.txt' (90s since last update)
[20:51:00.002] [MERGE_LOCK_ACQUIRED] Acquired merge lock for 'food1.txt'
[20:51:00.010] [MERGE_START] Starting synchronized merge operation for file 'food1.txt'
[20:51:00.450] [MERGE_SUCCESS] Successfully merged file 'food1.txt'
[20:51:00.451] [MERGE_LOCK_RELEASED] Released merge lock for 'food1.txt'
[20:51:00.451] [BACKGROUND_MERGE_SUCCESS] Auto-merged 'food1.txt' successfully
```

### Interaction with Manual Merge

**Scenario 1: Manual merge while auto-merge is running**
```
[20:51:00.000] [BACKGROUND_MERGE_TRIGGERED] Auto-merge started for 'food1.txt'
[20:51:00.001] [MERGE_LOCK_ACQUIRED] Acquired merge lock
[20:51:00.100] [CLI_COMMAND] User issued merge command: food1.txt
[20:51:00.101] [MERGE_SKIPPED] Merge already in progress for 'food1.txt', skipping
[20:51:00.101] [MERGE_ERROR] Failed to merge: merge already in progress for file: food1.txt
[20:51:00.500] [MERGE_SUCCESS] Auto-merge completed
[20:51:00.501] [MERGE_LOCK_RELEASED] Released merge lock
```

**Scenario 2: Auto-merge while manual merge is running**
```
[20:51:00.000] [CLI_COMMAND] User issued merge command: food1.txt
[20:51:00.001] [MERGE_LOCK_ACQUIRED] Acquired merge lock
[20:51:00.030] [BACKGROUND_MERGE_SCAN_START] Background scan triggered
[20:51:00.031] [BACKGROUND_MERGE_TRIGGERED] Found eligible file 'food1.txt'
[20:51:00.032] [MERGE_SKIPPED] Merge already in progress for 'food1.txt', skipping
[20:51:00.500] [MERGE_SUCCESS] Manual merge completed
[20:51:00.501] [MERGE_LOCK_RELEASED] Released merge lock
```

### Performance Characteristics

#### Scan Overhead
- **Frequency**: Every 30 seconds per node
- **Scope**: Only local files (not entire cluster)
- **Cost**: O(N) where N = number of local files
- **Optimization**: Early skip for non-primary replicas

#### Merge Overhead
- **Trigger**: Only for eligible files (primary + appends + time threshold)
- **Frequency**: Depends on append activity
- **Network**: Full 9-phase merge algorithm
- **Typical**: 1-3 merges per hour per file under normal load

#### Concurrency
- **File-Level**: Multiple files can merge simultaneously
- **Lock Granularity**: Per-file lock prevents conflicts
- **Non-Blocking**: Lock acquisition is immediate (no waiting)

### Testing Scenarios

1. **Basic Auto-Merge**: Create file, append multiple times, wait 90s, verify auto-merge
2. **Time Threshold**: Append, wait 30s, verify no merge; wait another 31s, verify merge
3. **Primary-Only**: Verify only primary replica triggers merge
4. **Concurrent Manual**: Issue manual merge during auto-merge, verify skipped
5. **Concurrent Auto**: Verify auto-merge skips if manual merge in progress
6. **Multiple Files**: Verify multiple files can auto-merge simultaneously

### Integration with Existing Systems

**Module 1 (Membership)**:
- Uses routing manager's membership snapshot
- No direct dependency on gossip module

**Module 2 (Routing)**:
- Calls `GetReplicas()` to determine primary replica
- Uses consistent hashing for file placement

**Module 3 (File Operations)**:
- Reuses existing `MergeCoordinator` for merge execution
- Leverages `LocalStore` for file discovery and metadata reading

### Comparison: Manual vs Auto-Merge

| Aspect | Manual Merge | Auto-Merge |
|--------|--------------|------------|
| **Trigger** | User command | Time-based automatic |
| **Frequency** | On-demand | Every 30s scan |
| **Scope** | Single file | All eligible files |
| **Initiator** | Any node | Primary replica only |
| **Time Threshold** | None | 60s since last update |
| **Concurrency** | Respects lock | Respects lock |
| **Use Case** | Immediate consistency | Eventual consistency |

## Demo Operations Documentation

### LS Operation

**Purpose**: Lists all replicas currently storing a specific HyDFS file with NodeID, address, and FileID.

**Usage**: `ls <HyDFSfilename>`

**Example**: `ls food1.txt` shows which replicas (NodeID, Address) store the file and the file's FileID.

### LISTSTORE Operation

**Purpose**: Lists all HyDFS files stored on the local node with their FileIDs, and displays the node's own NodeID.

**Usage**: `liststore`

**Example**: `liststore` displays node's NodeID and all locally stored files with their FileIDs.

### GETFROMREPLICA Operation

**Purpose**: Directly retrieves a file from a specific replica VM by address, bypassing routing and quorum (useful for debugging).

**Usage**: `getfromreplica <VMaddress> <HyDFSfilename> <localfilename>`

**Example**: `getfromreplica 127.0.0.1:5001 food1.txt local_food1.txt` fetches the file directly from that replica.

### LIST_MEM_IDS Operation

**Purpose**: Lists all members in the membership list sorted by their NodeID on the ring, showing NodeID, State, IP:Port, Inc, and Heartbeat.

**Usage**: `list_mem_ids`

**Example**: `list_mem_ids` displays all members sorted by NodeID (ascending order).

### MULTIAPPEND Operation

**Purpose**: Triggers concurrent appends from multiple VMs to the same HyDFS file. Each target VM reads its local file and executes an independent append operation.

**Usage**: `multiappend <HyDFSfilename> <VM1,VM2,...> <localfile1,localfile2,...>`

**Example**: `multiappend food.txt 127.0.0.1:5001,127.0.0.1:5003,127.0.0.1:5005 append1.txt,append2.txt,append3.txt` triggers VM1, VM3, and VM5 to simultaneously append their local files to `food.txt`.

## GET FROM REPLICA Operation (Detailed)

### Overview

The `getfromreplica` operation provides **direct replica access** for file retrieval, bypassing the standard consistent hashing routing and quorum mechanisms. This operation is primarily used for debugging, verification, and manual inspection of individual replica states.

### Key Design Principles

1. **Direct Access**: Connects directly to specified replica VM by IP:Port
2. **No Routing**: Bypasses consistent hashing and replica resolution
3. **No Quorum**: Single replica request, no quorum requirement
4. **VM-Compatible**: Works with both localhost (different ports) and actual VMs (different IPs)
5. **Debugging Tool**: Enables manual verification of replica consistency

### Architecture Overview

```go
type GetFromReplicaCoordinator struct {
    rpcClient *RPCClient
    logger    *logger.Logger
}
```

**Key Difference from Standard GET**:
- **Standard GET**: Uses routing manager to find replicas, contacts all N replicas, selects freshest
- **GET FROM REPLICA**: User specifies exact VM address, contacts only that replica

### Algorithm Flow

```go
func (gfr *GetFromReplicaCoordinator) GetFromReplica(vmAddress string, filename string) ([]byte, error) {
    // 1. Parse VM address (format: "IP:Port" or "IP")
    ip, port, err := gfr.parseVMAddress(vmAddress)
    
    // 2. Create endpoint for target replica
    endpoint := routing.Endpoint{
        IP:     ip,
        Port:   uint16(port),
        NodeID: 0,  // Not used in direct access
    }
    
    // 3. Send GET_FILE RPC directly to this replica
    req := GetFileReq{FileID: filename}
    resp := gfr.rpcClient.SendGetFileRPC(endpoint, req)
    
    // 4. Return file data or error
    if !resp.OK {
        return nil, fmt.Errorf("replica error: %s", resp.Err)
    }
    
    return resp.Data, nil
}
```

### Address Parsing

Supports flexible address formats:

```go
func (gfr *GetFromReplicaCoordinator) parseVMAddress(vmAddress string) (string, int, error) {
    parts := strings.Split(vmAddress, ":")
    
    if len(parts) == 1 {
        // Only IP provided, assume default port 5000
        return parts[0], 5000, nil
    }
    
    if len(parts) == 2 {
        // IP:Port provided
        port, err := strconv.Atoi(parts[1])
        if err != nil {
            return "", 0, fmt.Errorf("invalid port: %v", err)
        }
        return parts[0], port, nil
    }
    
    return "", 0, fmt.Errorf("invalid format (expected IP:Port or IP)")
}
```

**Examples**:
- `127.0.0.1:5001` → IP=127.0.0.1, Port=5001
- `172.22.156.10` → IP=172.22.156.10, Port=5000 (default)
- `10.0.0.5:6000` → IP=10.0.0.5, Port=6000

### CLI Integration

```bash
> getfromreplica <VM_address> <remotefile> <localfile>
```

**Example Usage**:

```bash
# Localhost testing (5-node cluster with different ports)
> getfromreplica 127.0.0.1:5001 food1.txt replica1_food1.txt
Successfully retrieved 'food1.txt' from replica 127.0.0.1:5001 (10485835 bytes) -> 'replica1_food1.txt'

> getfromreplica 127.0.0.1:5003 food1.txt replica3_food1.txt
Successfully retrieved 'food1.txt' from replica 127.0.0.1:5003 (10485835 bytes) -> 'replica3_food1.txt'

# VM testing (10 VMs with different IPs)
> getfromreplica 172.22.156.10:5000 food1.txt vm1_food1.txt
Successfully retrieved 'food1.txt' from replica 172.22.156.10:5000 (10485835 bytes) -> 'vm1_food1.txt'

> getfromreplica 172.22.156.11 food2.txt vm2_food2.txt
Successfully retrieved 'food2.txt' from replica 172.22.156.11 (1048576 bytes) -> 'vm2_food2.txt'
```

### Use Cases

#### 1. Verify Replica Consistency

**Scenario**: After merge operation, verify all replicas have identical files.

```bash
# Fetch from all 3 replicas
> getfromreplica 127.0.0.1:5001 food1.txt replica1.txt
> getfromreplica 127.0.0.1:5003 food1.txt replica3.txt
> getfromreplica 127.0.0.1:5005 food1.txt replica5.txt

# Compare files locally (outside HyDFS)
$ diff replica1.txt replica3.txt
$ diff replica1.txt replica5.txt
# Should show no differences if consistent
```

#### 2. Inspect Replica After Append

**Scenario**: Verify a specific replica received an append.

```bash
# Append to file
> append space_1.txt food1.txt
Successfully appended 'space_1.txt' (75 bytes) -> 'food1.txt'

# Check specific replica that should have the append
> getfromreplica 127.0.0.1:5003 food1.txt check_append.txt
Successfully retrieved 'food1.txt' from replica 127.0.0.1:5003 (10485851 bytes) -> 'check_append.txt'

# Verify size increased by 75 bytes
```

#### 3. Debug Re-Replication

**Scenario**: After node joins, verify file was replicated to new node.

```bash
# Add new node (NodeID=5004)
# Wait for re-replication

# Check if new node has the file
> getfromreplica 127.0.0.1:5004 food1.txt new_replica.txt
Successfully retrieved 'food1.txt' from replica 127.0.0.1:5004 (10485835 bytes) -> 'new_replica.txt'
```

#### 4. Verify File Existence on Specific VM

**Scenario**: Check if a specific VM has a file without triggering routing.

```bash
> getfromreplica 172.22.156.15 food3.txt check_file.txt
Error getting 'food3.txt' from replica 172.22.156.15: file not found

# This VM doesn't have the file (as expected if not in first-N replicas)
```

### Log Events

**Coordinator (Requesting Node)**:
- `GET_FROM_REPLICA_START`: Started direct fetch from replica
- `GET_FROM_REPLICA_SUCCESS`: Successfully retrieved file from replica
- `GET_FROM_REPLICA_FAILED`: Failed to retrieve file from replica
- `GET_FROM_REPLICA_ERROR`: Error parsing VM address

**Replica (Serving Node)**:
- `GET_FILE_START`: Received GET_FILE request
- `GET_FILE_SUCCESS`: Successfully sent file
- `GET_FILE_NOT_FOUND`: File not found locally

### Example Log Output

**On Coordinator (127.0.0.1:5002)**:
```
[21:05:32.100] [CLI_COMMAND] User issued getfromreplica command: food1.txt from 127.0.0.1:5001 -> replica1.txt
[21:05:32.101] [GET_FROM_REPLICA_START] Fetching 'food1.txt' directly from replica 127.0.0.1:5001
[21:05:32.150] [GET_FROM_REPLICA_SUCCESS] Retrieved 'food1.txt' from replica 127.0.0.1:5001 (10485835 bytes, 3 appends)
```

**On Replica (127.0.0.1:5001)**:
```
[21:05:32.102] [TCP_GET_FILE_REQUEST] Received GET_FILE request for 'food1.txt'
[21:05:32.103] [GET_FILE_START] Processing GET request for 'food1.txt'
[21:05:32.145] [GET_FILE_SUCCESS] Successfully sent 'food1.txt' (10485835 bytes, 3 appends)
```

### Network Compatibility

**Localhost Configuration (Testing)**:
```
Node1: 127.0.0.1:5001 (TCP: 6001)
Node2: 127.0.0.1:5002 (TCP: 6002)
Node3: 127.0.0.1:5003 (TCP: 6003)
...

Usage: getfromreplica 127.0.0.1:5001 file.txt output.txt
```

**VM Configuration (Production)**:
```
VM1: 172.22.156.10:5000 (TCP: 6000)
VM2: 172.22.156.11:5000 (TCP: 6000)
VM3: 172.22.156.12:5000 (TCP: 6000)
...

Usage: getfromreplica 172.22.156.10:5000 file.txt output.txt
       getfromreplica 172.22.156.11 file.txt output.txt
```

**Key Point**: The operation is **network-agnostic** - it works identically with localhost testing and actual VM deployments.

### Performance Characteristics

#### Latency
- **Single RPC**: Only one TCP request-response
- **No Routing Overhead**: No consistent hashing computation
- **No Quorum Wait**: Returns as soon as replica responds
- **Typical**: 50-100ms for 10MB files

#### Throughput
- **Single Replica**: Only one replica sends data
- **Network Bound**: Limited by network bandwidth
- **No Amplification**: Only requested file transferred

#### Scalability
- **No Cluster Impact**: Doesn't affect other operations
- **Direct Connection**: No coordinator overhead
- **Isolated**: Each request is independent

### Comparison: Standard GET vs GET FROM REPLICA

| Aspect | Standard GET | GET FROM REPLICA |
|--------|--------------|------------------|
| **Routing** | Consistent hashing | Direct VM address |
| **Replicas Contacted** | All N (typically 3) | 1 (specified) |
| **Quorum** | R=2 required | None |
| **Freshness Selection** | Highest LastUpdateTS | N/A |
| **Use Case** | Production reads | Debugging/verification |
| **Latency** | Max(replica responses) | Single replica response |
| **Consistency** | Eventual (freshest) | Snapshot (single replica) |

### Error Handling

#### Invalid Address Format
```
> getfromreplica 127.0.0.1:999999 food1.txt output.txt
Error: Failed to parse VM address '127.0.0.1:999999': port out of range: 999999
```

#### Replica Not Running
```
> getfromreplica 127.0.0.1:9999 food1.txt output.txt
Error getting 'food1.txt' from replica 127.0.0.1:9999: connection failed
```

#### File Not Found on Replica
```
> getfromreplica 127.0.0.1:5002 nonexistent.txt output.txt
Error getting 'nonexistent.txt' from replica 127.0.0.1:5002: file not found
```

### Integration with Existing Operations

**Independent Operation**:
- Does not interfere with CREATE, GET, APPEND, or MERGE
- Does not trigger re-replication or background merge
- Does not update metadata or LastUpdateTS
- Purely read-only from coordinator perspective

**Reuses Infrastructure**:
- Uses existing `RPCClient.SendGetFileRPC()`
- Uses existing `GetHandler.HandleGetFile()`
- Uses same TCP communication layer
- Uses same file reconstruction logic (base + appends)

### Testing Workflow

1. **Create File**:
   ```bash
   > create test.txt remote.txt
   ```

2. **Verify on All Replicas** (assuming 3 replicas: 5001, 5003, 5005):
   ```bash
   > getfromreplica 127.0.0.1:5001 remote.txt r1.txt
   > getfromreplica 127.0.0.1:5003 remote.txt r3.txt
   > getfromreplica 127.0.0.1:5005 remote.txt r5.txt
   ```

3. **Append to File**:
   ```bash
   > append append1.txt remote.txt
   ```

4. **Verify Append on Each Replica**:
   ```bash
   > getfromreplica 127.0.0.1:5001 remote.txt r1_after.txt
   > getfromreplica 127.0.0.1:5003 remote.txt r3_after.txt
   > getfromreplica 127.0.0.1:5005 remote.txt r5_after.txt
   ```

5. **Compare Files Locally**:
   ```bash
   $ diff r1_after.txt r3_after.txt
   $ diff r1_after.txt r5_after.txt
   ```

## MULTIAPPEND Operation Documentation

### Overview

The MULTIAPPEND operation implements **concurrent multi-client appends** by triggering multiple VMs to simultaneously append their local files to the same HyDFS file. This operation is designed for testing and demonstrating per-client append ordering and eventual consistency guarantees in a distributed system.

### Key Design Principles

1. **Fire-and-Trigger**: Coordinator sends triggers and returns immediately (doesn't wait for completion)
2. **Reuses Existing Append Logic**: Each target VM calls its own `AppendFile()` method
3. **Best-Effort Delivery**: Failed VMs don't block other concurrent appends
4. **True Concurrency**: All target VMs execute appends simultaneously
5. **Independent Quorum**: Each VM's append enforces W=2 quorum independently

### Architecture Overview

```
Coordinator VM (e.g., Node2)
    |
    |-- TRIGGER_APPEND RPC --> VM1 (127.0.0.1:5001)
    |                            |
    |                            |-- Read local append1.txt
    |                            |-- Execute AppendFile(food.txt, data)
    |                            |-- (VM1 coordinates with 3 replicas, W=2 quorum)
    |
    |-- TRIGGER_APPEND RPC --> VM3 (127.0.0.1:5003)
    |                            |
    |                            |-- Read local append2.txt
    |                            |-- Execute AppendFile(food.txt, data)
    |
    |-- TRIGGER_APPEND RPC --> VM5 (127.0.0.1:5005)
                                 |
                                 |-- Read local append3.txt
                                 |-- Execute AppendFile(food.txt, data)
    
[All triggers sent concurrently via goroutines, coordinator returns immediately]
```

### Core Components

#### 1. MultiAppendCoordinator (`multiappend.go`)

**Purpose**: Triggers concurrent appends from multiple VMs.

**Key Method**:
```go
func (mac *MultiAppendCoordinator) MultiAppend(
    hydfsFilename string,
    vmAddresses []string,
    localFilenames []string) error
```

**Algorithm**:
1. Validate inputs (VM count must match file count)
2. Launch goroutines for each VM to send TRIGGER_APPEND RPC
3. Return immediately without waiting for completion
4. Each goroutine logs success/failure independently

#### 2. MultiAppendHandler (`multiappend.go`)

**Purpose**: Handles TRIGGER_APPEND requests on target VMs.

**Key Method**:
```go
func (mah *MultiAppendHandler) HandleTriggerAppend(req TriggerAppendReq) TriggerAppendResp
```

**Algorithm**:
1. Receive TRIGGER_APPEND request with local filename and HyDFS filename
2. Read local file from VM's filesystem using `os.ReadFile()`
3. Call existing `fileSystem.AppendFile()` method (reuses entire append logic)
4. Return success/failure response

### Message Types

```go
// TRIGGER_APPEND request
type TriggerAppendReq struct {
    MessageType   string `json:"message_type"`   // "TRIGGER_APPEND"
    LocalFilename string `json:"local_filename"` // Local file on target VM
    HyDFSFilename string `json:"hydfs_filename"` // HyDFS file to append to
}

type TriggerAppendResp struct {
    OK  bool   `json:"ok"`
    Err string `json:"err,omitempty"`
}
```

### CLI Integration

```bash
> multiappend <HyDFSfilename> <VM1,VM2,...> <localfile1,localfile2,...>
```

**Example Usage**:

```bash
# Setup: Create test files on each VM
# On VM1 (5001): echo "Data from VM1" > append_vm1.txt
# On VM3 (5003): echo "Data from VM3" > append_vm3.txt
# On VM5 (5005): echo "Data from VM5" > append_vm5.txt

# Create HyDFS file
> create testfiles/test_10mb.txt food.txt

# Trigger concurrent appends from any VM (e.g., Node2)
> multiappend food.txt 127.0.0.1:5001,127.0.0.1:5003,127.0.0.1:5005 append_vm1.txt,append_vm3.txt,append_vm5.txt

Triggered concurrent appends from 3 VMs to 'food.txt'
Note: Appends are executing asynchronously on target VMs

# Wait a moment, then verify with merge and get
> merge food.txt
> get food.txt retrieved_food.txt

# Check that all 3 appends are present (order may vary by ClientID and timestamp)
```

### Per-Client Ordering Guarantee

Each target VM generates its own **ClientID** and **timestamp** when calling `AppendFile()`:

```go
// In AppendCoordinator (called by each target VM)
clientID := fmt.Sprintf("client_%d", time.Now().UnixNano())
appendTimestamp := time.Now().UnixNano()
```

- **Within same VM**: Multiple successive appends from same VM maintain ordering by timestamp
- **Across VMs**: No global ordering guarantee (eventual consistency)
- **After Merge**: All appends are sorted by (ClientID, Timestamp) for deterministic reconstruction

### Log Events

**Coordinator (Triggering Node)**:
- `MULTIAPPEND_START`: Starting multiappend operation
- `MULTIAPPEND_TRIGGERED`: Sent all triggers
- `MULTIAPPEND_TRIGGER_SUCCESS`: Successfully sent trigger to VM
- `MULTIAPPEND_TRIGGER_FAILED`: Failed to send trigger to VM
- `MULTIAPPEND_SUCCESS`: Operation completed (triggers sent)
- `MULTIAPPEND_ERROR`: Error during multiappend

**Target VMs**:
- `TRIGGER_APPEND_RECEIVED`: Received trigger to append
- `TRIGGER_APPEND_SUCCESS`: Successfully appended file
- `TRIGGER_APPEND_FAILED`: Failed to append file
- `TRIGGER_APPEND_READ_ERROR`: Failed to read local file

**Example Log Output**:

**On Coordinator (127.0.0.1:5002)**:
```
[20:15:30.100] [CLI_COMMAND] User issued multiappend command: 3 VMs -> food.txt
[20:15:30.101] [MULTIAPPEND_START] Triggering concurrent appends from 3 VMs to 'food.txt'
[20:15:30.102] [MULTIAPPEND_TRIGGERED] Triggered 3 concurrent appends
[20:15:30.105] [MULTIAPPEND_TRIGGER_SUCCESS] Triggered append on 127.0.0.1:5001 (append_vm1.txt -> food.txt)
[20:15:30.106] [MULTIAPPEND_TRIGGER_SUCCESS] Triggered append on 127.0.0.1:5003 (append_vm3.txt -> food.txt)
[20:15:30.107] [MULTIAPPEND_TRIGGER_SUCCESS] Triggered append on 127.0.0.1:5005 (append_vm5.txt -> food.txt)
```

**On Target VM1 (127.0.0.1:5001)**:
```
[20:15:30.103] [TRIGGER_APPEND_RECEIVED] Received trigger to append 'append_vm1.txt' -> 'food.txt'
[20:15:30.104] [APPEND_START] Appending to file 'food.txt' (ID=12345...) on 3 replicas
[20:15:30.200] [APPEND_SUCCESS] Appended 75 bytes to 'food.txt'
[20:15:30.201] [TRIGGER_APPEND_SUCCESS] Successfully appended append_vm1.txt (75 bytes) -> food.txt
```

### Use Cases

#### 1. Concurrent Append Testing

**Scenario**: Verify per-client ordering under concurrent load.

```bash
# Trigger 5 concurrent appends from different VMs
> multiappend test.txt 127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003,127.0.0.1:5004,127.0.0.1:5005 a1.txt,a2.txt,a3.txt,a4.txt,a5.txt

# Merge and verify all appends are present
> merge test.txt
> get test.txt result.txt
```

#### 2. Eventual Consistency Demonstration

**Scenario**: Show that system converges to consistent state after concurrent writes.

```bash
# Trigger concurrent appends
> multiappend data.txt VM1,VM2,VM3 file1.txt,file2.txt,file3.txt

# Check file on different replicas before merge
> getfromreplica VM_replica1 data.txt pre_merge_r1.txt
> getfromreplica VM_replica2 data.txt pre_merge_r2.txt
# Files may differ (different append metadata)

# Merge to ensure consistency
> merge data.txt

# Check file on different replicas after merge
> getfromreplica VM_replica1 data.txt post_merge_r1.txt
> getfromreplica VM_replica2 data.txt post_merge_r2.txt
# Files should be identical
```

#### 3. Performance Testing

**Scenario**: Test system throughput under concurrent writes.

```bash
# Trigger 10 concurrent appends (simulate high load)
> multiappend large_file.txt <10 VM addresses> <10 local files>

# Monitor logs for append latency and quorum success rates
```

### Error Handling

#### Invalid Input
```bash
> multiappend test.txt 127.0.0.1:5001,127.0.0.1:5003 file1.txt
Error triggering multiappend: VM count (2) must match file count (1)
```

#### Target VM Unreachable
```
[MULTIAPPEND_TRIGGER_FAILED] Failed to trigger append on 127.0.0.1:9999: connection failed
```
Other VMs continue execution (best-effort).

#### Local File Not Found on Target VM
```
[TRIGGER_APPEND_READ_ERROR] Failed to read local file nonexistent.txt: no such file or directory
[TRIGGER_APPEND_FAILED] Failed to append nonexistent.txt -> food.txt
```

### Performance Characteristics

#### Latency
- **Coordinator**: ~1-5ms to send all triggers (fire-and-forget)
- **Target VM**: Full append latency (~50-200ms depending on quorum response time)
- **No Blocking**: Coordinator doesn't wait for target VMs

#### Throughput
- **Parallel Execution**: All target VMs execute appends simultaneously
- **Network Bound**: Limited by network bandwidth and replica I/O
- **No Centralized Bottleneck**: Each VM coordinates independently

#### Scalability
- **VM Count**: Can trigger appends from N VMs simultaneously
- **File Size**: Limited by append file sizes (loaded into memory)
- **Concurrent Operations**: Multiple multiappend commands can run in parallel

### Comparison: Single Append vs MultiAppend

| Aspect | Single Append | MultiAppend |
|--------|---------------|-------------|
| **Trigger Source** | Single VM | Multiple VMs |
| **Coordination** | One coordinator | N coordinators (one per VM) |
| **ClientID** | Single ClientID | N different ClientIDs |
| **Ordering** | Sequential (if from same VM) | Concurrent (eventual consistency) |
| **Use Case** | Normal operation | Testing/demonstration |
| **Latency** | Single append latency | Max(all append latencies) |

### Integration with Existing Operations

**Compatible Operations**:
- **MERGE**: Reconciles concurrent appends from multiappend
- **GET**: Retrieves file with all appends (sorted by ClientID, Timestamp)
- **APPEND**: Can be mixed with multiappend (all use same append logic)

**Reused Components**:
- `AppendCoordinator.AppendFile()` - Core append logic
- `AppendHandler.HandleAppendFile()` - Replica-side append handling
- RPC infrastructure (TCP connections, JSON encoding)
- Metadata management (AppendEntry tracking)

### Testing Workflow

1. **Create File**:
   ```bash
   > create test.txt base.txt
   ```

2. **Prepare Local Files on Each VM**:
   - VM1: `append1.txt` with "Append from VM1"
   - VM3: `append3.txt` with "Append from VM3"
   - VM5: `append5.txt` with "Append from VM5"

3. **Trigger MultiAppend**:
   ```bash
   > multiappend base.txt 127.0.0.1:5001,127.0.0.1:5003,127.0.0.1:5005 append1.txt,append3.txt,append5.txt
   ```

4. **Verify Logs**:
   - Check coordinator logs for MULTIAPPEND_TRIGGERED
   - Check each target VM logs for TRIGGER_APPEND_SUCCESS
   - Check replica logs for APPEND_FILE_SUCCESS

5. **Merge and Retrieve**:
   ```bash
   > merge base.txt
   > get base.txt result.txt
   ```

6. **Validate Content**:
   - Verify all 3 appends are present in `result.txt`
   - Verify ordering (should be sorted by ClientID, then Timestamp)

## Future Enhancements

### Planned Features

1. **MERGE Operation**: Merge append logs across replicas for convergence ✅ 
2. **DELETE Operation**: Implement file deletion
3. **Replication**: Handle replica failures and re-replication ✅ 
4. **Versioning**: Track file versions and history
5. **Background Merge**: Automatic periodic merging of append logs ✅ 
6. **Direct Replica Access**: Debug tool for manual replica inspection ✅ 
7. **LS Operation**: List file replica locations ✅
8. **LISTSTORE Operation**: List local node's stored files ✅
9. **LIST_MEM_IDS Operation**: List membership sorted by NodeID ✅ 

### Architecture Improvements

1. **Request Batching**: Batch multiple operations
2. **Pipelining**: Pipeline requests to replicas
3. **Caching**: Add local caching for frequently accessed files
4. **Compression**: Add compression for network transfers
5. **Streaming**: Stream large files instead of loading into memory

---

This documentation provides a complete understanding of all file operations including CREATE, GET, APPEND, MERGE (manual and automatic), RE-REPLICATION, and demo operations (LS, LISTSTORE, GET FROM REPLICA, LIST_MEM_IDS), enabling developers and LLMs to understand, maintain, and extend the system effectively.
