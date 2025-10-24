# HyDFS CREATE Module Documentation

## Overview

The CREATE module is the core component of HyDFS Module 3 (File Operations) that implements distributed file creation with consistency guarantees. This module ensures that files are created on multiple replicas with proper quorum-based consensus and handles duplicate file prevention.

## Table of Contents

1. [Architecture Overview](#architecture-overview)
2. [Component Breakdown](#component-breakdown)
3. [Data Flow](#data-flow)
4. [Implementation Details](#implementation-details)
5. [Error Handling](#error-handling)
6. [Integration Points](#integration-points)
7. [Configuration](#configuration)
8. [Testing & Debugging](#testing--debugging)

## Architecture Overview

The CREATE module follows a **coordinator-replica pattern** with the following key principles:

- **Distributed Consensus**: Uses quorum-based replication (N=3, W=2, R=2)
- **Consistent Hashing**: Files are placed on replicas using consistent hashing
- **Hybrid Communication**: TCP for file operations, UDP for gossip
- **Local Storage**: Each node maintains its own file system
- **Duplicate Prevention**: Files cannot be created if they already exist

### High-Level Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Coordinator   │    │    Replica 1    │    │    Replica 2    │
│   (Client)      │    │   (127.0.0.1:   │    │   (127.0.0.1:   │
│                 │    │    5001)        │    │    5002)        │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         │ TCP CREATE_REQ        │                       │
         ├──────────────────────►│                       │
         │                       │                       │
         │ TCP CREATE_REQ        │                       │
         ├───────────────────────┼──────────────────────►│
         │                       │                       │
         │ TCP RESPONSE          │                       │
         │◄──────────────────────┤                       │
         │                       │                       │
         │ TCP RESPONSE          │                       │
         │◄───────────────────────┼──────────────────────┤
         │                       │                       │
         │ Quorum Check          │                       │
         │ (2/3 successes)       │                       │
         │                       │                       │
```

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

### 3. RPCClient (`rpc.go`)

**Purpose**: Handles TCP-based communication between coordinator and replicas.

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
```

**Algorithm**:
1. Calculate TCP port (UDP port + 1000)
2. Establish TCP connection to replica
3. Encode request as JSON and send
4. Decode response from JSON
5. Close connection and return response

### 4. FileSystemHandler (`handler.go`)

**Purpose**: Routes incoming TCP connections to appropriate handlers.

**Key Responsibilities**:
- Accept TCP connections
- Parse incoming JSON requests
- Route requests to correct handlers
- Send responses back to clients

**Core Functions**:

```go
type FileSystemHandler struct {
    createHandler *CreateHandler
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
   - Has `data` field → CREATE_FILE request
   - Has `file_id` field → READ_FILE request
5. Route to appropriate handler
6. Send response back
7. Close connection

### 5. DiskStore (`storage.go`)

**Purpose**: Implements local file system operations.

**Key Responsibilities**:
- Create node-specific storage directories
- Write/read file data and metadata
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
```

**Storage Structure**:
```
storage/
├── 127.0.0.1_5001/
│   ├── file1.txt.data
│   ├── file1.txt.meta
│   ├── file2.txt.data
│   └── file2.txt.meta
├── 127.0.0.1_5002/
│   └── ...
└── 127.0.0.1_5003/
    └── ...
```

### 6. FileSystem (`filesystem.go`)

**Purpose**: Main orchestrator that wires all components together.

**Key Responsibilities**:
- Initialize all components
- Provide public API for file operations
- Manage TCP server lifecycle
- Integrate with other modules

**Core Functions**:

```go
type FileSystem struct {
    createCoordinator *CreateCoordinator
    handler           *FileSystemHandler
    localStore        LocalStore
    routingManager    *routing.RoutingManager
    tcpServer         *network.TCPServer
    logger            *logger.Logger
}

func NewFileSystem(udpServer *network.UDPServer, nodeIDStr string, logger *logger.Logger) *FileSystem
func (fs *FileSystem) CreateFile(filename string, data []byte) error
```

## Data Flow

### Complete CREATE Operation Flow

```mermaid
sequenceDiagram
    participant CLI as CLI Client
    participant FS as FileSystem
    participant CC as CreateCoordinator
    participant RM as RoutingManager
    participant RC as RPCClient
    participant R1 as Replica 1
    participant R2 as Replica 2
    participant R3 as Replica 3

    CLI->>FS: CreateFile("test.txt", data)
    FS->>CC: CreateFile("test.txt", data)
    
    CC->>RM: GetReplicas("test.txt")
    RM-->>CC: [replica1, replica2, replica3]
    
    CC->>RC: SendCreateFileRPC(replica1, req)
    RC->>R1: TCP CREATE_REQ
    R1->>R1: Check file exists
    R1->>R1: Write file + metadata
    R1-->>RC: TCP CREATE_RESP (success)
    RC-->>CC: CreateFileResp{OK: true}
    
    CC->>RC: SendCreateFileRPC(replica2, req)
    RC->>R2: TCP CREATE_REQ
    R2->>R2: Check file exists
    R2->>R2: Write file + metadata
    R2-->>RC: TCP CREATE_RESP (success)
    RC-->>CC: CreateFileResp{OK: true}
    
    CC->>RC: SendCreateFileRPC(replica3, req)
    RC->>R3: TCP CREATE_REQ
    R3->>R3: Check file exists
    R3->>R3: Write file + metadata
    R3-->>RC: TCP CREATE_RESP (success)
    RC-->>CC: CreateFileResp{OK: true}
    
    CC->>CC: Check quorum (3/3 successes >= 2)
    CC-->>FS: Success
    FS-->>CLI: Success
```

### Duplicate File Prevention Flow

```mermaid
sequenceDiagram
    participant CLI as CLI Client
    participant FS as FileSystem
    participant CC as CreateCoordinator
    participant RC as RPCClient
    participant R1 as Replica 1
    participant R2 as Replica 2
    participant R3 as Replica 3

    CLI->>FS: CreateFile("existing.txt", data)
    FS->>CC: CreateFile("existing.txt", data)
    
    CC->>RC: SendCreateFileRPC(replica1, req)
    RC->>R1: TCP CREATE_REQ
    R1->>R1: Check file exists → TRUE
    R1-->>RC: TCP CREATE_RESP (file exists)
    RC-->>CC: CreateFileResp{OK: false, Err: "file already exists"}
    
    CC->>RC: SendCreateFileRPC(replica2, req)
    RC->>R2: TCP CREATE_REQ
    R2->>R2: Check file exists → TRUE
    R2-->>RC: TCP CREATE_RESP (file exists)
    RC-->>CC: CreateFileResp{OK: false, Err: "file already exists"}
    
    CC->>RC: SendCreateFileRPC(replica3, req)
    RC->>R3: TCP CREATE_REQ
    R3->>R3: Check file exists → TRUE
    R3-->>RC: TCP CREATE_RESP (file exists)
    RC-->>CC: CreateFileResp{OK: false, Err: "file already exists"}
    
    CC->>CC: Check quorum (0/3 successes < 2)
    CC-->>FS: Error: quorum not met
    FS-->>CLI: Error: file already exists
```

## Implementation Details

### Message Types (`types.go`)

```go
// Request sent from coordinator to replica
type CreateFileReq struct {
    FileID string `json:"file_id"`  // Filename
    Data   []byte `json:"data"`     // File content
}

// Response sent from replica to coordinator
type CreateFileResp struct {
    OK  bool   `json:"ok"`           // Success/failure
    Err string `json:"err,omitempty"` // Error message if failed
}

// File metadata stored on each replica
type FileMeta struct {
    FileID       string        `json:"file_id"`
    Length       int64         `json:"length"`
    Appends      []AppendEntry `json:"appends"`      // Empty for CREATE
    LastUpdateTS int64         `json:"last_update_ts"`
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

Each file is stored as two files:
- **`filename.data`**: Contains the actual file content
- **`filename.meta`**: Contains JSON metadata

Example metadata:
```json
{
    "file_id": "test.txt",
    "length": 10485760,
    "appends": [],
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
- `CREATE_START`: Coordinator begins CREATE operation
- `CREATE_REPLICA_SUCCESS`: Replica successfully created file
- `CREATE_REPLICA_FAILED`: Replica failed to create file
- `CREATE_SUCCESS`: Coordinator completed CREATE operation
- `CREATE_QUORUM_FAILED`: Quorum not met
- `CREATE_FILE_EXISTS`: File already exists on replica
- `TCP_CREATE_REQUEST`: Received CREATE request via TCP
- `TCP_RESPONSE_SENT`: Sent response via TCP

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
```

### Debugging Tips

1. **Check Logs**: Each node logs to its own file in `logs/`
2. **Verify Storage**: Check `storage/IP_PORT/` directories for files
3. **Network Issues**: Look for `RPC_CONNECT_ERROR` or `TCP_DECODE_ERROR`
4. **Quorum Issues**: Look for `CREATE_QUORUM_FAILED` events
5. **File Conflicts**: Look for `CREATE_FILE_EXISTS` events

### Common Issues

1. **"Ring is empty"**: Membership not established, run `join` command
2. **"Quorum not met"**: Not enough replicas available or responding
3. **"File already exists"**: Trying to create duplicate file
4. **"Connection failed"**: Network issues or replica not running
5. **"TCP decode error"**: JSON parsing issues in message handling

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

## Future Enhancements

### Planned Features

1. **APPEND Operation**: Implement file appending with ordering
2. **MERGE Operation**: Merge append logs across replicas
3. **GET Operation**: Implement file reading with quorum
4. **DELETE Operation**: Implement file deletion
5. **Replication**: Handle replica failures and re-replication

### Architecture Improvements

1. **Request Batching**: Batch multiple operations
2. **Pipelining**: Pipeline requests to replicas
3. **Caching**: Add local caching for frequently accessed files
4. **Compression**: Add compression for network transfers

---

This documentation provides a complete understanding of the CREATE module implementation, enabling developers and LLMs to understand, maintain, and extend the system effectively.
