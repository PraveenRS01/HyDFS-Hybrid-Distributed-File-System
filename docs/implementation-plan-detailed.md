# HyDFS Implementation Plan: Complete Architecture & Data Structures

## Phase-by-Phase Implementation Strategy

### Phase 1: Foundation & Data Structures
**Goal**: Set up core data structures and basic infrastructure

#### 1.1 Project Structure
```
hydfs/
├── cmd/
│   ├── introducer/          # Introducer node binary
│   └── node/                # Regular node binary
├── internal/
│   ├── membership/          # Core membership module
│   │   ├── types.go         # Data structures
│   │   ├── node.go          # Node implementation
│   │   ├── gossip.go        # Gossip protocol
│   │   ├── failure.go       # Failure detection
│   │   ├── ring.go          # Ring management
│   │   └── snapshot.go       # Snapshot API
│   ├── network/             # Network layer
│   │   ├── udp.go           # UDP communication
│   │   └── messages.go      # Message serialization
│   ├── filesystem/          # File operations
│   │   ├── operations.go    # File operations
│   │   ├── replication.go   # Replication logic
│   │   ├── consistency.go   # Consistency management
│   │   └── storage.go       # File storage
│   └── utils/               # Utilities
│       ├── hash.go          # SHA1 hashing
│       └── time.go          # Time utilities
├── pkg/
│   └── api/                 # Public API for Module 2
│       ├── membership.go    # GetRingSnapshot, SubscribeChanges
│       └── commands.go      # list_mem_ids command
├── config/
│   └── default.go           # Default configurations
└── tests/
    ├── unit/                # Unit tests
    └── integration/         # Integration tests
```

#### 1.2 Core Data Structures

##### Node Identity & Status
```go
// NodeID is a numeric identifier for consistent hashing
type NodeID = uint64

// NodeStatus represents the current state of a node
type NodeStatus int
const (
    ALIVE NodeStatus = iota
    SUSPECTED
    FAILED
)

// NodeMode represents the operational mode
type NodeMode int
const (
    ACTIVE NodeMode = iota
    IDLE
)
```

##### Membership Entry
```go
// MembershipEntry represents a node in the membership list
type MembershipEntry struct {
    NodeID       NodeID     // Numeric ring position identifier
    IP           string     // IPv4 address "a.b.c.d"
    Port         uint16     // UDP port (e.g., 5000)
    Timestamp    int64      // Unix seconds at node start
    Heartbeat    uint64     // Increments every T_g
    Incarnation  uint32     // For self-refutation
    Status       NodeStatus // Current status
    LastUpdateNs int64      // Local monotonic time of last update
}
```

##### Configuration
```go
// FDConfig holds failure detection configuration
type FDConfig struct {
    GossipInterval time.Duration // T_g: 400-800ms
    GossipFanout   int           // Peers per round: 2-3
    SuspectTimeout time.Duration // T_suspect: 3*T_g
    FailTimeout    time.Duration // T_fail: 5*T_g
}

// HyDFSConfig holds HyDFS-specific configuration
type HyDFSConfig struct {
    FDConfig
    RingSize        int           // Ring size for consistent hashing (2^m)
    ReplicationFactor int         // Number of replicas (default: 3)
    FileBlockSize   int64         // File block size for storage
    MergeInterval   time.Duration // Background merge interval
}
```

##### Ring Management
```go
// RingSnapshot represents an immutable snapshot of the ring
type RingSnapshot struct {
    Members   map[NodeID]MembershipEntry // Filtered to non-FAILED
    SortedIDs []NodeID                   // Ascending order for ring ops
    StampNs   int64                      // Snapshot creation time
}

// MembershipChanged represents membership change events
type MembershipChanged struct {
    Added   []NodeID // Newly discovered nodes
    Removed []NodeID // Nodes that left (status changes)
}
```

##### File System Structures
```go
// FileBlock represents a block of file data
type FileBlock struct {
    FileID    string    // Unique file identifier
    BlockID   string    // Block identifier within file
    Data      []byte    // Block data
    AppendID  string    // Unique append identifier
    ClientID  string    // Client that created this append
    Timestamp int64     // Creation timestamp
    Checksum  string    // Data integrity checksum
}

// FileMetadata represents file metadata
type FileMetadata struct {
    FileID              string                    // Unique file identifier
    FileName            string                    // HyDFS filename
    TotalBlocks         int                       // Total number of blocks
    LastAppendID        string                    // Last append identifier
    ClientAppendSeqs    map[string][]string       // Client-specific append sequences
    ReplicaNodes        []NodeID                  // Nodes storing replicas
    CreatedAt           int64                     // Creation timestamp
    LastModified        int64                     // Last modification timestamp
    Version             uint64                    // File version number
}

// ReplicationInfo represents replication status
type ReplicationInfo struct {
    FileID          string
    RequiredReplicas int
    CurrentReplicas  []NodeID
    MissingReplicas  []NodeID
    LastReplicated   int64
}
```

##### Main Node Structure
```go
// HyDFSNode represents the main node structure
type HyDFSNode struct {
    // Identity
    IP        string
    Port      uint16
    Timestamp int64
    NodeID    NodeID
    
    // State
    Heartbeat   uint64
    Incarnation uint32
    Mode        NodeMode
    
    // Membership (full snapshot)
    Members   map[NodeID]MembershipEntry
    SortedIDs []NodeID
    
    // Configuration
    Config HyDFSConfig
    
    // File system
    FileBlocks    map[string]*FileBlock      // Local file blocks
    FileMetadata  map[string]*FileMetadata   // Local file metadata
    ReplicationInfo map[string]*ReplicationInfo // Replication status
    
    // Communication
    changeCh      chan MembershipChanged
    IsIntroducer  bool
    UdpSock       *net.UDPConn
    
    // Timers
    gossipTimer    *time.Timer
    failureTimer   *time.Timer
    mergeTimer     *time.Timer
    
    // Concurrency
    mu            sync.RWMutex
    fileMu        sync.RWMutex
    replicationMu sync.RWMutex
    
    // Logging
    logger *logger.Logger
}
```

### Phase 2: Network Layer & Message Protocol
**Goal**: Implement network communication and message handling

#### 2.1 Message Types
```go
// Message represents a network message
type Message struct {
    Type     string                 `json:"type"`
    SenderID NodeID                 `json:"sender_id"`
    Data     map[string]interface{} `json:"data"`
}

// Message types for membership
const (
    MSG_GOSSIP        = "gossip"
    MSG_JOIN_REQUEST  = "join_request"
    MSG_JOIN_RESPONSE = "join_response"
)

// Message types for file operations
const (
    MSG_CREATE_REQUEST  = "create_request"
    MSG_CREATE_RESPONSE = "create_response"
    MSG_GET_REQUEST     = "get_request"
    MSG_GET_RESPONSE    = "get_response"
    MSG_APPEND_REQUEST  = "append_request"
    MSG_APPEND_RESPONSE = "append_response"
    MSG_MERGE_REQUEST   = "merge_request"
    MSG_MERGE_RESPONSE  = "merge_response"
)
```

#### 2.2 Network Layer Methods
```go
// UDPServer represents the UDP communication layer
type UDPServer struct {
    port      int
    listener  *net.UDPConn
    addr      *net.UDPAddr
    bandwidth *metrics.BandwidthMeter
}

// Methods to implement:
func NewUDPServer(port int) *UDPServer
func (s *UDPServer) Start() error
func (s *UDPServer) Stop() error
func (s *UDPServer) SendMessage(addr *net.UDPAddr, message *Message) error
func (s *UDPServer) SendMessageToHost(host string, port int, message *Message) error
func (s *UDPServer) ReceiveMessage() (*Message, *net.UDPAddr, error)
func (s *UDPServer) SetReadDeadline(t time.Time) error
```

### Phase 3: Membership Protocol (Gossip)
**Goal**: Implement gossip-based membership with ring support

#### 3.1 Core Gossip Methods
```go
// GossipNode represents the gossip protocol implementation
type GossipNode struct {
    node        *HyDFSNode
    config      *FDConfig
    isActive    bool
    stopChan    chan struct{}
    logger      *logger.Logger
}

// Methods to implement:
func NewGossipNode(node *HyDFSNode, config *FDConfig, logger *logger.Logger) *GossipNode
func (g *GossipNode) Start() error
func (g *GossipNode) Stop() error
func (g *GossipNode) Leave() error

// Core gossip methods
func (g *GossipNode) gossipLoop()
func (g *GossipNode) sendGossip()
func (g *GossipNode) selectRingPeers(count int) []NodeID  // Ring-based selection
func (g *GossipNode) sendToPeer(peerID NodeID, members map[NodeID]MembershipEntry)

// Message handling
func (g *GossipNode) messageLoop()
func (g *GossipNode) HandleMessage(msg *Message, addr *net.UDPAddr) error
func (g *GossipNode) handleGossipMessage(msg *Message, addr *net.UDPAddr) error
func (g *GossipNode) handleJoinRequest(msg *Message, addr *net.UDPAddr) error
func (g *GossipNode) handleJoinResponse(msg *Message, addr *net.UDPAddr) error

// Membership merge
func (g *GossipNode) mergeMembership(incoming map[NodeID]MembershipEntry)
func (g *GossipNode) handleSelfMerge(incoming *MembershipEntry)
```

#### 3.2 Ring Management Methods
```go
// RingManager handles consistent hashing ring operations
type RingManager struct {
    node    *HyDFSNode
    logger  *logger.Logger
}

// Methods to implement:
func NewRingManager(node *HyDFSNode, logger *logger.Logger) *RingManager
func (r *RingManager) GetRingSnapshot() *RingSnapshot
func (r *RingManager) SubscribeMembershipChanges() <-chan MembershipChanged
func (r *RingManager) GetSuccessors(count int) []NodeID
func (r *RingManager) GetPredecessors(count int) []NodeID
func (r *RingManager) FindSuccessor(key NodeID) NodeID
func (r *RingManager) IsResponsible(key NodeID) bool
func (r *RingManager) RecomputeSortedIDs()
func (r *RingManager) EmitMembershipChange(added, removed []NodeID)
```

### Phase 4: Failure Detection
**Goal**: Implement timeout-based failure detection

#### 4.1 Failure Detection Methods
```go
// FailureDetector handles failure detection
type FailureDetector struct {
    node    *HyDFSNode
    config  *FDConfig
    logger  *logger.Logger
}

// Methods to implement:
func NewFailureDetector(node *HyDFSNode, config *FDConfig, logger *logger.Logger) *FailureDetector
func (f *FailureDetector) Start() error
func (f *FailureDetector) Stop() error
func (f *FailureDetector) failureDetectionLoop()
func (f *FailureDetector) checkFailures()
func (f *FailureDetector) shouldSkipMember(nodeID NodeID, member *MembershipEntry) bool
func (f *FailureDetector) cleanupLoop()
func (f *FailureDetector) cleanupFailed()
```

### Phase 5: File Operations
**Goal**: Implement core file operations

#### 5.1 File Operations Methods
```go
// FileOperations handles file operations
type FileOperations struct {
    node    *HyDFSNode
    logger  *logger.Logger
}

// Methods to implement:
func NewFileOperations(node *HyDFSNode, logger *logger.Logger) *FileOperations
func (f *FileOperations) Create(localFilename, hyDFSfilename string) error
func (f *FileOperations) Get(hyDFSfilename, localFilename string) error
func (f *FileOperations) Append(localFilename, hyDFSfilename string) error
func (f *FileOperations) Merge(hyDFSfilename string) error

// Internal methods
func (f *FileOperations) createFileBlocks(filename string, data []byte) ([]*FileBlock, error)
func (f *FileOperations) replicateFileBlocks(fileID string, blocks []*FileBlock) error
func (f *FileOperations) getFileFromReplicas(fileID string) ([]byte, error)
func (f *FileOperations) appendToFile(fileID string, data []byte) error
func (f *FileOperations) mergeFileVersions(fileID string) error
```

#### 5.2 Replication Methods
```go
// ReplicationManager handles file replication
type ReplicationManager struct {
    node    *HyDFSNode
    logger  *logger.Logger
}

// Methods to implement:
func NewReplicationManager(node *HyDFSNode, logger *logger.Logger) *ReplicationManager
func (r *ReplicationManager) Start() error
func (r *ReplicationManager) Stop() error
func (r *ReplicationManager) ReplicateFile(fileID string, blocks []*FileBlock) error
func (r *ReplicationManager) RebalanceOnJoin(newNodeID NodeID) error
func (r *ReplicationManager) RebalanceOnLeave(leftNodeID NodeID) error
func (r *ReplicationManager) CheckReplicationStatus() error
func (r *ReplicationManager) RepairReplication(fileID string) error
```

### Phase 6: Consistency Management
**Goal**: Implement consistency guarantees

#### 6.1 Consistency Methods
```go
// ConsistencyManager handles consistency guarantees
type ConsistencyManager struct {
    node    *HyDFSNode
    logger  *logger.Logger
}

// Methods to implement:
func NewConsistencyManager(node *HyDFSNode, logger *logger.Logger) *ConsistencyManager
func (c *ConsistencyManager) Start() error
func (c *ConsistencyManager) Stop() error
func (c *ConsistencyManager) mergeLoop()
func (c *ConsistencyManager) BackgroundMerge() error
func (c *ConsistencyManager) TrackClientAppend(clientID, fileID, appendID string) error
func (c *ConsistencyManager) EnsurePerClientOrdering(fileID string) error
func (c *ConsistencyManager) EnsureReadMyWrites(clientID, fileID string) error
```

### Phase 7: Public API & Commands
**Goal**: Implement public API for Module 2 integration

#### 7.1 Public API Methods
```go
// PublicAPI provides the interface for Module 2
type PublicAPI struct {
    node    *HyDFSNode
    logger  *logger.Logger
}

// Methods to implement:
func NewPublicAPI(node *HyDFSNode, logger *logger.Logger) *PublicAPI
func (p *PublicAPI) GetRingSnapshot() *RingSnapshot
func (p *PublicAPI) SubscribeMembershipChanges() <-chan MembershipChanged
func (p *PublicAPI) ListMemIDs() []NodeID
func (p *PublicAPI) GetNodeInfo(nodeID NodeID) (*MembershipEntry, bool)
func (p *PublicAPI) GetRingPosition(nodeID NodeID) NodeID
```

#### 7.2 Command Interface
```go
// CommandHandler handles CLI commands
type CommandHandler struct {
    node    *HyDFSNode
    logger  *logger.Logger
}

// Methods to implement:
func NewCommandHandler(node *HyDFSNode, logger *logger.Logger) *CommandHandler
func (c *CommandHandler) HandleCommand(cmd string, args []string) error
func (c *CommandHandler) ListMemIDs() error
func (c *CommandHandler) ListStore() error
func (c *CommandHandler) GetFromReplica(vmAddress, hyDFSfilename, localFilename string) error
func (c *CommandHandler) MultiAppend(hyDFSfilename string, vms []string, localFiles []string) error
```

### Phase 8: Integration & Testing
**Goal**: Integrate all components and implement testing

#### 8.1 Main Node Integration
```go
// HyDFSNode integration methods
func (n *HyDFSNode) Start() error
func (n *HyDFSNode) Stop() error
func (n *HyDFSNode) Join(introducerAddr string) error
func (n *HyDFSNode) Leave() error
func (n *HyDFSNode) RunCLI() error
```

#### 8.2 Testing Strategy
```go
// Unit tests for each component
func TestMembershipList()
func TestGossipProtocol()
func TestFailureDetection()
func TestFileOperations()
func TestReplication()
func TestConsistency()

// Integration tests
func TestMultiNodeScenario()
func TestFailureRecovery()
func TestFileOperations()
func TestReplication()
```

## Implementation Order

### Week 1: Foundation
1. **Day 1-2**: Project setup, data structures, basic types
2. **Day 3-4**: Network layer, message protocol
3. **Day 5**: Basic node initialization and identity management

### Week 2: Membership Protocol
1. **Day 1-2**: Gossip protocol implementation
2. **Day 3-4**: Ring management and consistent hashing
3. **Day 5**: Failure detection and cleanup

### Week 3: File Operations
1. **Day 1-2**: Basic file operations (create, get)
2. **Day 3-4**: Append and merge operations
3. **Day 5**: Replication logic

### Week 4: Consistency & Integration
1. **Day 1-2**: Consistency management
2. **Day 3-4**: Public API and command interface
3. **Day 5**: Integration testing

### Week 5: Testing & Optimization
1. **Day 1-2**: Unit testing
2. **Day 3-4**: Integration testing
3. **Day 5**: Performance optimization

## Key Design Decisions

### 1. **Data Structure Choices**
- **Numeric NodeID**: For consistent hashing ring operations
- **Immutable Snapshots**: Thread-safe access for Module 2
- **Block-based Storage**: Efficient for large files and appends
- **Client-specific Tracking**: For per-client ordering guarantees

### 2. **Concurrency Model**
- **RWMutex**: For read-heavy membership operations
- **Separate Mutexes**: For different data structures
- **Channel Communication**: For async operations
- **Atomic Operations**: For counters and flags

### 3. **Error Handling**
- **Graceful Degradation**: Continue operating with reduced replicas
- **Retry Mechanisms**: For transient network failures
- **Comprehensive Logging**: For debugging and monitoring
- **Timeout Handling**: For all network operations

### 4. **Performance Optimizations**
- **Ring-based Peer Selection**: O(1) successor lookup
- **Concurrent Operations**: Parallel file operations
- **Efficient Storage**: Block-based file storage
- **Background Processing**: Merge and rebalancing

This plan provides a complete roadmap for implementing HyDFS with clear phases, detailed data structures, and specific methods to implement. Each phase builds on the previous one, ensuring a solid foundation for the distributed file system.
