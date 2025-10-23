# HyDFS Module 1: Membership & Gossip FD Analysis

## Algorithm Analysis

### Core Components
1. **Node Identity Management**: SHA1(IP:Port:Timestamp) mod 2^m for unique NodeIDs
2. **Full-Snapshot Gossip**: Exchanges complete membership state for fast convergence
3. **Timeout-Based Failure Detection**: Suspect → Failed transitions with configurable timeouts
4. **Ring Ordering**: Sorted NodeIDs for consistent hashing ring operations
5. **Immutable Snapshots**: Safe API for downstream modules (Module 2)

### Key Design Decisions
- **Fail-stop model**: Fresh NodeID on every restart (no recovery)
- **Full snapshot gossip**: Simpler than incremental updates for 10-node system
- **Heartbeat-only comparison**: No timestamp comparison, only heartbeat increments
- **Non-blocking notifications**: Drop-old policy for membership change events
- **Status priority**: FAILED > SUSPECTED > ALIVE for conflict resolution

## Implementation Structure Plan

### Project Organization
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
│   │   ├── failure.go        # Failure detection
│   │   └── snapshot.go       # Snapshot API
│   ├── network/             # Network layer
│   │   ├── udp.go           # UDP communication
│   │   └── messages.go      # Message serialization
│   └── utils/               # Utilities
│       ├── hash.go          # SHA1 hashing
│       └── time.go          # Time utilities
├── pkg/
│   └── api/                 # Public API for Module 2
│       ├── membership.go    # GetRingSnapshot, SubscribeChanges
│       └── commands.go      # list_mem_ids command
├── config/
│   └── default.go           # Default configurations
├── tests/
│   ├── unit/                # Unit tests
│   └── integration/         # Integration tests
└── scripts/
    ├── start_introducer.sh   # Start introducer
    └── start_node.sh        # Start regular node
```

### Data Structures Implementation

#### Core Types (types.go)
```go
type NodeID = uint64
type NodeStatus int
type NodeMode int

type MembershipEntry struct {
    NodeID       NodeID
    IP           string
    Port         uint16
    Timestamp    int64
    Heartbeat    uint64
    Incarnation  uint32
    Status       NodeStatus
    LastUpdateNs int64
}

type FDConfig struct {
    GossipInterval time.Duration
    GossipFanout   int
    SuspectTimeout time.Duration
    FailTimeout    time.Duration
}

type RingSnapshot struct {
    Members   map[NodeID]MembershipEntry
    SortedIDs []NodeID
    StampNs   int64
}

type MembershipChanged struct {
    Added   []NodeID
    Removed []NodeID
}

type Node struct {
    // Identity
    IP        string
    Port      uint16
    Timestamp int64
    NodeID    NodeID
    
    // State
    Heartbeat   uint64
    Incarnation uint32
    Mode        NodeMode
    
    // Membership
    Members   map[NodeID]MembershipEntry
    SortedIDs []NodeID
    
    // Configuration
    Cfg FDConfig
    
    // Communication
    changeCh    chan MembershipChanged
    IsIntroducer bool
    UdpSock     *net.UDPConn
    
    // Timers
    gossipTimer    *time.Timer
    failureTimer   *time.Timer
}
```

### Implementation Phases

#### Phase 1: Core Infrastructure (Week 1)
1. **Project Setup**
   - Initialize Go module
   - Set up project structure
   - Create basic types and interfaces

2. **Network Layer**
   - UDP socket management
   - Message serialization/deserialization
   - Basic send/receive functionality

3. **Node Identity**
   - SHA1 hashing implementation
   - NodeID generation
   - Timestamp management

#### Phase 2: Basic Membership (Week 2)
1. **Node Initialization**
   - StartNode implementation
   - Self-registration
   - Basic state management

2. **Join Protocol**
   - JOIN_REQUEST handling
   - JOIN_RESPONSE processing
   - Introducer logic

3. **Basic Gossip**
   - GOSSIP message handling
   - Membership update logic
   - SortedIDs maintenance

#### Phase 3: Failure Detection (Week 3)
1. **Timeout Management**
   - Timer scheduling
   - Failure scan implementation
   - Status transitions (ALIVE → SUSPECTED → FAILED)

2. **Gossip Protocol**
   - Heartbeat comparison logic
   - Status priority handling
   - Conflict resolution

3. **State Transitions**
   - TransitionToFailed implementation
   - Clean shutdown procedures

#### Phase 4: API and Integration (Week 4)
1. **Snapshot API**
   - GetRingSnapshot implementation
   - Immutable snapshot creation
   - Thread-safe access

2. **Notification System**
   - Membership change notifications
   - Non-blocking channel management
   - Event coalescing

3. **Command Interface**
   - list_mem_ids implementation
   - CLI integration
   - Debug output

#### Phase 5: Testing and Optimization (Week 5)
1. **Unit Testing**
   - Individual component tests
   - Mock network layer
   - Edge case testing

2. **Integration Testing**
   - Multi-node scenarios
   - Failure injection
   - Performance testing

3. **Optimization**
   - Performance tuning
   - Memory optimization
   - Network efficiency

### Key Implementation Considerations

#### Concurrency Safety
- **Mutex protection**: Protect shared state (Members, SortedIDs)
- **Channel communication**: Use channels for async operations
- **Atomic operations**: Use atomic operations for counters
- **Snapshot isolation**: Ensure snapshots are truly immutable

#### Error Handling
- **Network errors**: Retry mechanisms, timeout handling
- **Invalid messages**: Graceful degradation, logging
- **State corruption**: Validation, recovery procedures
- **Resource exhaustion**: Memory limits, connection limits

#### Performance Optimization
- **Efficient sorting**: Maintain sorted order incrementally
- **Memory management**: Reuse data structures, avoid allocations
- **Network batching**: Batch operations when possible
- **Timer optimization**: Use single timer for multiple operations

#### Testing Strategy
- **Unit tests**: Test individual functions and methods
- **Integration tests**: Test multi-node scenarios
- **Failure tests**: Inject failures and test recovery
- **Performance tests**: Measure gossip convergence time

### Dependencies and Integration Points

#### Module 2 Integration
- **GetRingSnapshot()**: Provide immutable membership view
- **SubscribeMembershipChanges()**: Notify of membership changes
- **SortedIDs**: Enable O(1) ring traversal
- **NodeID → IP:Port mapping**: Enable direct communication

#### External Dependencies
- **Go standard library**: net, time, crypto/sha1, encoding/json
- **No external packages**: Keep dependencies minimal
- **System resources**: UDP sockets, timers, file descriptors

### Configuration Management
```go
var DefaultConfig = FDConfig{
    GossipInterval: 500 * time.Millisecond,
    GossipFanout:   3,
    SuspectTimeout: 1500 * time.Millisecond, // 3 * GossipInterval
    FailTimeout:    2500 * time.Millisecond, // 5 * GossipInterval
}
```

### Monitoring and Debugging
- **Structured logging**: JSON logs for easy parsing
- **Metrics collection**: Gossip frequency, failure detection time
- **Debug commands**: list_mem_ids, status queries
- **Health checks**: Node liveness verification

This structure provides a solid foundation for implementing the membership module while maintaining clean separation of concerns and enabling easy integration with subsequent modules.
