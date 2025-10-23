# HyDFS Module 1: Final Design Specification

## Algorithm Deep Analysis

### Core Design Principles

#### 1. Fail-Stop Model with Fresh Identity
- **Every restart = new identity**: SHA1(IP:Port:Timestamp) mod 2^m
- **No recovery attempts**: Failed nodes must restart with new NodeID
- **Clean slate**: Delete all stored data before rejoining
- **Ring correctness**: Ensures no stale references in the ring

#### 2. Full-Snapshot Gossip Strategy
- **Why full snapshot?**: Simpler than incremental updates for 10-node system
- **Fast convergence**: Complete state exchange ensures quick consistency
- **No version vectors**: Heartbeat-only comparison eliminates complex versioning
- **Memory trade-off**: Higher bandwidth but simpler logic

#### 3. Timeout-Based Failure Detection
- **Two-phase detection**: ALIVE → SUSPECTED → FAILED
- **Configurable timeouts**: T_suspect = 3*T_g, T_fail = 5*T_g
- **Local timestamps**: LastUpdateNs tracks when entry was last updated
- **Graceful degradation**: System continues with reduced membership

## Detailed Data Structure Design

### Core Types
```go
type NodeID = uint64  // SHA1(IP:Port:Timestamp) mod 2^m

type NodeStatus int
const (
    ALIVE NodeStatus = iota
    SUSPECTED
    FAILED
)

type NodeMode int
const (
    ACTIVE NodeMode = iota  // Normal operation
    IDLE                    // Self-marked FAILED, quiescent
)
```

### Membership Entry
```go
type MembershipEntry struct {
    NodeID       NodeID     // Ring position identifier
    IP           string     // IPv4 address "a.b.c.d"
    Port         uint16     // UDP port (e.g., 5000)
    Timestamp    int64      // Unix seconds at node start
    Heartbeat    uint64     // Increments every T_g
    Incarnation  uint32     // For self-refutation (optional)
    Status       NodeStatus // Current status
    LastUpdateNs int64      // Local monotonic time of last update
}
```

### Configuration
```go
type FDConfig struct {
    GossipInterval time.Duration // T_g: 400-800ms
    GossipFanout   int           // Peers per round: 2-3
    SuspectTimeout time.Duration // T_suspect: 3*T_g
    FailTimeout    time.Duration // T_fail: 5*T_g
}
```

### Immutable Snapshot API
```go
type RingSnapshot struct {
    Members   map[NodeID]MembershipEntry // Filtered to non-FAILED
    SortedIDs []NodeID                   // Ascending order for ring ops
    StampNs   int64                      // Snapshot creation time
}

type MembershipChanged struct {
    Added   []NodeID // Newly discovered nodes
    Removed []NodeID // Nodes that left (status changes)
}
```

## Message Protocol Design

### Message Types
1. **JOIN_REQUEST**: New node joining the system
2. **JOIN_RESPONSE**: Introducer's response with full membership
3. **GOSSIP**: Periodic membership exchange

### Message Structure
```json
// JOIN_REQUEST
{
    "type": "JOIN_REQUEST",
    "ip": "10.0.0.5",
    "port": 5000,
    "timestamp": 1729100000,
    "node_id": "123456789",
    "heartbeat": 0,
    "incarnation": 0
}

// JOIN_RESPONSE
{
    "type": "JOIN_RESPONSE",
    "ok": true,
    "membership": [
        {
            "node_id": "111",
            "ip": "10.0.0.1",
            "port": 5000,
            "timestamp": 1729090000,
            "heartbeat": 42,
            "incarnation": 0,
            "status": "ALIVE"
        }
        // ... all known entries including FAILED
    ]
}

// GOSSIP
{
    "type": "GOSSIP",
    "sender_id": "111",
    "sender_hb": 100,
    "sender_inc": 0,
    "membership": [
        // ... full membership snapshot
    ]
}
```

## Algorithm Implementation Details

### 1. Node Initialization
```go
func StartNode(ip string, port uint16, isIntroducer bool, cfg FDConfig) *Node {
    // 1. Generate fresh identity
    timestamp := time.Now().Unix()
    nodeID := generateNodeID(ip, port, timestamp)
    
    // 2. Initialize self-entry
    self := MembershipEntry{
        NodeID:       nodeID,
        IP:           ip,
        Port:         port,
        Timestamp:    timestamp,
        Heartbeat:    0,
        Incarnation:  0,
        Status:       ALIVE,
        LastUpdateNs: time.Now().UnixNano(),
    }
    
    // 3. Set up data structures
    members := make(map[NodeID]MembershipEntry)
    members[nodeID] = self
    sortedIDs := []NodeID{nodeID}
    
    // 4. Initialize timers and networking
    // 5. Start gossip and failure detection
}
```

### 2. Join Protocol
```go
func (n *Node) Join(introducerAddr string) error {
    // 1. Send JOIN_REQUEST
    req := JoinRequest{
        Type:       "JOIN_REQUEST",
        IP:         n.IP,
        Port:       n.Port,
        Timestamp:  n.Timestamp,
        NodeID:     n.NodeID,
        Heartbeat:  0,
        Incarnation: 0,
    }
    
    // 2. Wait for JOIN_RESPONSE
    // 3. Update membership with received snapshot
    // 4. Ensure self is present and ALIVE
    // 5. Recompute SortedIDs
    // 6. Emit membership change notification
}
```

### 3. Gossip Protocol
```go
func (n *Node) TickGossip() {
    if n.Mode != ACTIVE {
        return
    }
    
    // 1. Increment heartbeat
    n.Heartbeat++
    n.Members[n.NodeID].Heartbeat = n.Heartbeat
    n.Members[n.NodeID].LastUpdateNs = time.Now().UnixNano()
    
    // 2. Select random peers
    peers := n.selectRandomPeers(n.Cfg.GossipFanout)
    
    // 3. Send GOSSIP to each peer
    for _, peerID := range peers {
        n.sendGossip(peerID)
    }
}
```

### 4. Gossip Processing
```go
func (n *Node) OnGossip(msg GossipMessage) {
    beforeSet := n.getMemberSet()
    
    for _, entry := range msg.Membership {
        if existing, exists := n.Members[entry.NodeID]; exists {
            // Update existing entry
            if entry.Heartbeat > existing.Heartbeat {
                // Accept newer heartbeat
                n.updateEntry(entry)
            } else if entry.Heartbeat == existing.Heartbeat {
                // Same heartbeat: check status priority
                if n.getStatusPriority(entry.Status) > n.getStatusPriority(existing.Status) {
                    n.updateEntryStatus(entry.NodeID, entry.Status)
                }
            }
            // Ignore stale heartbeats
        } else {
            // New member discovered
            n.addNewMember(entry)
        }
    }
    
    // Check for changes and emit notifications
    afterSet := n.getMemberSet()
    if !beforeSet.Equal(afterSet) || n.statusChanged {
        n.recomputeSortedIDs()
        n.emitMembershipChange(beforeSet, afterSet)
    }
}
```

### 5. Failure Detection
```go
func (n *Node) TickFailureScan() {
    now := time.Now().UnixNano()
    statusChanged := false
    
    for nodeID, entry := range n.Members {
        if nodeID == n.NodeID {
            continue // Skip self
        }
        
        delta := now - entry.LastUpdateNs
        
        if entry.Status == ALIVE && delta >= n.Cfg.SuspectTimeout.Nanoseconds() {
            n.Members[nodeID].Status = SUSPECTED
            n.Members[nodeID].LastUpdateNs = now
            statusChanged = true
        }
        
        if delta >= n.Cfg.FailTimeout.Nanoseconds() {
            n.Members[nodeID].Status = FAILED
            n.Members[nodeID].LastUpdateNs = now
            statusChanged = true
        }
    }
    
    if statusChanged {
        n.recomputeSortedIDs()
        n.emitStatusChange()
    }
}
```

## Key Design Decisions

### 1. Concurrency Model
- **Mutex protection**: Protect shared state (Members, SortedIDs)
- **Channel notifications**: Non-blocking membership change notifications
- **Atomic operations**: Use atomic operations for heartbeat counters
- **Snapshot isolation**: Ensure snapshots are truly immutable

### 2. Error Handling Strategy
- **Network errors**: Retry with exponential backoff
- **Invalid messages**: Log and ignore, don't crash
- **State corruption**: Validate entries before processing
- **Resource exhaustion**: Implement limits and cleanup

### 3. Performance Optimizations
- **Incremental sorting**: Maintain SortedIDs order incrementally
- **Memory reuse**: Reuse data structures to avoid allocations
- **Efficient lookups**: Use maps for O(1) NodeID lookups
- **Timer batching**: Use single timer for multiple operations

### 4. Integration Points for Module 2
- **GetRingSnapshot()**: Thread-safe immutable snapshot
- **SubscribeMembershipChanges()**: Non-blocking change notifications
- **SortedIDs**: Enable O(1) ring traversal for consistent hashing
- **NodeID → IP:Port mapping**: Enable direct communication

## Testing Strategy

### Unit Tests
- **Individual functions**: Test each algorithm step in isolation
- **Mock network**: Use mock UDP for testing without network
- **Edge cases**: Test boundary conditions and error cases
- **Concurrency**: Test thread safety and race conditions

### Integration Tests
- **Multi-node scenarios**: Test with 3-10 nodes
- **Failure injection**: Test failure detection and recovery
- **Network partitions**: Test split-brain scenarios
- **Performance**: Measure gossip convergence time

### Stress Tests
- **High churn**: Rapid node joins/leaves
- **Network delays**: Simulate network latency
- **Message loss**: Test with dropped messages
- **Memory pressure**: Test with limited memory

## Configuration Recommendations

### Default Configuration
```go
var DefaultConfig = FDConfig{
    GossipInterval: 500 * time.Millisecond,  // T_g
    GossipFanout:   3,                       // Peers per round
    SuspectTimeout: 1500 * time.Millisecond, // 3 * T_g
    FailTimeout:    2500 * time.Millisecond, // 5 * T_g
}
```

### Tuning Guidelines
- **GossipInterval**: 400-800ms for 10-node system
- **GossipFanout**: 2-3 peers for good coverage
- **Timeouts**: 3x and 5x gossip interval for detection
- **Buffer sizes**: Size channels for expected load

This design provides a solid foundation for implementing the membership module with clear separation of concerns, robust error handling, and efficient performance characteristics.
