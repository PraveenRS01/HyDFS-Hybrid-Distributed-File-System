# Membership Failure Detector Design

## Overview

The Membership Failure Detector is a distributed gossip-based protocol that maintains a consistent view of cluster membership across all nodes. It provides failure detection, membership management, and change notifications to other modules in the HyDFS system.

## Core Architecture

### 1. Node Identification System

#### NodeID Computation
```go
func ComputeNodeID(ip string, port uint16, timestamp int64) uint64
```
- **Purpose**: Generates deterministic 64-bit NodeID from node identity
- **Formula**: `SHA1(ip:port:timestamp) mod 2^64`
- **Properties**:
  - Deterministic: Same input always produces same NodeID
  - Unique: Different timestamps ensure uniqueness on rejoin
  - Ring-compatible: 64-bit integer suitable for consistent hashing

#### Node Status States
```go
type NodeStatus int
const (
    ALIVE NodeStatus = iota    // Node is active and responding
    SUSPECTED                  // Node may have failed (intermediate state)
    FAILED                     // Node has definitely failed
)
```

### 2. Data Structures

#### MembershipEntry
```go
type MembershipEntry struct {
    NodeID       NodeID      // Unique 64-bit identifier
    IP           string      // Node IP address
    Port         uint16      // Node port
    Timestamp    int64       // Unix timestamp when node started
    Heartbeat    uint64      // Incremental heartbeat counter
    Status       NodeStatus  // Current node status
    LastUpdateNs int64       // Last update time in nanoseconds
}
```

#### MembershipSnapshot
```go
type MembershipSnapshot struct {
    Members   map[NodeID]MembershipEntry  // Complete membership state
    Timestamp int64                       // Snapshot creation time
}
```
- **Purpose**: Immutable snapshot of membership state
- **Content**: Only includes ALIVE and SUSPECTED nodes (excludes FAILED)
- **Usage**: Sent to Module 2 for ring reconstruction

### 3. Gossip Protocol Implementation

#### Core Components

##### GossipNode Structure
```go
type GossipNode struct {
    membership     *MembershipList        // Local membership state
    udpServer      *network.UDPServer    // UDP communication
    config         *GossipConfig          // Protocol configuration
    isIntroducer   bool                   // Introducer role flag
    isActive       bool                   // Active state flag
    logger         *logger.Logger         // Logging interface
    stopChan       chan struct{}          // Shutdown signal
    isLeaving      bool                   // Graceful leave flag
    leaveStartTime time.Time              // Leave initiation time
    changeCh       chan MembershipSnapshot // Change notification channel
}
```

##### Configuration Parameters
```go
type GossipConfig struct {
    M               int           // Ring bits (64)
    TGossip         time.Duration // Gossip interval (500ms)
    TFail           time.Duration // Failure timeout (2s)
    TSuspect        time.Duration // Suspect timeout (1s)
    TCleanup        time.Duration // Cleanup timeout (3s)
    EnableSuspicion bool          // Enable suspicion mode
    NumPeers        int           // Gossip fanout (3)
}
```

### 4. Protocol Operations

#### Node Lifecycle Management

##### Node Startup
```go
func (g *GossipNode) Start() error
```
- Adds self to membership list
- Emits initial membership snapshot
- Starts background goroutines:
  - `messageLoop()`: Handles incoming messages
  - `gossipLoop()`: Periodic gossip rounds
  - `failureDetectionLoop()`: Failure detection
  - `cleanupLoop()`: Cleanup old failed nodes

##### Node Join Process
```go
func (g *GossipNode) SendJoinRequest(introducerHost string, introducerPort int) error
```
1. **Join Request**: New node sends join request to introducer
2. **Membership Addition**: Introducer adds new node to membership
3. **Join Response**: Introducer sends full membership to new node
4. **Membership Merge**: New node merges received membership
5. **Change Notification**: Both nodes emit membership changes

##### Graceful Leave
```go
func (g *GossipNode) Leave() error
```
1. **Mark as Left**: Updates self status to "Left"
2. **Increment Incarnation**: Increases incarnation number
3. **Gossip Period**: Continues gossiping for 2×TGossip duration
4. **Shutdown**: Gracefully stops after gossip period

#### Gossip Communication

##### Gossip Rounds
```go
func (g *GossipNode) sendGossip()
```
- **Frequency**: Every TGossip interval (500ms)
- **Selection**: Randomly selects NumPeers nodes (3)
- **Content**: Sends complete membership state
- **Targets**: Only ALIVE and SUSPECTED nodes

##### Message Types
1. **gossip**: Periodic membership updates
2. **join_request**: New node joining
3. **join_response**: Introducer response with membership

#### Failure Detection Algorithm

##### Two-Phase Detection (Suspicion Mode)
```go
func (g *GossipNode) checkFailures()
```

**Phase 1: Suspect Detection**
- **Trigger**: Node not seen for TSuspect duration (1s)
- **Action**: Mark node as SUSPECTED
- **Logging**: Prints to CLI: `FAILURE_SUSPECTED`
- **Membership Change**: ❌ No change notification

**Phase 2: Failure Detection**
- **Trigger**: SUSPECTED node not seen for TFail duration (2s)
- **Action**: Mark node as FAILED
- **Logging**: Prints to CLI: `FAILURE_DETECTED`
- **Membership Change**: ✅ Emits change notification

##### Direct Failure Detection (No Suspicion)
- **Trigger**: Node not seen for TFail duration (2s)
- **Action**: Directly mark as FAILED
- **Membership Change**: ✅ Emits change notification

#### Membership Merge Algorithm

##### Core Merge Logic
```go
func (g *GossipNode) mergeMembership(incoming map[string]*Member)
```

**Merge Rules**:
1. **Higher Incarnation**: Always wins (handles rejoins)
2. **Same Incarnation**: Higher heartbeat wins
3. **Suspicion Override**: SUSPECTED can override ALIVE
4. **Self-Refutation**: Self can overcome SUSPECTED with higher incarnation

**State Transitions**:
- `ALIVE → SUSPECTED`: Via gossip or timeout
- `SUSPECTED → FAILED`: Via timeout
- `SUSPECTED → ALIVE`: Via self-refutation
- `FAILED → ALIVE`: Via rejoin (new incarnation)

### 5. Change Detection and Notification System

#### Change Detection Logic
```go
func (g *GossipNode) compareMembership(oldSnap, newSnap MembershipSnapshot) bool
```

**Change Criteria** (Only these trigger notifications):
1. **New Node Added**: ProcessID not in old snapshot
2. **Node Removed**: ProcessID missing from new snapshot
3. **Node Rejoined**: Different timestamp (new incarnation)
4. **Node Failed**: Status changed to FAILED

**Non-Change Events** (No notifications):
- Heartbeat updates
- ALIVE → SUSPECTED transitions
- SUSPECTED → ALIVE transitions (self-refutation)

#### Snapshot Creation
```go
func (g *GossipNode) createSnapshot() MembershipSnapshot
```

**Snapshot Content**:
- **Includes**: ALIVE and SUSPECTED nodes
- **Excludes**: FAILED nodes (removed after cleanup timeout)
- **Sorted**: NodeIDs in ascending order
- **Immutable**: Deep copy of membership state

#### Change Notification
```go
func (g *GossipNode) emitMembershipChange(snap MembershipSnapshot)
```

**Notification Policy**:
- **Channel**: Non-blocking channel with buffer size 5
- **Strategy**: Keep-latest (replaces old notifications if channel full)
- **Logging**: Detailed snapshot contents with node statuses
- **Format**: `Snapshot with X members (ALIVE+SUSPECTED): [NodeID(ip:port,status), ...]`

### 6. Module 2 Integration Interface

#### Subscription Interface
```go
func (g *GossipNode) SubscribeMembershipChanges() <-chan MembershipSnapshot
```

**Usage Pattern**:
```go
// Module 2 subscribes to membership changes
changeCh := gossipNode.SubscribeMembershipChanges()

// Listen for changes
go func() {
    for snap := range changeCh {
        // Rebuild ring from new membership
        ring := buildRingFromSnapshot(snap)
        // Handle membership changes
        handleMembershipChange(ring, snap)
    }
}()
```

#### Snapshot Processing
```go
func buildRingFromSnapshot(snap MembershipSnapshot) []NodeID {
    var aliveNodes []NodeID
    for nodeID, entry := range snap.Members {
        if entry.Status == ALIVE {
            aliveNodes = append(aliveNodes, nodeID)
        }
    }
    // Sort by NodeID for consistent ring order
    sort.Slice(aliveNodes, func(i, j int) bool {
        return aliveNodes[i] < aliveNodes[j]
    })
    return aliveNodes
}
```

### 7. Logging and Monitoring

#### Event Logging
- **File-based**: All events logged to `logs/{nodeID}_{timestamp}.log`
- **CLI Output**: Critical events printed to console
- **Event Types**: 20+ different event types for comprehensive monitoring

#### Key Log Events
- `MEMBERSHIP_CHANGE_EMITTED`: Membership change notifications
- `MEMBERSHIP_SNAPSHOT`: Detailed snapshot contents
- `FAILURE_SUSPECTED`: Node moved to SUSPECTED state
- `FAILURE_DETECTED`: Node moved to FAILED state
- `FAILURE_REMOTE`: Remote failure reports
- `GOSSIP_SENT/RECEIVED`: Gossip communication
- `JOIN_REQUEST/RESPONSE`: Join process events

### 8. Configuration and Tuning

#### Timing Parameters
- **TGossip**: 500ms (gossip frequency)
- **TSuspect**: 1s (suspect timeout)
- **TFail**: 2s (failure timeout)
- **TCleanup**: 3s (cleanup timeout)

#### Performance Characteristics
- **Gossip Fanout**: 3 peers per round
- **Change Channel**: Buffer size 5 (keep-latest policy)
- **Concurrency**: Thread-safe with RWMutex
- **Memory**: Efficient with cleanup of old failed nodes

### 9. Error Handling and Robustness

#### Network Resilience
- **UDP Communication**: Handles packet loss gracefully
- **Timeout Handling**: Non-blocking message reception
- **Retry Logic**: Automatic retry on network errors

#### State Consistency
- **Incarnation Numbers**: Prevent split-brain scenarios
- **Self-Refutation**: Nodes can overcome false suspicions
- **Graceful Degradation**: System continues with partial failures

#### Cleanup Mechanisms
- **Failed Node Removal**: Automatic cleanup after TCleanup timeout
- **Memory Management**: Prevents unbounded growth
- **Resource Cleanup**: Proper goroutine shutdown

### 10. Integration Points

#### Module 2 Interface
- **Change Subscription**: `SubscribeMembershipChanges()`
- **Snapshot Format**: `MembershipSnapshot` with sorted NodeIDs
- **Ring Construction**: Helper functions for ring building

#### Logging Integration
- **MP1 Compatibility**: Structured logging for query interface
- **Event Correlation**: Timestamp-based event tracking
- **Debug Support**: Comprehensive event logging

#### Network Integration
- **UDP Server**: Reuses MP2's UDP communication
- **Message Format**: JSON-based message serialization
- **Address Resolution**: Host:port based addressing

## Summary

The Membership Failure Detector provides a robust, distributed membership management system with:

- **Deterministic NodeIDs**: SHA1-based 64-bit identifiers
- **Two-phase Failure Detection**: SUSPECTED → FAILED progression
- **Gossip-based Dissemination**: Efficient membership propagation
- **Change Notification System**: Module 2 integration interface
- **Comprehensive Logging**: Full event tracking and monitoring
- **Graceful Operations**: Join, leave, and failure handling
- **Thread-safe Design**: Concurrent access with proper synchronization

This design ensures reliable membership management for the HyDFS distributed file system while providing clean interfaces for integration with other system modules.
