package routing

import (
	"crypto/sha1"
	"encoding/binary"
	"fmt"
	"sort"
	"sync"

	"hydfs/internal/logger"
	"hydfs/internal/membership"
)

// NodeID type alias for consistency with Module 1
type NodeID = membership.NodeID

// Endpoint represents a node endpoint
type Endpoint struct {
	NodeID NodeID
	IP     string
	Port   uint16
}

// Quorum configuration - hardcoded for 2-failure tolerance
type Quorum struct {
	N int // Total replicas (3)
	R int // Read quorum (2)
	W int // Write quorum (2)
}

// Default quorum configuration
var DefaultQuorum = Quorum{N: 3, R: 2, W: 2}

// HashFile computes fileID using the same logic as NodeID computation
// Uses SHA1 + big-endian conversion (same as ComputeNodeID)
func HashFile(filename string) NodeID {
	hash := sha1.Sum([]byte(filename))
	return binary.BigEndian.Uint64(hash[:8])
}

// ResolveReplicas finds N consecutive successors for a file
// Returns replica NodeIDs and their endpoints
func ResolveReplicas(snap membership.MembershipSnapshot, filename string, N int) ([]NodeID, []Endpoint) {
	if len(snap.Members) == 0 {
		return []NodeID{}, []Endpoint{}
	}

	fileID := HashFile(filename)

	// Get all ALIVE nodes and sort them
	var aliveNodes []NodeID
	for nodeID, entry := range snap.Members {
		if entry.Status == membership.ALIVE {
			aliveNodes = append(aliveNodes, nodeID)
		}
	}

	if len(aliveNodes) == 0 {
		return []NodeID{}, []Endpoint{}
	}

	// Sort nodes by NodeID (ascending order)
	sort.Slice(aliveNodes, func(i, j int) bool {
		return aliveNodes[i] < aliveNodes[j]
	})

	// Binary search to find first node >= fileID (successor)
	pos := sort.Search(len(aliveNodes), func(i int) bool {
		return aliveNodes[i] >= fileID
	})

	// Wrap around if needed (fileID > all nodes)
	if pos >= len(aliveNodes) {
		pos = 0
	}

	// Pick N consecutive successors clockwise (primary + N-1 successors)
	replicaIDs := make([]NodeID, 0, N)
	endpoints := make([]Endpoint, 0, N)

	for i := 0; i < N && i < len(aliveNodes); i++ {
		idx := (pos + i) % len(aliveNodes)
		nodeID := aliveNodes[idx]
		replicaIDs = append(replicaIDs, nodeID)

		// Look up IP:Port from Members map
		if entry, exists := snap.Members[nodeID]; exists {
			endpoints = append(endpoints, Endpoint{
				NodeID: nodeID,
				IP:     entry.IP,
				Port:   entry.Port,
			})
		}
	}

	return replicaIDs, endpoints
}

// PrimaryOfFile checks if current node is primary replica
func PrimaryOfFile(snap membership.MembershipSnapshot, filename string, N int, selfNodeID NodeID) bool {
	replicaIDs, _ := ResolveReplicas(snap, filename, N)
	return len(replicaIDs) > 0 && replicaIDs[0] == selfNodeID
}

// IsIntendedForFile checks if current node should store this file
func IsIntendedForFile(snap membership.MembershipSnapshot, filename string, N int, selfNodeID NodeID) bool {
	replicaIDs, _ := ResolveReplicas(snap, filename, N)
	for _, id := range replicaIDs {
		if id == selfNodeID {
			return true
		}
	}
	return false
}

// GetPrimaryReplica returns the primary replica for a file
func GetPrimaryReplica(snap membership.MembershipSnapshot, filename string) (NodeID, Endpoint, error) {
	replicaIDs, endpoints := ResolveReplicas(snap, filename, 1)
	if len(replicaIDs) == 0 {
		return 0, Endpoint{}, fmt.Errorf("no replicas found")
	}
	return replicaIDs[0], endpoints[0], nil
}

// RoutingManager manages routing operations and subscribes to membership changes
type RoutingManager struct {
	mu              sync.RWMutex
	currentSnapshot membership.MembershipSnapshot
	quorum          Quorum
	logger          *logger.Logger
	selfNodeID      NodeID
	subscribers     []chan membership.MembershipSnapshot // List of subscribers
}

// NewRoutingManager creates a new routing manager
func NewRoutingManager(logger *logger.Logger, selfNodeID NodeID) *RoutingManager {
	return &RoutingManager{
		currentSnapshot: membership.MembershipSnapshot{
			Members:   make(map[membership.NodeID]membership.MembershipEntry),
			Timestamp: 0,
		},
		quorum:     DefaultQuorum,
		logger:     logger,
		selfNodeID: selfNodeID,
	}
}

// UpdateSnapshot updates the current ring snapshot
func (rm *RoutingManager) UpdateSnapshot(snap membership.MembershipSnapshot) {
	rm.mu.Lock()
	oldMemberCount := len(rm.currentSnapshot.Members)
	rm.currentSnapshot = snap
	newMemberCount := len(snap.Members)
	rm.mu.Unlock()

	if rm.logger != nil {
		rm.logger.Log("ROUTING_SNAPSHOT_UPDATED",
			fmt.Sprintf("Updated routing snapshot: %d members (was %d)", newMemberCount, oldMemberCount))

		// Log detailed membership info
		var aliveCount, suspectedCount, failedCount int
		for _, entry := range snap.Members {
			switch entry.Status {
			case membership.ALIVE:
				aliveCount++
			case membership.SUSPECTED:
				suspectedCount++
			case membership.FAILED:
				failedCount++
			}
		}

		rm.logger.Log("ROUTING_MEMBERSHIP_STATUS",
			fmt.Sprintf("Membership status: ALIVE=%d, SUSPECTED=%d, FAILED=%d",
				aliveCount, suspectedCount, failedCount))
	}

	// Notify all subscribers (non-blocking)
	rm.mu.RLock()
	for i, subscriber := range rm.subscribers {
		select {
		case subscriber <- snap:
			// Successfully sent
			if rm.logger != nil {
				rm.logger.Log("ROUTING_NOTIFY_SUBSCRIBER", fmt.Sprintf("Notified subscriber %d", i))
			}
		default:
			// Subscriber is slow, skip (non-blocking)
			if rm.logger != nil {
				rm.logger.Log("ROUTING_SUBSCRIBER_SKIP", fmt.Sprintf("Skipped slow subscriber %d", i))
			}
		}
	}
	rm.mu.RUnlock()
}

// GetReplicas returns replicas for a file using current snapshot
func (rm *RoutingManager) GetReplicas(filename string) ([]NodeID, []Endpoint) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	fileID := HashFile(filename)
	replicaIDs, endpoints := ResolveReplicas(rm.currentSnapshot, filename, rm.quorum.N)

	if rm.logger != nil {
		rm.logger.Log("ROUTING_RESOLVE_REPLICAS",
			fmt.Sprintf("Resolved replicas for file '%s' (ID=%d): %d replicas",
				filename, fileID, len(replicaIDs)))

		for i, endpoint := range endpoints {
			rm.logger.Log("ROUTING_REPLICA_INFO",
				fmt.Sprintf("Replica %d: NodeID=%d, Address=%s:%d",
					i+1, endpoint.NodeID, endpoint.IP, endpoint.Port))
		}
	}

	return replicaIDs, endpoints
}

// IsPrimary checks if current node is primary for a file
func (rm *RoutingManager) IsPrimary(filename string) bool {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	isPrimary := PrimaryOfFile(rm.currentSnapshot, filename, rm.quorum.N, rm.selfNodeID)

	if rm.logger != nil {
		rm.logger.Log("ROUTING_PRIMARY_CHECK",
			fmt.Sprintf("Primary check for file '%s': %t (self=%d)",
				filename, isPrimary, rm.selfNodeID))
	}

	return isPrimary
}

// ShouldStoreFile checks if current node should store a file
func (rm *RoutingManager) ShouldStoreFile(filename string) bool {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	shouldStore := IsIntendedForFile(rm.currentSnapshot, filename, rm.quorum.N, rm.selfNodeID)

	if rm.logger != nil {
		rm.logger.Log("ROUTING_STORE_CHECK",
			fmt.Sprintf("Store check for file '%s': %t (self=%d)",
				filename, shouldStore, rm.selfNodeID))
	}

	return shouldStore
}

// GetPrimaryReplicaForFile returns the primary replica for a file
func (rm *RoutingManager) GetPrimaryReplicaForFile(filename string) (NodeID, Endpoint, error) {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	primaryID, endpoint, err := GetPrimaryReplica(rm.currentSnapshot, filename)

	if rm.logger != nil {
		if err != nil {
			rm.logger.Log("ROUTING_PRIMARY_ERROR",
				fmt.Sprintf("Failed to get primary for file '%s': %v", filename, err))
		} else {
			rm.logger.Log("ROUTING_PRIMARY_FOUND",
				fmt.Sprintf("Primary for file '%s': NodeID=%d, Address=%s:%d",
					filename, primaryID, endpoint.IP, endpoint.Port))
		}
	}

	return primaryID, endpoint, err
}

// GetRingInfo returns current ring information for debugging
func (rm *RoutingManager) GetRingInfo() map[string]interface{} {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	var aliveNodes []NodeID
	for nodeID, entry := range rm.currentSnapshot.Members {
		if entry.Status == membership.ALIVE {
			aliveNodes = append(aliveNodes, nodeID)
		}
	}
	sort.Slice(aliveNodes, func(i, j int) bool {
		return aliveNodes[i] < aliveNodes[j]
	})

	return map[string]interface{}{
		"total_members":   len(rm.currentSnapshot.Members),
		"alive_members":   len(aliveNodes),
		"sorted_node_ids": aliveNodes,
		"quorum":          rm.quorum,
		"self_node_id":    rm.selfNodeID,
		"snapshot_time":   rm.currentSnapshot.Timestamp,
	}
}

// SubscribeToMembershipChanges subscribes to Module 1's membership changes
func (rm *RoutingManager) SubscribeToMembershipChanges(gossipNode *membership.GossipNode) {
	if rm.logger != nil {
		rm.logger.Log("ROUTING_SUBSCRIBE", "Subscribing to membership changes from Module 1")
	}

	changeCh := gossipNode.SubscribeMembershipChanges()

	go func() {
		for snap := range changeCh {
			rm.UpdateSnapshot(snap)
		}

		if rm.logger != nil {
			rm.logger.Log("ROUTING_SUBSCRIPTION_ENDED", "Membership change subscription ended")
		}
	}()
}

// GetQuorum returns the current quorum configuration
func (rm *RoutingManager) GetQuorum() Quorum {
	return rm.quorum
}

// SubscribeToChanges allows other services to subscribe to routing changes
func (rm *RoutingManager) SubscribeToChanges() <-chan membership.MembershipSnapshot {
	ch := make(chan membership.MembershipSnapshot, 5)
	rm.mu.Lock()
	rm.subscribers = append(rm.subscribers, ch)
	rm.mu.Unlock()
	
	if rm.logger != nil {
		rm.logger.Log("ROUTING_SUBSCRIBER_ADDED", fmt.Sprintf("Added subscriber, total subscribers: %d", len(rm.subscribers)))
	}
	
	return ch
}

// IsRingEmpty checks if the ring is empty (no ALIVE nodes)
func (rm *RoutingManager) IsRingEmpty() bool {
	rm.mu.RLock()
	defer rm.mu.RUnlock()

	for _, entry := range rm.currentSnapshot.Members {
		if entry.Status == membership.ALIVE {
			return false
		}
	}
	return true
}
