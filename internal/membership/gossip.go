package membership

import (
	"crypto/sha1"
	"encoding/binary"
	"fmt"
	"math/rand"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/network"
)

// NodeID type alias for uint64
type NodeID = uint64

// NodeStatus represents the status of a node
type NodeStatus int

const (
	ALIVE NodeStatus = iota
	SUSPECTED
	FAILED
)

func (s NodeStatus) String() string {
	return [...]string{"ALIVE", "SUSPECTED", "FAILED"}[s]
}

// MembershipEntry represents a node in the membership list
type MembershipEntry struct {
	NodeID       NodeID
	IP           string
	Port         uint16
	Timestamp    int64 // Unix seconds at node start
	Heartbeat    uint64
	Status       NodeStatus
	LastUpdateNs int64 // Monotonic time of last update
}

// MembershipSnapshot represents a complete membership state
type MembershipSnapshot struct {
	Members   map[NodeID]MembershipEntry
	Timestamp int64
}

// FDConfig holds failure detection configuration
type FDConfig struct {
	M              int // Ring bits (64)
	GossipInterval time.Duration
	GossipFanout   int
	SuspectTimeout time.Duration
	FailTimeout    time.Duration
}

// ComputeNodeID generates deterministic ring ID from IP:Port:Timestamp
func ComputeNodeID(ip string, port uint16, timestamp int64) uint64 {
	idStr := fmt.Sprintf("%s:%d:%d", ip, port, timestamp)
	hash := sha1.Sum([]byte(idStr))
	return binary.BigEndian.Uint64(hash[:8])
}

// ParseNodeIDString parses CLI string format to components
func ParseNodeIDString(nodeIDStr string) (ip string, port uint16, timestamp int64, err error) {
	parts := strings.Split(nodeIDStr, ":")
	if len(parts) != 3 {
		return "", 0, 0, fmt.Errorf("invalid node ID format")
	}

	ip = parts[0]
	portUint64, err := strconv.ParseUint(parts[1], 10, 16)
	if err != nil {
		return "", 0, 0, err
	}

	timestamp, err = strconv.ParseInt(parts[2], 10, 64)
	if err != nil {
		return "", 0, 0, err
	}

	return ip, uint16(portUint64), timestamp, nil
}

// Member represents a node in the membership list
type Member struct {
	ID        string `json:"id"`
	Heartbeat int64  `json:"heartbeat"`
	State     string `json:"state"`
	Inc       int64  `json:"inc"`
	LastSeen  int64  `json:"last_seen"`
}

// GossipConfig holds gossip-specific configuration
type GossipConfig struct {
	M               int // Ring bits (64)
	TGossip         time.Duration
	TFail           time.Duration
	TSuspect        time.Duration
	TCleanup        time.Duration
	EnableSuspicion bool
	NumPeers        int
}

// GossipNode represents a gossip protocol implementation
type GossipNode struct {
	membership     *MembershipList
	udpServer      *network.UDPServer
	config         *GossipConfig
	isIntroducer   bool
	isActive       bool
	logger         *logger.Logger
	stopChan       chan struct{}
	isLeaving      bool
	leaveStartTime time.Time

	// Change detection and emission
	changeCh chan MembershipSnapshot
}

// MembershipList represents the membership list
type MembershipList struct {
	mu      sync.RWMutex
	entries map[string]*Member
	nodeID  string
}

// Constants for timing intervals
const (
	FailureCheckInterval = 500 * time.Millisecond
	LeaveCheckInterval   = 100 * time.Millisecond
	MessageTimeout       = 100 * time.Millisecond
)

// NewMembershipList creates a new membership list
func NewMembershipList(nodeID string) *MembershipList {
	return &MembershipList{
		entries: make(map[string]*Member),
		nodeID:  nodeID,
	}
}

// NewGossipNode creates a new gossip node
func NewGossipNode(membership *MembershipList, udpServer *network.UDPServer, config *GossipConfig, isIntroducer bool, logger *logger.Logger) *GossipNode {
	node := &GossipNode{
		membership:     membership,
		udpServer:      udpServer,
		config:         config,
		isIntroducer:   isIntroducer,
		isActive:       true,
		logger:         logger,
		stopChan:       make(chan struct{}),
		isLeaving:      false,
		leaveStartTime: time.Time{},
		changeCh:       make(chan MembershipSnapshot, 5), // Buffer size 5, keep-latest policy
	}

	if logger != nil {
		logger.Log("GOSSIP_INIT", fmt.Sprintf("Gossip node created (introducer: %t)", isIntroducer))
	}

	return node
}

// CompareMembership checks if membership has changed (only FAILED status changes count)
func (g *GossipNode) compareMembership(oldSnap, newSnap MembershipSnapshot) bool {
	// Quick check: different number of members
	if len(oldSnap.Members) != len(newSnap.Members) {
		return true // Changed
	}

	// Deep check: compare each ProcessID + Status
	for nodeID, newEntry := range newSnap.Members {
		oldEntry, exists := oldSnap.Members[nodeID]
		if !exists {
			return true // New ProcessID added
		}

		// Only consider FAILED status changes as actual changes
		// SUSPECTED transitions don't count as changes
		if oldEntry.Status != FAILED && newEntry.Status == FAILED {
			return true // ProcessID moved to FAILED
		}

		// Check if ProcessID was removed (different timestamp = rejoin)
		if oldEntry.Timestamp != newEntry.Timestamp {
			return true // ProcessID changed (rejoin)
		}
	}

	// Check if any ProcessID was removed
	for nodeID := range oldSnap.Members {
		if _, exists := newSnap.Members[nodeID]; !exists {
			return true // ProcessID removed
		}
	}

	return false // No change
}

// createSnapshot creates current membership snapshot
func (g *GossipNode) createSnapshot() MembershipSnapshot {
	g.membership.mu.RLock()
	defer g.membership.mu.RUnlock()

	// Convert old Member format to new MembershipEntry format
	// Only include ALIVE nodes in the snapshot
	membersCopy := make(map[NodeID]MembershipEntry)
	for idStr, member := range g.membership.entries {
		// Parse the old string ID to get components
		ip, port, timestamp, err := ParseNodeIDString(idStr)
		if err != nil {
			continue // Skip invalid entries
		}

		nodeID := ComputeNodeID(ip, port, timestamp)

		// Convert state string to NodeStatus
		var status NodeStatus
		switch member.State {
		case "Alive":
			status = ALIVE
		case "Suspected":
			status = SUSPECTED
		case "Failed":
			status = FAILED
		default:
			status = ALIVE
		}

		// Include ALIVE and SUSPECTED nodes in the snapshot (exclude only FAILED)
		if status != FAILED {
			membersCopy[nodeID] = MembershipEntry{
				NodeID:       nodeID,
				IP:           ip,
				Port:         port,
				Timestamp:    timestamp,
				Heartbeat:    uint64(member.Heartbeat),
				Status:       status,
				LastUpdateNs: member.LastSeen * 1000000, // Convert to nanoseconds
			}
		}
	}

	return MembershipSnapshot{
		Members:   membersCopy,
		Timestamp: time.Now().UnixNano(),
	}
}

// EmitMembershipChange sends snapshot to Module 2 (non-blocking)
func (g *GossipNode) emitMembershipChange(snap MembershipSnapshot) {
	// Log the snapshot contents (sorted by NodeID)
	var nodeIDs []NodeID
	for nodeID := range snap.Members {
		nodeIDs = append(nodeIDs, nodeID)
	}

	// Sort NodeIDs in ascending order
	sort.Slice(nodeIDs, func(i, j int) bool {
		return nodeIDs[i] < nodeIDs[j]
	})

	// Create sorted snapshot description
	var snapshotDesc strings.Builder
	snapshotDesc.WriteString(fmt.Sprintf("Snapshot with %d members (ALIVE+SUSPECTED): [", len(snap.Members)))
	for i, nodeID := range nodeIDs {
		if i > 0 {
			snapshotDesc.WriteString(", ")
		}
		entry := snap.Members[nodeID]
		snapshotDesc.WriteString(fmt.Sprintf("%d(%s:%d,%s)", nodeID, entry.IP, entry.Port, entry.Status))
	}
	snapshotDesc.WriteString("]")

	select {
	case g.changeCh <- snap:
		// Successfully sent
		if g.logger != nil {
			g.logger.Log("MEMBERSHIP_CHANGE_EMITTED", fmt.Sprintf("Emitted membership change with %d members", len(snap.Members)))
			g.logger.Log("MEMBERSHIP_SNAPSHOT", snapshotDesc.String())
		}
	default:
		// Channel full, drain old notifications and send latest
		select {
		case <-g.changeCh:
			// Removed one old notification
		default:
			// Channel still full, try again
		}

		// Now try to send the latest notification
		select {
		case g.changeCh <- snap:
			// Successfully sent latest
			if g.logger != nil {
				g.logger.Log("MEMBERSHIP_CHANGE_EMITTED", fmt.Sprintf("Emitted latest membership change with %d members (replaced old)", len(snap.Members)))
				g.logger.Log("MEMBERSHIP_SNAPSHOT", snapshotDesc.String())
			}
		default:
			// Still can't send (shouldn't happen with proper buffer size)
			if g.logger != nil {
				g.logger.Log("MEMBERSHIP_CHANGE_DROPPED", "Failed to emit membership change (buffer issue)")
			}
		}
	}
}

// SubscribeMembershipChanges returns read-only channel for Module 2
func (g *GossipNode) SubscribeMembershipChanges() <-chan MembershipSnapshot {
	return g.changeCh
}

// Start starts the gossip protocol
func (g *GossipNode) Start() error {
	g.membership.AddSelf()

	if g.logger != nil {
		g.logger.Log("GOSSIP_START", "Starting gossip protocol")
	}

	// Emit initial membership change (self only)
	initialSnap := g.createSnapshot()
	g.emitMembershipChange(initialSnap)

	// Start message receiving loop
	go g.messageLoop()

	// Start gossip loop
	go g.gossipLoop()

	// Start failure detection loop
	go g.failureDetectionLoop()

	// Start cleanup loop
	go g.cleanupLoop()

	return nil
}

// Stop stops the gossip protocol
func (g *GossipNode) Stop() error {
	g.isActive = false

	if g.logger != nil {
		g.logger.Log("GOSSIP_STOP", "Stopping gossip protocol")
	}

	select {
	case <-g.stopChan:
	default:
		close(g.stopChan)
	}
	return nil
}

// Leave initiates a graceful leave process
func (g *GossipNode) Leave() error {
	if g.logger != nil {
		g.logger.Log("LEAVE_INITIATED", "Initiating graceful leave")
	}

	// Mark self as "Left" and increment incarnation
	self := g.membership.GetSelf()
	if self != nil {
		g.membership.UpdateMember(g.membership.GetNodeID(), self.Heartbeat, "Left", self.Inc+1)
		if g.logger != nil {
			g.logger.Log("LEAVE_STATE_CHANGE", fmt.Sprintf("Marked self as Left (inc=%d)", self.Inc+1))
		}
	}

	// Start leave gossip period
	g.isLeaving = true
	g.leaveStartTime = time.Now()

	// Continue gossiping for 2 * TGossip and shut down gracefully
	go g.leaveMonitoringLoop()

	return nil
}

// SendJoinRequest sends a join request to an introducer
func (g *GossipNode) SendJoinRequest(introducerHost string, introducerPort int) error {
	joinTimestamp := time.Now().UnixMilli()
	nodeID := g.membership.GetNodeID()

	if g.logger != nil {
		g.logger.Log("JOIN_REQUEST_PREPARE", fmt.Sprintf("Preparing join request to %s:%d", introducerHost, introducerPort))
	}

	request := &network.Message{
		Type:     "join_request",
		SenderID: nodeID,
		Data: map[string]interface{}{
			"node_id":        nodeID,
			"join_timestamp": joinTimestamp,
		},
	}

	// Send to introducer
	err := g.udpServer.SendMessageToHost(introducerHost, introducerPort, request)

	if g.logger != nil {
		if err != nil {
			g.logger.Log("JOIN_REQUEST_ERROR", fmt.Sprintf("Failed to send join request to %s:%d: %v", introducerHost, introducerPort, err))
		} else {
			g.logger.Log("JOIN_REQUEST_SENT", fmt.Sprintf("Sent join request to %s:%d (timestamp=%d)", introducerHost, introducerPort, joinTimestamp))
		}
	}

	return err
}

// messageLoop continuously receives and handles messages
func (g *GossipNode) messageLoop() {
	for {
		select {
		case <-g.stopChan:
			return
		default:
			// Dormant state if protocol is not active
			if !g.isActive {
				continue
			}

			g.udpServer.SetReadDeadline(time.Now().Add(MessageTimeout))

			msg, addr, err := g.udpServer.ReceiveMessage()
			if err != nil {
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					continue
				}
				continue
			}

			// Process all messages

			g.HandleMessage(msg, addr)
		}
	}
}

// gossipLoop runs the periodic gossip rounds
func (g *GossipNode) gossipLoop() {
	ticker := time.NewTicker(g.config.TGossip)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if g.isActive || g.isLeaving {
				g.sendGossip()
			}
		case <-g.stopChan:
			return
		}
	}
}

// sendGossip sends gossip to random peers
func (g *GossipNode) sendGossip() {
	g.membership.UpdateSelf()

	// Get alive peers
	peers := g.membership.GetAlivePeers()
	if len(peers) == 0 {
		if g.logger != nil {
			g.logger.Log("GOSSIP_SKIP", "No alive peers available for gossip")
		}
		return
	}

	// Select random peers for gossip
	numToSelect := g.config.NumPeers
	if len(peers) < numToSelect {
		numToSelect = len(peers)
	}
	selectedPeers := g.selectRandomPeers(peers, numToSelect)

	members := g.membership.GetAllMembers()

	if g.logger != nil {
		g.logger.Log("GOSSIP_SEND", fmt.Sprintf("Sending gossip to %d peers: %v (total members: %d)", len(selectedPeers), selectedPeers, len(members)))
	}

	for _, peer := range selectedPeers {
		go g.sendToPeer(peer, members)
	}
}

// selectRandomPeers selects random peers from the list
func (g *GossipNode) selectRandomPeers(peers []string, count int) []string {
	if len(peers) <= count {
		return peers
	}

	selected := make([]string, 0, count)
	used := make(map[string]bool)

	for len(selected) < count {
		idx := rand.Intn(len(peers))
		peer := peers[idx]

		if !used[peer] {
			selected = append(selected, peer)
			used[peer] = true
		}
	}

	return selected
}

// sendToPeer sends gossip message to a specific peer
func (g *GossipNode) sendToPeer(peerID string, members map[string]*Member) {
	// Parse peerID format: "host:port:timestamp"
	parts := strings.Split(peerID, ":")
	if len(parts) < 2 {
		if g.logger != nil {
			g.logger.Log("GOSSIP_ERROR", fmt.Sprintf("Invalid peer ID format: %s", peerID))
		}
		return
	}

	host := parts[0]
	port, err := strconv.Atoi(parts[1])
	if err != nil {
		if g.logger != nil {
			g.logger.Log("GOSSIP_ERROR", fmt.Sprintf("Invalid port in peer ID %s: %v", peerID, err))
		}
		return
	}

	msg := g.createGossipMessage(members)
	err = g.udpServer.SendMessageToHost(host, port, msg)

	if g.logger != nil {
		if err != nil {
			g.logger.Log("GOSSIP_ERROR", fmt.Sprintf("Failed to send gossip to %s (%s:%d): %v", peerID, host, port, err))
		} else {
			g.logger.Log("GOSSIP_SENT", fmt.Sprintf("Sent gossip to %s (%s:%d) with %d members", peerID, host, port, len(members)))
		}
	}
}

// createGossipMessage creates a gossip message
func (g *GossipNode) createGossipMessage(members map[string]*Member) *network.Message {
	membersData := make(map[string]interface{})
	for id, member := range members {
		membersData[id] = map[string]interface{}{
			"heartbeat": member.Heartbeat,
			"state":     member.State,
			"inc":       member.Inc,
		}
	}

	return &network.Message{
		Type:     "gossip",
		SenderID: g.membership.GetNodeID(),
		Data: map[string]interface{}{
			"members": membersData,
		},
	}
}

// HandleMessage handles incoming messages
func (g *GossipNode) HandleMessage(msg *network.Message, addr *net.UDPAddr) error {
	switch msg.Type {
	case "gossip":
		return g.handleGossipMessage(msg, addr)
	case "join_request":
		return g.handleJoinRequest(msg, addr)
	case "join_response":
		return g.handleJoinResponse(msg, addr)
	default:
		return nil
	}
}

// handleGossipMessage handles incoming gossip messages
func (g *GossipNode) handleGossipMessage(msg *network.Message, addr *net.UDPAddr) error {
	if g.logger != nil {
		g.logger.Log("GOSSIP_RECEIVED", fmt.Sprintf("Received gossip from %s (%s)", msg.SenderID, addr.String()))
	}

	// Extract members from message
	membersData, ok := msg.Data["members"].(map[string]interface{})
	if !ok {
		if g.logger != nil {
			g.logger.Log("GOSSIP_ERROR", "Invalid gossip message format")
		}
		return fmt.Errorf("invalid gossip message format")
	}

	members := g.parseMembers(membersData)

	if g.logger != nil {
		g.logger.Log("GOSSIP_PARSE", fmt.Sprintf("Parsed %d members from gossip message", len(members)))
	}

	// Check if self is marked as failed
	if self, exists := members[g.membership.GetNodeID()]; exists {
		if self.State == "Failed" {
			g.isActive = false
			if g.logger != nil {
				g.logger.Log("GOSSIP_FAILED", "Self marked as failed - going dormant")
			}
			return nil
		}
	}

	// Take snapshot BEFORE applying gossip
	oldSnap := g.createSnapshot()

	g.mergeMembership(members)

	// Take snapshot AFTER applying gossip
	newSnap := g.createSnapshot()

	// Emit change notification ONLY if membership actually changed
	if g.compareMembership(oldSnap, newSnap) {
		g.emitMembershipChange(newSnap)
	}

	return nil
}

// handleJoinRequest handles join requests (introducer only)
func (g *GossipNode) handleJoinRequest(msg *network.Message, addr *net.UDPAddr) error {
	if !g.isIntroducer {
		return nil
	}

	nodeID, ok := msg.Data["node_id"].(string)
	if !ok {
		if g.logger != nil {
			g.logger.Log("JOIN_REQUEST_ERROR", "Invalid join request format")
		}
		return fmt.Errorf("invalid join request format")
	}

	ts, ok := msg.Data["join_timestamp"].(float64)
	if !ok {
		if g.logger != nil {
			g.logger.Log("JOIN_REQUEST_ERROR", "Invalid join timestamp in join request")
		}
		return fmt.Errorf("invalid join timestamp in join request")
	}

	if g.logger != nil {
		g.logger.Log("JOIN_REQUEST_RECEIVED", fmt.Sprintf("Received join request from %s (%s) timestamp=%d", nodeID, addr.String(), int64(ts)))
	}

	g.membership.AddMember(nodeID, 0, "Alive", 0)

	if g.logger != nil {
		g.logger.Log("MEMBERSHIP_ADDED", fmt.Sprintf("Added new member %s (Alive, inc=0, hb=0)", nodeID))
	}

	// Take snapshot AFTER adding new member
	newSnap := g.createSnapshot()

	// Emit change notification (ALWAYS emit on join - new ProcessID added)
	g.emitMembershipChange(newSnap)

	return g.sendJoinResponse(addr, nodeID, int64(ts))
}

// handleJoinResponse handles join responses from introducer
func (g *GossipNode) handleJoinResponse(msg *network.Message, addr *net.UDPAddr) error {
	membersData, ok := msg.Data["members"].(map[string]interface{})
	if !ok {
		if g.logger != nil {
			g.logger.Log("JOIN_RESPONSE_ERROR", "Invalid join response format")
		}
		return fmt.Errorf("invalid join response format")
	}

	if g.logger != nil {
		g.logger.Log("JOIN_RESPONSE_RECEIVED", fmt.Sprintf("Received join response from %s (%s) with %d members", msg.SenderID, addr.String(), len(membersData)))
	}

	members := g.parseMembers(membersData)
	g.mergeMembership(members)

	// Take snapshot AFTER applying membership
	newSnap := g.createSnapshot()

	// Emit change notification (ALWAYS emit on join response - new ProcessIDs added)
	g.emitMembershipChange(newSnap)

	return nil
}

// sendJoinResponse sends join response with current membership
func (g *GossipNode) sendJoinResponse(addr *net.UDPAddr, newNodeID string, joinTimestamp int64) error {
	members := g.membership.GetAllMembers()

	if g.logger != nil {
		g.logger.Log("JOIN_RESPONSE_PREPARE", fmt.Sprintf("Preparing join response for %s with %d members", newNodeID, len(members)))
	}

	membersData := make(map[string]interface{})
	for id, member := range members {
		membersData[id] = map[string]interface{}{
			"heartbeat": member.Heartbeat,
			"state":     member.State,
			"inc":       member.Inc,
			"last_seen": member.LastSeen,
		}
	}

	response := &network.Message{
		Type:     "join_response",
		SenderID: g.membership.GetNodeID(),
		Data: map[string]interface{}{
			"members":        membersData,
			"new_node_id":    newNodeID,
			"join_timestamp": joinTimestamp,
		},
	}

	err := g.udpServer.SendMessage(addr, response)

	if g.logger != nil {
		if err != nil {
			g.logger.Log("JOIN_RESPONSE_ERROR", fmt.Sprintf("Failed to send join response to %s: %v", addr.String(), err))
		} else {
			g.logger.Log("JOIN_RESPONSE_SENT", fmt.Sprintf("Sent join response to %s (%s) with %d members", newNodeID, addr.String(), len(members)))
		}
	}

	return err
}

// parseMembers parses members from message data
func (g *GossipNode) parseMembers(membersData map[string]interface{}) map[string]*Member {
	members := make(map[string]*Member)

	for id, memberData := range membersData {
		memberMap, ok := memberData.(map[string]interface{})
		if !ok {
			continue
		}

		heartbeat, _ := memberMap["heartbeat"].(float64)
		state, _ := memberMap["state"].(string)
		inc, _ := memberMap["inc"].(float64)

		members[id] = &Member{
			ID:        id,
			Heartbeat: int64(heartbeat),
			State:     state,
			Inc:       int64(inc),
			LastSeen:  time.Now().UnixMilli(),
		}
	}

	return members
}

// mergeMembership merges incoming membership using gossip algorithm
func (g *GossipNode) mergeMembership(incoming map[string]*Member) {
	selfID := g.membership.GetNodeID()

	for pid, incomingMember := range incoming {
		if pid == selfID {
			g.handleSelfMerge(incomingMember)
			continue
		}

		existing, exists := g.membership.GetMember(pid)

		if !exists {
			if incomingMember.State == "Failed" || incomingMember.State == "Left" {
				continue
			}
			g.membership.AddMember(pid, incomingMember.Heartbeat, incomingMember.State, incomingMember.Inc)
			continue
		}

		switch {
		case incomingMember.State == "Failed" || incomingMember.State == "Left":
			// Only log if state is actually changing
			if existing.State != incomingMember.State {
				g.membership.UpdateMember(pid, incomingMember.Heartbeat, incomingMember.State, incomingMember.Inc)
				if g.logger != nil && (incomingMember.State == "Failed" || incomingMember.State == "Suspected") {
					g.logger.LogStdout("FAILURE_REMOTE", fmt.Sprintf("Remote report: Node %s is %s (inc=%d, hb=%d)", pid, incomingMember.State, incomingMember.Inc, incomingMember.Heartbeat))
				}
			} else {
				g.membership.UpdateMember(pid, incomingMember.Heartbeat, incomingMember.State, incomingMember.Inc)
			}
		case existing.State == "Failed" || existing.State == "Left":
			continue
		case incomingMember.Inc > existing.Inc:
			// Only log if state is actually changing
			if existing.State != incomingMember.State {
				g.membership.UpdateMember(pid, incomingMember.Heartbeat, incomingMember.State, incomingMember.Inc)
				if g.logger != nil && (incomingMember.State == "Failed" || incomingMember.State == "Suspected") {
					g.logger.LogStdout("FAILURE_REMOTE", fmt.Sprintf("Remote report: Node %s is %s (inc=%d, hb=%d)", pid, incomingMember.State, incomingMember.Inc, incomingMember.Heartbeat))
				}
			} else {
				g.membership.UpdateMember(pid, incomingMember.Heartbeat, incomingMember.State, incomingMember.Inc)
			}
		case incomingMember.Inc == existing.Inc:
			if incomingMember.Heartbeat > existing.Heartbeat {
				g.membership.UpdateMember(pid, incomingMember.Heartbeat, existing.State, existing.Inc)
			}
			if incomingMember.State == "Suspected" && existing.State == "Alive" {
				g.membership.UpdateMember(pid, existing.Heartbeat, "Suspected", existing.Inc)
				if g.logger != nil {
					g.logger.LogStdout("FAILURE_REMOTE", fmt.Sprintf("Remote report: Node %s is SUSPECTED (inc=%d, hb=%d)", pid, incomingMember.Inc, incomingMember.Heartbeat))
				}
			}
		}
	}
}

// handleSelfMerge handles incoming information about self
func (g *GossipNode) handleSelfMerge(incoming *Member) {
	if incoming == nil {
		return
	}

	self := g.membership.GetSelf()
	if self == nil {
		return
	}

	if self.State == "Failed" || self.State == "Left" {
		return
	}

	if incoming.State == "Suspected" && incoming.Inc >= self.Inc {
		newInc := self.Inc + 1
		g.membership.UpdateMember(self.ID, self.Heartbeat, "Alive", newInc)
		if g.logger != nil {
			g.logger.LogStdout("MERGE_SUSPECT_OVERRIDE", fmt.Sprintf("Self-refutation: Overcame suspicion with inc=%d", newInc))
		}
	}
}

// failureDetectionLoop runs periodic failure detection
func (g *GossipNode) failureDetectionLoop() {
	ticker := time.NewTicker(FailureCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if g.isActive {
				g.checkFailures()
			}
		case <-g.stopChan:
			return
		}
	}
}

// checkFailures checks for failed nodes based on timeouts
func (g *GossipNode) checkFailures() {
	members := g.membership.GetAllMembers()
	now := time.Now().UnixMilli()
	hasChanges := false

	for id, member := range members {
		if g.shouldSkipMember(id, member) {
			continue
		}

		delta := now - member.LastSeen

		threshold := int64(g.config.TFail.Milliseconds())
		suspectOnlyThreshold := int64(g.config.TSuspect.Milliseconds())

		if g.config.EnableSuspicion {
			if member.State == "Alive" && delta > threshold {
				g.membership.UpdateMember(id, member.Heartbeat, "Suspected", member.Inc)
				if g.logger != nil {
					g.logger.LogStdout("FAILURE_SUSPECTED", fmt.Sprintf("Node %s moved to SUSPECTED state (last seen %dms ago)", id, delta))
				}
				// SUSPECTED transition is NOT a membership change
			} else if member.State == "Suspected" && delta > suspectOnlyThreshold {
				g.membership.UpdateMember(id, member.Heartbeat, "Failed", member.Inc)
				if g.logger != nil {
					g.logger.LogStdout("FAILURE_DETECTED", fmt.Sprintf("Node %s moved to FAILED state (last seen %dms ago)", id, delta))
				}
				hasChanges = true // Only FAILED transition counts as membership change
			}
		} else {
			if member.State == "Alive" && delta > threshold {
				g.membership.UpdateMember(id, member.Heartbeat, "Failed", member.Inc)
				if g.logger != nil {
					g.logger.LogStdout("FAILURE_DETECTED", fmt.Sprintf("Node %s moved to FAILED state (last seen %dms ago)", id, delta))
				}
				hasChanges = true // Only FAILED transition counts as membership change
			}
		}
	}

	// Only emit membership change if there were actual state changes
	if hasChanges {
		newSnap := g.createSnapshot()
		g.emitMembershipChange(newSnap)
	}
}

// shouldSkipMember checks if a member should be skipped
func (g *GossipNode) shouldSkipMember(id string, member *Member) bool {
	return id == g.membership.GetNodeID() ||
		member.State == "Failed" ||
		member.State == "Left"
}

// cleanupLoop runs periodic cleanup of old failed nodes from membership
func (g *GossipNode) cleanupLoop() {
	ticker := time.NewTicker(g.config.TCleanup)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if g.isActive {
				g.cleanupFailed()
			}
		case <-g.stopChan:
			return
		}
	}
}

// cleanupFailed removes old failed nodes from membership
func (g *GossipNode) cleanupFailed() {
	members := g.membership.GetAllMembers()
	now := time.Now().UnixMilli()

	for id, member := range members {
		if member.State == "Failed" || member.State == "Left" {
			if (now - member.LastSeen) > int64(g.config.TCleanup.Milliseconds()) {
				g.membership.RemoveMember(id)
			}
		}
	}
}

// leaveMonitoringLoop monitors the leave gossip period
func (g *GossipNode) leaveMonitoringLoop() {
	leaveDuration := 2 * g.config.TGossip
	ticker := time.NewTicker(LeaveCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if time.Since(g.leaveStartTime) >= leaveDuration {
				g.Stop()
				return
			}
		case <-g.stopChan:
			return
		}
	}
}

// MembershipList methods

// AddSelf adds self to membership if not already present
func (m *MembershipList) AddSelf() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.entries[m.nodeID]; exists {
		return
	}

	m.entries[m.nodeID] = &Member{
		ID:        m.nodeID,
		Heartbeat: 0,
		State:     "Alive",
		Inc:       0,
		LastSeen:  time.Now().UnixMilli(),
	}
}

// UpdateSelf updates self heartbeat
func (m *MembershipList) UpdateSelf() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if self, exists := m.entries[m.nodeID]; exists {
		self.Heartbeat++
		self.LastSeen = time.Now().UnixMilli()
	}
}

// GetSelf returns self member
func (m *MembershipList) GetSelf() *Member {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if self, exists := m.entries[m.nodeID]; exists {
		return &Member{
			ID:        self.ID,
			Heartbeat: self.Heartbeat,
			State:     self.State,
			Inc:       self.Inc,
			LastSeen:  self.LastSeen,
		}
	}
	return nil
}

// GetAllMembers returns all members
func (m *MembershipList) GetAllMembers() map[string]*Member {
	m.mu.RLock()
	defer m.mu.RUnlock()

	result := make(map[string]*Member)
	for id, member := range m.entries {
		result[id] = &Member{
			ID:        member.ID,
			Heartbeat: member.Heartbeat,
			State:     member.State,
			Inc:       member.Inc,
			LastSeen:  member.LastSeen,
		}
	}
	return result
}

// GetAlivePeers returns alive peers
func (m *MembershipList) GetAlivePeers() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	peers := make([]string, 0)
	for id, member := range m.entries {
		if id == m.nodeID {
			continue
		}
		if member.State == "Alive" || member.State == "Suspected" {
			peers = append(peers, id)
		}
	}
	return peers
}

// AddMember adds a member
func (m *MembershipList) AddMember(id string, heartbeat int64, state string, inc int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.entries[id] = &Member{
		ID:        id,
		Heartbeat: heartbeat,
		State:     state,
		Inc:       inc,
		LastSeen:  time.Now().UnixMilli(),
	}
}

// UpdateMember updates a member
func (m *MembershipList) UpdateMember(id string, heartbeat int64, state string, inc int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if member, exists := m.entries[id]; exists {
		prevHeartbeat := member.Heartbeat
		prevState := member.State
		member.Heartbeat = heartbeat
		member.State = state
		member.Inc = inc
		if heartbeat > prevHeartbeat || state != prevState {
			member.LastSeen = time.Now().UnixMilli()
		}
	}
}

// GetMember returns a member by ID
func (m *MembershipList) GetMember(id string) (*Member, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if member, exists := m.entries[id]; exists {
		return &Member{
			ID:        member.ID,
			Heartbeat: member.Heartbeat,
			State:     member.State,
			Inc:       member.Inc,
			LastSeen:  member.LastSeen,
		}, true
	}
	return nil, false
}

// RemoveMember removes a member
func (m *MembershipList) RemoveMember(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.entries, id)
}

// GetNodeID returns the node ID
func (m *MembershipList) GetNodeID() string {
	return m.nodeID
}

// generateNodeID generates a numeric NodeID from IP:Port:Timestamp
func generateNodeID(ip string, port int, timestamp int64) uint64 {
	input := fmt.Sprintf("%s:%d:%d", ip, port, timestamp)
	hash := sha1.Sum([]byte(input))

	// Convert first 8 bytes to uint64
	var nodeID uint64
	for i := 0; i < 8; i++ {
		nodeID = (nodeID << 8) | uint64(hash[i])
	}

	return nodeID
}
