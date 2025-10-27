package filesystem

import (
	"fmt"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/membership"
	"hydfs/internal/routing"
)

// ReReplicationService manages automatic file re-replication on membership changes
type ReReplicationService struct {
	routingManager *routing.RoutingManager
	rpcClient      *RPCClient
	localStore     LocalStore
	logger         *logger.Logger
	selfNodeID     routing.NodeID
	membershipCh   chan membership.MembershipSnapshot
	isRunning      bool
	stopChan       chan struct{}
}

// NewReReplicationService creates a new re-replication service
func NewReReplicationService(
	routingManager *routing.RoutingManager,
	rpcClient *RPCClient,
	localStore LocalStore,
	logger *logger.Logger,
	selfNodeID routing.NodeID,
) *ReReplicationService {
	return &ReReplicationService{
		routingManager: routingManager,
		rpcClient:      rpcClient,
		localStore:     localStore,
		logger:         logger,
		selfNodeID:     selfNodeID,
		membershipCh:   make(chan membership.MembershipSnapshot, 10),
		isRunning:      false,
		stopChan:       make(chan struct{}),
	}
}

// Start starts the re-replication service
func (rr *ReReplicationService) Start() {
	rr.isRunning = true

	go func() {
		for {
			select {
			case snap := <-rr.membershipCh:
				// TRIGGERED BY MEMBERSHIP CHANGE EVENT
				rr.handleMembershipChange(snap)
			case <-rr.stopChan:
				rr.isRunning = false
				return
			}
		}
	}()
}

// Stop stops the re-replication service
func (rr *ReReplicationService) Stop() {
	rr.isRunning = false
	select {
	case <-rr.stopChan:
	default:
		close(rr.stopChan)
	}
}

// SubscribeToRoutingChanges subscribes to routing manager's membership changes
func (rr *ReReplicationService) SubscribeToRoutingChanges(routingManager *routing.RoutingManager) {
	// Subscribe to routing manager's membership changes instead of membership directly
	changeCh := routingManager.SubscribeToChanges()

	go func() {
		for snap := range changeCh {
			// Forward membership change events to re-replication service
			select {
			case rr.membershipCh <- snap:
				// Successfully queued for processing
			default:
				// Channel full, skip this update (keep-latest policy)
				rr.logger.Log("REREPLICATION_QUEUE_FULL", "Membership change queue full, skipping update")
			}
		}
	}()
}

// handleMembershipChange processes membership change events
func (rr *ReReplicationService) handleMembershipChange(snap membership.MembershipSnapshot) {
	defer func() {
		if r := recover(); r != nil {
			rr.logger.Log("REREPLICATION_PANIC", fmt.Sprintf("Re-replication panicked: %v", r))
		}
	}()

	if rr.logger != nil {
		rr.logger.Log("REREPLICATION_EVENT_TRIGGERED", "Membership change detected, starting re-replication")
	}

	// 1. Wait for gossip convergence (2 seconds) - ONLY ONCE PER EVENT
	time.Sleep(2 * time.Second)

	// 2. Process all local files for this membership change
	rr.processLocalFiles()

	if rr.logger != nil {
		rr.logger.Log("REREPLICATION_EVENT_COMPLETE", "Re-replication completed for membership change")
	}
}

// processLocalFiles processes all local files for re-replication
func (rr *ReReplicationService) processLocalFiles() {
	localFiles := rr.localStore.ListFiles()

	if rr.logger != nil {
		rr.logger.Log("REREPLICATION_PROCESSING", fmt.Sprintf("Processing %d local files for re-replication", len(localFiles)))
	}

	for _, fileID := range localFiles {
		// Compute intended replicas with current membership
		intendedIDs, intendedAddrs := rr.routingManager.GetReplicas(fileID)

		if rr.logger != nil {
			rr.logger.Log("REREPLICATION_FILE_START", fmt.Sprintf("Processing file %s: intended replicas=%d", fileID, len(intendedIDs)))
		}

		if len(intendedIDs) > 0 && intendedIDs[0] == rr.selfNodeID {
			// Primary: ensure replication
			rr.ensureCompleteReplication(fileID, intendedAddrs)
		}

		if !rr.isIntendedReplica(intendedIDs) {
			// Follower: delete if not intended
			rr.directDeleteFile(fileID)
		}
	}
}

// ensureCompleteReplication ensures complete replication of a file to all intended replicas
func (rr *ReReplicationService) ensureCompleteReplication(fileID string, intendedAddrs []routing.Endpoint) {
	if rr.logger != nil {
		rr.logger.Log("REREPLICATION_PRIMARY_START", fmt.Sprintf("Primary: ensuring complete replication of %s to %d replicas", fileID, len(intendedAddrs)))
	}

	// 1. Read base file data
	baseFileData, err := rr.localStore.ReadFile(fileID)
	if err != nil {
		rr.logger.Log("REREPLICATION_ERROR", fmt.Sprintf("Failed to read base file %s: %v", fileID, err))
		return
	}

	// 2. Read metadata
	meta, err := rr.localStore.ReadMeta(fileID)
	if err != nil {
		rr.logger.Log("REREPLICATION_ERROR", fmt.Sprintf("Failed to read metadata %s: %v", fileID, err))
		return
	}

	// 3. Read all append files into map
	appendFiles := make(map[string][]byte)
	for _, appendEntry := range meta.Appends {
		appendData, err := rr.localStore.ReadAppendFile(appendEntry.AppendFile)
		if err != nil {
			rr.logger.Log("REREPLICATION_APPEND_ERROR", fmt.Sprintf("Failed to read append file %s: %v", appendEntry.AppendFile, err))
			continue // Continue with other append files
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
	successCount := 0
	skippedCount := 0
	errorCount := 0

	for _, addr := range intendedAddrs {
		if addr.NodeID == rr.selfNodeID {
			continue // Skip self
		}

		// Check if file already exists on this replica
		exists := rr.checkFileExistsOnReplica(fileID, addr)
		if exists {
			skippedCount++
			if rr.logger != nil {
				rr.logger.Log("REREPLICATION_SKIP", fmt.Sprintf("Skipped replication of %s to %s:%d (file already exists)", fileID, addr.IP, addr.Port))
			}
			continue
		}

		// File doesn't exist, proceed with replication
		resp := rr.rpcClient.SendReplicateFileRPC(addr, replicateReq)
		if resp.OK {
			successCount++
			if rr.logger != nil {
				rr.logger.Log("REREPLICATION_SUCCESS", fmt.Sprintf("Successfully replicated %s to %s:%d", fileID, addr.IP, addr.Port))
			}
		} else {
			errorCount++
			if rr.logger != nil {
				rr.logger.Log("REREPLICATION_FAILED", fmt.Sprintf("Failed to replicate %s to %s:%d: %s", fileID, addr.IP, addr.Port, resp.Err))
			}
		}
	}

	if rr.logger != nil {
		rr.logger.Log("REREPLICATION_PRIMARY_COMPLETE", fmt.Sprintf("Primary: processed %s - replicated=%d, skipped=%d, errors=%d, total=%d", 
			fileID, successCount, skippedCount, errorCount, len(intendedAddrs)-1))
	}
}

// checkFileExistsOnReplica checks if a file exists on a specific replica
func (rr *ReReplicationService) checkFileExistsOnReplica(fileID string, addr routing.Endpoint) bool {
	// Use existing GET request to check if file exists
	getReq := GetFileReq{FileID: fileID}
	getResp := rr.rpcClient.SendGetFileRPC(addr, getReq)

	if getResp.OK {
		// File exists on replica
		if rr.logger != nil {
			rr.logger.Log("REREPLICATION_FILE_EXISTS", fmt.Sprintf("File %s already exists on %s:%d (length=%d, appends=%d)", 
				fileID, addr.IP, addr.Port, getResp.FileLength, getResp.AppendCount))
		}
		return true
	} else {
		// File doesn't exist on replica
		if rr.logger != nil {
			rr.logger.Log("REREPLICATION_FILE_NOT_EXISTS", fmt.Sprintf("File %s does not exist on %s:%d", fileID, addr.IP, addr.Port))
		}
		return false
	}
}

// isIntendedReplica checks if current node is an intended replica for a file
func (rr *ReReplicationService) isIntendedReplica(intendedIDs []routing.NodeID) bool {
	for _, id := range intendedIDs {
		if id == rr.selfNodeID {
			return true
		}
	}
	return false
}

// directDeleteFile deletes a file and all its append files
func (rr *ReReplicationService) directDeleteFile(fileID string) {
	if rr.logger != nil {
		rr.logger.Log("REREPLICATION_DELETE_START", fmt.Sprintf("Deleting file %s (no longer intended)", fileID))
	}

	// 1. Delete base file and metadata
	err := rr.localStore.DeleteFile(fileID)
	if err != nil {
		rr.logger.Log("REREPLICATION_DELETE_ERROR", fmt.Sprintf("Failed to delete file %s: %v", fileID, err))
	}

	// 2. Delete all append files for this file
	appendFiles := rr.localStore.ListAppendFiles(fileID)
	for _, appendFile := range appendFiles {
		err := rr.localStore.DeleteAppendFile(appendFile)
		if err != nil {
			rr.logger.Log("REREPLICATION_DELETE_APPEND_ERROR", fmt.Sprintf("Failed to delete append file %s: %v", appendFile, err))
		}
	}

	if rr.logger != nil {
		rr.logger.Log("REREPLICATION_DELETE_SUCCESS", fmt.Sprintf("Deleted file %s and %d append files", fileID, len(appendFiles)))
	}
}
