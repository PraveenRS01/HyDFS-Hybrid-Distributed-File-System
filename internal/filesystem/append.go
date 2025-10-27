package filesystem

import (
	"fmt"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/routing"
)

// AppendCoordinator handles APPEND operation initiation
type AppendCoordinator struct {
	routingManager *routing.RoutingManager
	rpcClient      *RPCClient
	logger         *logger.Logger
}

// NewAppendCoordinator creates a new APPEND coordinator
func NewAppendCoordinator(routingManager *routing.RoutingManager, rpcClient *RPCClient, logger *logger.Logger) *AppendCoordinator {
	return &AppendCoordinator{
		routingManager: routingManager,
		rpcClient:      rpcClient,
		logger:         logger,
	}
}

// AppendFile initiates APPEND operation
func (ac *AppendCoordinator) AppendFile(filename string, data []byte) error {
	// 1. Compute fileID
	fileID := routing.HashFile(filename)

	// 2. Check if ring is empty
	if ac.routingManager.IsRingEmpty() {
		return fmt.Errorf("ring is empty, cannot append to file")
	}

	// 3. Resolve intended replicas
	replicaIDs, endpoints := ac.routingManager.GetReplicas(filename)
	if len(replicaIDs) == 0 {
		return fmt.Errorf("no replicas found for file %s", filename)
	}

	// 4. Generate unique timestamp for this append request
	appendTimestamp := time.Now().UnixNano()

	// 5. Create append filename and client ID
	clientID := ac.getClientID()
	appendFilename := fmt.Sprintf("%s_%s_%d", filename, clientID, appendTimestamp)

	if ac.logger != nil {
		ac.logger.Log("APPEND_START", fmt.Sprintf("Appending to file '%s' (ID=%d) on %d replicas as '%s'", filename, fileID, len(replicaIDs), appendFilename))
	}

	// 6. Send APPEND requests to ALL replicas
	appendReq := AppendFileReq{
		FileID:         filename,
		Data:           data,
		Timestamp:      appendTimestamp,
		AppendFilename: appendFilename,
		ClientID:       clientID,
	}

	acks := 0
	quorum := ac.routingManager.GetQuorum()

	for i, endpoint := range endpoints {
		resp := ac.rpcClient.SendAppendFileRPC(endpoint, appendReq)
		if resp.OK {
			acks++
			if ac.logger != nil {
				ac.logger.Log("APPEND_REPLICA_SUCCESS", fmt.Sprintf("Replica %d (NodeID=%d) appended successfully to %s", i+1, endpoint.NodeID, appendFilename))
			}
		} else {
			if ac.logger != nil {
				ac.logger.Log("APPEND_REPLICA_FAILED", fmt.Sprintf("Replica %d (NodeID=%d) failed: %s", i+1, endpoint.NodeID, resp.Err))
			}
		}
	}

	// 7. Check append quorum
	if acks < quorum.W {
		if ac.logger != nil {
			ac.logger.Log("APPEND_QUORUM_FAILED", fmt.Sprintf("Only %d/%d replicas succeeded (need %d)", acks, len(endpoints), quorum.W))
		}
		return fmt.Errorf("append quorum not met: %d/%d replicas succeeded (need %d)", acks, len(endpoints), quorum.W)
	}

	// 8. Success - replicas handle metadata updates locally
	if ac.logger != nil {
		ac.logger.Log("APPEND_SUCCESS", fmt.Sprintf("Appended %d bytes to '%s' as '%s' (timestamp=%d) on %d/%d replicas", len(data), filename, appendFilename, appendTimestamp, acks, len(endpoints)))
	}

	return nil
}

// getClientID returns the client ID for this node
func (ac *AppendCoordinator) getClientID() string {
	// Get self node ID from routing manager
	// We'll use a simple approach for now - generate a unique client ID
	return fmt.Sprintf("client_%d", time.Now().UnixNano())
}

// AppendHandler handles incoming APPEND requests
type AppendHandler struct {
	localStore LocalStore
	logger     *logger.Logger
}

// NewAppendHandler creates a new APPEND handler
func NewAppendHandler(localStore LocalStore, logger *logger.Logger) *AppendHandler {
	return &AppendHandler{
		localStore: localStore,
		logger:     logger,
	}
}

// HandleAppendFile processes APPEND_FILE request
func (ah *AppendHandler) HandleAppendFile(req AppendFileReq) AppendFileResp {
	// 1. Check if original file exists
	if !ah.localStore.FileExists(req.FileID) {
		if ah.logger != nil {
			ah.logger.Log("APPEND_FILE_NOT_FOUND", fmt.Sprintf("Original file %s not found", req.FileID))
		}
		return AppendFileResp{OK: false, Err: "original file not found"}
	}

	// 2. Write append data to separate append file
	err := ah.localStore.WriteAppendFile(req.AppendFilename, req.Data)
	if err != nil {
		if ah.logger != nil {
			ah.logger.Log("APPEND_FILE_ERROR", fmt.Sprintf("Failed to write append file %s: %v", req.AppendFilename, err))
		}
		return AppendFileResp{OK: false, Err: err.Error()}
	}

	// 3. Read current local metadata
	var currentMeta FileMeta
	if ah.localStore.MetaExists(req.FileID) {
		meta, err := ah.localStore.ReadMeta(req.FileID)
		if err != nil {
			if ah.logger != nil {
				ah.logger.Log("APPEND_META_READ_ERROR", fmt.Sprintf("Failed to read metadata for %s: %v", req.FileID, err))
			}
			return AppendFileResp{OK: false, Err: err.Error()}
		}
		currentMeta = meta
	} else {
		// Create new metadata if file exists but no metadata
		currentMeta = FileMeta{
			FileID:       req.FileID,
			Length:       0, // Will be updated below
			Appends:      []AppendEntry{},
			LastUpdateTS: 0,
		}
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
		if ah.logger != nil {
			ah.logger.Log("APPEND_META_WRITE_ERROR", fmt.Sprintf("Failed to write metadata for %s: %v", req.FileID, err))
		}
		return AppendFileResp{OK: false, Err: err.Error()}
	}

	// 7. Log the append with filename
	if ah.logger != nil {
		ah.logger.Log("APPEND_FILE_SUCCESS", fmt.Sprintf("Created append file %s (%d bytes, timestamp=%d) and updated metadata (total appends=%d, total length=%d)", req.AppendFilename, len(req.Data), req.Timestamp, len(currentMeta.Appends), currentMeta.Length))
	}

	return AppendFileResp{OK: true}
}
