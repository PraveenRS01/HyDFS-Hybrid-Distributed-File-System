package filesystem

import (
	"fmt"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/routing"
)

// getTimestamp returns current timestamp in HH:MM:SS.mmm format
func getTimestamp() string {
	return time.Now().Format("15:04:05.000")
}

// CreateCoordinator handles CREATE operation initiation
type CreateCoordinator struct {
	routingManager *routing.RoutingManager
	rpcClient      *RPCClient
	logger         *logger.Logger
}

// NewCreateCoordinator creates a new CREATE coordinator
func NewCreateCoordinator(routingManager *routing.RoutingManager, rpcClient *RPCClient, logger *logger.Logger) *CreateCoordinator {
	return &CreateCoordinator{
		routingManager: routingManager,
		rpcClient:      rpcClient,
		logger:         logger,
	}
}

// CreateFile initiates CREATE operation
func (cc *CreateCoordinator) CreateFile(filename string, data []byte) error {
	// 1. Compute fileID
	fileID := routing.HashFile(filename)

	// 2. Check if ring is empty
	if cc.routingManager.IsRingEmpty() {
		return fmt.Errorf("ring is empty, cannot create file")
	}

	// 3. Resolve intended replicas
	replicaIDs, endpoints := cc.routingManager.GetReplicas(filename)
	if len(replicaIDs) == 0 {
		return fmt.Errorf("no replicas found for file %s", filename)
	}

	if cc.logger != nil {
		cc.logger.Log("CREATE_START", fmt.Sprintf("Creating file '%s' (ID=%d) on %d replicas", filename, fileID, len(replicaIDs)))
	}

	// 3. Send create RPC to ALL N replicas
	req := CreateFileReq{
		FileID: filename,
		Data:   data,
	}

	acks := 0
	quorum := cc.routingManager.GetQuorum()
	successfulReplicas := []routing.Endpoint{} // Track successful replicas

	// Send requests to ALL replicas
	for i, endpoint := range endpoints {
		resp := cc.rpcClient.SendCreateFileRPC(endpoint, req)
		if resp.OK {
			acks++
			successfulReplicas = append(successfulReplicas, endpoint)
			if cc.logger != nil {
				cc.logger.Log("CREATE_REPLICA_SUCCESS", fmt.Sprintf("Replica %d (NodeID=%d) created file successfully", i+1, endpoint.NodeID))
			}
		} else {
			if cc.logger != nil {
				cc.logger.Log("CREATE_REPLICA_FAILED", fmt.Sprintf("Replica %d (NodeID=%d) failed: %s", i+1, endpoint.NodeID, resp.Err))
			}
		}
	}

	// 4. Check quorum after sending to all replicas
	if acks < quorum.W {
		if cc.logger != nil {
			cc.logger.Log("CREATE_QUORUM_FAILED", fmt.Sprintf("Only %d/%d replicas succeeded (need %d)", acks, len(endpoints), quorum.W))
		}
		return fmt.Errorf("create quorum not met: %d/%d replicas succeeded (need %d)", acks, len(endpoints), quorum.W)
	}

	// 5. Success
	if cc.logger != nil {
		cc.logger.Log("CREATE_SUCCESS", fmt.Sprintf("Created file '%s' on %d/%d replicas (quorum: %d)", filename, acks, len(endpoints), quorum.W))
	}

	// Print terminal message: List replicas where file was created
	fmt.Printf("\n=== File Replicated To ===\n")
	for i, replica := range successfulReplicas {
		fmt.Printf("  %d. NodeID: %-20d  Address: %s:%d\n",
			i+1, replica.NodeID, replica.IP, replica.Port)
	}
	fmt.Printf("Total: %d/%d replicas\n\n", len(successfulReplicas), len(endpoints))

	return nil
}

// CreateHandler handles incoming CREATE requests
type CreateHandler struct {
	localStore LocalStore
	logger     *logger.Logger
}

// NewCreateHandler creates a new CREATE handler
func NewCreateHandler(localStore LocalStore, logger *logger.Logger) *CreateHandler {
	return &CreateHandler{
		localStore: localStore,
		logger:     logger,
	}
}

// HandleCreateFile processes CREATE_FILE request
func (ch *CreateHandler) HandleCreateFile(req CreateFileReq) CreateFileResp {
	// Print terminal message: Request received
	fmt.Printf("[%s] [REPLICA] Received CREATE request for '%s' (%d bytes)\n",
		getTimestamp(), req.FileID, len(req.Data))

	// 1. Check if file already exists
	fileExists := ch.localStore.FileExists(req.FileID)
	if ch.logger != nil {
		ch.logger.Log("CREATE_FILE_CHECK", fmt.Sprintf("Checking if file %s exists: %t", req.FileID, fileExists))
	}

	if fileExists {
		if ch.logger != nil {
			ch.logger.Log("CREATE_FILE_EXISTS", fmt.Sprintf("File %s already exists", req.FileID))
		}
		return CreateFileResp{OK: false, Err: "file already exists"}
	}

	// 2. Write file to local disk
	err := ch.localStore.WriteFile(req.FileID, req.Data)
	if err != nil {
		if ch.logger != nil {
			ch.logger.Log("CREATE_FILE_WRITE_ERROR", fmt.Sprintf("Failed to write file %s: %v", req.FileID, err))
		}
		return CreateFileResp{OK: false, Err: err.Error()}
	}

	// 3. Create initial metadata automatically
	meta := FileMeta{
		FileID:       req.FileID,
		Length:       int64(len(req.Data)),
		Appends:      []AppendEntry{}, // Empty append log
		LastUpdateTS: time.Now().Unix(),
	}

	err = ch.localStore.WriteMeta(req.FileID, meta)
	if err != nil {
		if ch.logger != nil {
			ch.logger.Log("CREATE_META_ERROR", fmt.Sprintf("Failed to create metadata for %s: %v", req.FileID, err))
		}
		return CreateFileResp{OK: false, Err: "failed to create metadata"}
	}

	if ch.logger != nil {
		ch.logger.Log("CREATE_FILE_SUCCESS", fmt.Sprintf("Stored file %s, size %d bytes", req.FileID, len(req.Data)))
	}

	// Print terminal message: Operation completed
	fmt.Printf("[%s] [REPLICA] Successfully created '%s' (%d bytes)\n",
		getTimestamp(), req.FileID, len(req.Data))

	return CreateFileResp{OK: true}
}
