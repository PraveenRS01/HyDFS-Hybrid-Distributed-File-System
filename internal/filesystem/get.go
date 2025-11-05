package filesystem

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/routing"
)

// GetCoordinator handles GET operation initiation
type GetCoordinator struct {
	routingManager *routing.RoutingManager
	rpcClient      *RPCClient
	localStore     LocalStore // For saving files locally
	logger         *logger.Logger
}

// NewGetCoordinator creates a new GET coordinator
func NewGetCoordinator(routingManager *routing.RoutingManager, rpcClient *RPCClient, localStore LocalStore, logger *logger.Logger) *GetCoordinator {
	return &GetCoordinator{
		routingManager: routingManager,
		rpcClient:      rpcClient,
		localStore:     localStore,
		logger:         logger,
	}
}

// GetFile initiates GET operation
func (gc *GetCoordinator) GetFile(filename string) ([]byte, error) {
	// 1. Compute fileID
	fileID := routing.HashFile(filename)

	// 2. Check if ring is empty
	if gc.routingManager.IsRingEmpty() {
		return nil, fmt.Errorf("ring is empty, cannot get file")
	}

	// 3. Resolve intended replicas
	replicaIDs, endpoints := gc.routingManager.GetReplicas(filename)
	if len(replicaIDs) == 0 {
		return nil, fmt.Errorf("no replicas found for file %s", filename)
	}

	if gc.logger != nil {
		gc.logger.Log("GET_START", fmt.Sprintf("Getting file '%s' (ID=%d) from %d replicas", filename, fileID, len(replicaIDs)))
	}

	// 4. Send GET request to ALL replicas in parallel
	req := GetFileReq{FileID: filename}
	responses := []GetFileResp{}

	for i, endpoint := range endpoints {
		resp := gc.rpcClient.SendGetFileRPC(endpoint, req)
		if resp.OK {
			responses = append(responses, resp)
			if gc.logger != nil {
				gc.logger.Log("GET_REPLICA_SUCCESS", fmt.Sprintf("Replica %d (NodeID=%d) returned file (length=%d, appends=%d)",
					i+1, endpoint.NodeID, resp.FileLength, resp.AppendCount))
			}
		} else {
			if gc.logger != nil {
				gc.logger.Log("GET_REPLICA_FAILED", fmt.Sprintf("Replica %d (NodeID=%d) failed: %s",
					i+1, endpoint.NodeID, resp.Err))
			}
		}
	}

	// 5. Check if any replica responded
	if len(responses) == 0 {
		if gc.logger != nil {
			gc.logger.Log("GET_NO_RESPONSES", "No replicas responded with file data")
		}
		return nil, fmt.Errorf("file not found on any replica")
	}

	// 6. Select replica with highest LastUpdateTS
	latestResp := responses[0]
	for _, resp := range responses[1:] {
		if resp.LastUpdateTS > latestResp.LastUpdateTS {
			latestResp = resp
		}
	}

	if gc.logger != nil {
		gc.logger.Log("GET_SELECTED_REPLICA", fmt.Sprintf("Selected replica with LastUpdateTS=%d, length=%d, appends=%d",
			latestResp.LastUpdateTS, latestResp.FileLength, latestResp.AppendCount))
	}

	// 7. Success
	if gc.logger != nil {
		gc.logger.Log("GET_SUCCESS", fmt.Sprintf("Retrieved file '%s' (%d bytes, %d appends) from %d/%d replicas",
			filename, len(latestResp.Data), latestResp.AppendCount, len(responses), len(endpoints)))
	}

	return latestResp.Data, nil
}

// GetHandler handles incoming GET requests
type GetHandler struct {
	localStore LocalStore
	logger     *logger.Logger
}

// NewGetHandler creates a new GET handler
func NewGetHandler(localStore LocalStore, logger *logger.Logger) *GetHandler {
	return &GetHandler{
		localStore: localStore,
		logger:     logger,
	}
}

// HandleGetFile processes GET_FILE request
func (gh *GetHandler) HandleGetFile(req GetFileReq) GetFileResp {
	// Print terminal message: Request received
	fmt.Printf("[%s] [REPLICA] Received GET request for '%s'\n",
		time.Now().Format("15:04:05.000"), req.FileID)

	// 1. Check if file exists
	if !gh.localStore.FileExists(req.FileID) {
		if gh.logger != nil {
			gh.logger.Log("GET_FILE_NOT_FOUND", fmt.Sprintf("File %s not found", req.FileID))
		}
		return GetFileResp{OK: false, Err: "file not found"}
	}

	// 2. Read metadata
	meta, err := gh.localStore.ReadMeta(req.FileID)
	if err != nil {
		if gh.logger != nil {
			gh.logger.Log("GET_META_ERROR", fmt.Sprintf("Failed to read metadata for %s: %v", req.FileID, err))
		}
		return GetFileResp{OK: false, Err: "metadata not found"}
	}

	// 3. Read original file data
	originalData, err := gh.localStore.ReadFile(req.FileID)
	if err != nil {
		if gh.logger != nil {
			gh.logger.Log("GET_FILE_READ_ERROR", fmt.Sprintf("Failed to read file %s: %v", req.FileID, err))
		}
		return GetFileResp{OK: false, Err: "failed to read file"}
	}

	// 4. Reconstruct complete file with append ordering
	completeFile, err := gh.reconstructFileWithAppends(originalData, meta.Appends)
	if err != nil {
		if gh.logger != nil {
			gh.logger.Log("GET_RECONSTRUCT_ERROR", fmt.Sprintf("Failed to reconstruct file %s: %v", req.FileID, err))
		}
		return GetFileResp{OK: false, Err: "failed to reconstruct file"}
	}

	if gh.logger != nil {
		gh.logger.Log("GET_FILE_SUCCESS", fmt.Sprintf("Reconstructed file %s: original=%d bytes, final=%d bytes, appends=%d",
			req.FileID, len(originalData), len(completeFile), len(meta.Appends)))
	}

	// Print terminal message: Operation completed
	fmt.Printf("[%s] [REPLICA] Successfully retrieved '%s' (%d bytes, %d appends)\n",
		time.Now().Format("15:04:05.000"), req.FileID, len(completeFile), len(meta.Appends))

	return GetFileResp{
		OK:           true,
		Data:         completeFile,
		LastUpdateTS: meta.LastUpdateTS,
		FileLength:   int64(len(completeFile)),
		AppendCount:  len(meta.Appends),
	}
}

// reconstructFileWithAppends reconstructs the complete file from original data + append blocks
func (gh *GetHandler) reconstructFileWithAppends(originalData []byte, appends []AppendEntry) ([]byte, error) {
	if len(appends) == 0 {
		// No appends, return original data
		return originalData, nil
	}

	// Sort appends by (ClientID, Timestamp) to maintain per-client ordering
	sortedAppends := make([]AppendEntry, len(appends))
	copy(sortedAppends, appends)

	sort.Slice(sortedAppends, func(i, j int) bool {
		if sortedAppends[i].ClientID == sortedAppends[j].ClientID {
			return sortedAppends[i].Timestamp < sortedAppends[j].Timestamp
		}
		return sortedAppends[i].ClientID < sortedAppends[j].ClientID
	})

	// Start with original data
	completeFile := make([]byte, len(originalData))
	copy(completeFile, originalData)

	// Apply appends in order by reading actual append files
	for _, appendEntry := range sortedAppends {
		// Read the actual append file content
		appendData, err := gh.localStore.ReadAppendFile(appendEntry.AppendFile)
		if err != nil {
			if gh.logger != nil {
				gh.logger.Log("GET_APPEND_READ_ERROR", fmt.Sprintf("Failed to read append file %s: %v", appendEntry.AppendFile, err))
			}
			// Continue with other appends even if one fails
			continue
		}

		// Append the actual data to the complete file
		completeFile = append(completeFile, appendData...)

		if gh.logger != nil {
			gh.logger.Log("GET_APPEND_APPLIED", fmt.Sprintf("Applied append %s (%d bytes) from %s", appendEntry.AppendID, len(appendData), appendEntry.AppendFile))
		}
	}

	return completeFile, nil
}

// HandleReadFile processes READ_FILE request (legacy support)
func (gh *GetHandler) HandleReadFile(req ReadFileReq) ReadFileResp {
	// Check if file exists
	if !gh.localStore.FileExists(req.FileID) {
		if gh.logger != nil {
			gh.logger.Log("READ_FILE_NOT_FOUND", fmt.Sprintf("File %s not found", req.FileID))
		}
		return ReadFileResp{OK: false, Err: "file not found"}
	}

	// Read file data
	data, err := gh.localStore.ReadFile(req.FileID)
	if err != nil {
		if gh.logger != nil {
			gh.logger.Log("READ_FILE_ERROR", fmt.Sprintf("Failed to read file %s: %v", req.FileID, err))
		}
		return ReadFileResp{OK: false, Err: err.Error()}
	}

	if gh.logger != nil {
		gh.logger.Log("READ_FILE_SUCCESS", fmt.Sprintf("Read file %s (%d bytes)", req.FileID, len(data)))
	}

	return ReadFileResp{OK: true, Data: data}
}

// HandleReadMeta processes READ_META request (legacy support)
func (gh *GetHandler) HandleReadMeta(req ReadMetaReq) ReadMetaResp {
	// Check if metadata exists
	if !gh.localStore.MetaExists(req.FileID) {
		if gh.logger != nil {
			gh.logger.Log("READ_META_NOT_FOUND", fmt.Sprintf("Metadata for %s not found", req.FileID))
		}
		return ReadMetaResp{OK: false, Err: "metadata not found"}
	}

	// Read metadata
	meta, err := gh.localStore.ReadMeta(req.FileID)
	if err != nil {
		if gh.logger != nil {
			gh.logger.Log("READ_META_ERROR", fmt.Sprintf("Failed to read metadata for %s: %v", req.FileID, err))
		}
		return ReadMetaResp{OK: false, Err: err.Error()}
	}

	if gh.logger != nil {
		gh.logger.Log("READ_META_SUCCESS", fmt.Sprintf("Read metadata for %s (length=%d, appends=%d)", req.FileID, meta.Length, len(meta.Appends)))
	}

	return ReadMetaResp{OK: true, Meta: meta}
}

// ============================================================================
// GET FROM REPLICA COORDINATOR (Direct Replica Access)
// ============================================================================

// GetFromReplicaCoordinator handles direct file retrieval from specific replica
type GetFromReplicaCoordinator struct {
	rpcClient *RPCClient
	logger    *logger.Logger
}

// NewGetFromReplicaCoordinator creates coordinator for direct replica access
func NewGetFromReplicaCoordinator(rpcClient *RPCClient, logger *logger.Logger) *GetFromReplicaCoordinator {
	return &GetFromReplicaCoordinator{
		rpcClient: rpcClient,
		logger:    logger,
	}
}

// GetFromReplica fetches file directly from specified replica (no routing, no quorum)
func (gfr *GetFromReplicaCoordinator) GetFromReplica(vmAddress string, filename string) ([]byte, error) {
	// Parse VM address (format: "IP:Port" or just "IP")
	ip, port, err := gfr.parseVMAddress(vmAddress)
	if err != nil {
		if gfr.logger != nil {
			gfr.logger.Log("GET_FROM_REPLICA_ERROR", fmt.Sprintf("Failed to parse VM address '%s': %v", vmAddress, err))
		}
		return nil, fmt.Errorf("invalid VM address: %v", err)
	}

	if gfr.logger != nil {
		gfr.logger.Log("GET_FROM_REPLICA_START", fmt.Sprintf("Fetching '%s' directly from replica %s:%d", filename, ip, port))
	}

	// Create endpoint for target replica (NodeID not needed for direct access)
	endpoint := routing.Endpoint{
		IP:     ip,
		Port:   uint16(port),
		NodeID: 0, // Not used in direct access
	}

	// Send GET_FILE RPC directly to this specific replica
	req := GetFileReq{FileID: filename}
	resp := gfr.rpcClient.SendGetFileRPC(endpoint, req)

	if !resp.OK {
		if gfr.logger != nil {
			gfr.logger.Log("GET_FROM_REPLICA_FAILED", fmt.Sprintf("Failed to get '%s' from %s:%d: %s", filename, ip, port, resp.Err))
		}
		return nil, fmt.Errorf("replica %s:%d returned error: %s", ip, port, resp.Err)
	}

	if gfr.logger != nil {
		gfr.logger.Log("GET_FROM_REPLICA_SUCCESS", fmt.Sprintf("Retrieved '%s' from replica %s:%d (%d bytes, %d appends)", filename, ip, port, len(resp.Data), resp.AppendCount))
	}

	return resp.Data, nil
}

// parseVMAddress parses VM address in format "IP:Port" or "IP" (defaults to 5000)
// Works with both localhost:5001 and actual VM IPs like 172.22.156.10:5000
func (gfr *GetFromReplicaCoordinator) parseVMAddress(vmAddress string) (string, int, error) {
	parts := strings.Split(vmAddress, ":")

	if len(parts) == 1 {
		// Only IP provided, assume default port 5000
		return parts[0], 5000, nil
	}

	if len(parts) == 2 {
		// IP:Port provided
		port, err := strconv.Atoi(parts[1])
		if err != nil {
			return "", 0, fmt.Errorf("invalid port: %v", err)
		}
		if port < 1 || port > 65535 {
			return "", 0, fmt.Errorf("port out of range: %d", port)
		}
		return parts[0], port, nil
	}

	return "", 0, fmt.Errorf("invalid format (expected IP:Port or IP)")
}
