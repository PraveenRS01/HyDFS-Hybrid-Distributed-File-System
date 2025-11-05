package filesystem

import (
	"fmt"

	"hydfs/internal/logger"
	"hydfs/internal/routing"
)

// LsCoordinator handles LS operation (list file locations)
type LsCoordinator struct {
	routingManager *routing.RoutingManager
	rpcClient      *RPCClient
	logger         *logger.Logger
}

// NewLsCoordinator creates a new LS coordinator
func NewLsCoordinator(routingManager *routing.RoutingManager, rpcClient *RPCClient, logger *logger.Logger) *LsCoordinator {
	return &LsCoordinator{
		routingManager: routingManager,
		rpcClient:      rpcClient,
		logger:         logger,
	}
}

// ReplicaInfo contains information about a replica that stores the file
type ReplicaInfo struct {
	NodeID  uint64
	IP      string
	Port    uint16
	HasFile bool
}

// FileLocationInfo contains information about file locations
type FileLocationInfo struct {
	Filename         string
	FileID           uint64
	IntendedReplicas []ReplicaInfo
	StoredReplicas   []ReplicaInfo
}

// ListFileLocations lists all replicas storing a file
func (lc *LsCoordinator) ListFileLocations(filename string) (*FileLocationInfo, error) {
	// 1. Compute file ID
	fileID := routing.HashFile(filename)

	if lc.logger != nil {
		lc.logger.Log("LS_START", fmt.Sprintf("Listing locations for file '%s' (FileID=%d)", filename, fileID))
	}

	// 2. Check if ring is empty
	if lc.routingManager.IsRingEmpty() {
		return nil, fmt.Errorf("ring is empty, no replicas available")
	}

	// 3. Get intended replicas from routing (consistent hashing)
	replicaIDs, endpoints := lc.routingManager.GetReplicas(filename)
	if len(replicaIDs) == 0 {
		return nil, fmt.Errorf("no replicas found for file %s", filename)
	}

	// 4. Check file existence on each intended replica
	var intendedReplicas []ReplicaInfo
	var storedReplicas []ReplicaInfo

	for i, endpoint := range endpoints {
		replicaInfo := ReplicaInfo{
			NodeID:  replicaIDs[i],
			IP:      endpoint.IP,
			Port:    endpoint.Port,
			HasFile: false,
		}

		// Check if file exists on this replica
		exists := lc.checkFileExists(endpoint, filename)
		replicaInfo.HasFile = exists

		intendedReplicas = append(intendedReplicas, replicaInfo)

		// Only add to storedReplicas if file actually exists
		if exists {
			storedReplicas = append(storedReplicas, replicaInfo)
			if lc.logger != nil {
				lc.logger.Log("LS_REPLICA_FOUND", fmt.Sprintf("File '%s' found on replica %s:%d (NodeID=%d)",
					filename, endpoint.IP, endpoint.Port, replicaIDs[i]))
			}
		} else {
			if lc.logger != nil {
				lc.logger.Log("LS_REPLICA_MISSING", fmt.Sprintf("File '%s' NOT found on replica %s:%d (NodeID=%d)",
					filename, endpoint.IP, endpoint.Port, replicaIDs[i]))
			}
		}
	}

	locationInfo := &FileLocationInfo{
		Filename:         filename,
		FileID:           fileID,
		IntendedReplicas: intendedReplicas,
		StoredReplicas:   storedReplicas,
	}

	if lc.logger != nil {
		lc.logger.Log("LS_SUCCESS", fmt.Sprintf("Listed locations for '%s': %d/%d replicas have the file",
			filename, len(storedReplicas), len(intendedReplicas)))
	}

	return locationInfo, nil
}

// checkFileExists checks if a file exists on a specific replica
func (lc *LsCoordinator) checkFileExists(endpoint routing.Endpoint, filename string) bool {
	// Send lightweight GET request to check existence
	req := GetFileReq{FileID: filename}
	resp := lc.rpcClient.SendGetFileRPC(endpoint, req)

	// File exists if GET succeeds
	return resp.OK
}
