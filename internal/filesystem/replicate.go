package filesystem

import (
	"fmt"
	"time"

	"hydfs/internal/logger"
)

// ReplicateHandler handles incoming REPLICATE_FILE requests
type ReplicateHandler struct {
	localStore       LocalStore
	logger           *logger.Logger
	bandwidthTracker *BandwidthTracker
}

// NewReplicateHandler creates a new replicate handler
func NewReplicateHandler(localStore LocalStore, logger *logger.Logger, bandwidthTracker *BandwidthTracker) *ReplicateHandler {
	return &ReplicateHandler{
		localStore:       localStore,
		logger:           logger,
		bandwidthTracker: bandwidthTracker,
	}
}

// HandleReplicateFile processes REPLICATE_FILE request
func (rh *ReplicateHandler) HandleReplicateFile(req ReplicateFileReq) ReplicateFileResp {
	// Print terminal message: Request received
	fmt.Printf("[%s] [REPLICA] Received REPLICATE request for '%s' (base=%d bytes, appends=%d files)\n",
		time.Now().Format("15:04:05.000"), req.FileID, len(req.BaseFile), len(req.AppendFiles))

	// Track received bytes
	appendFilesSize := 0
	for _, data := range req.AppendFiles {
		appendFilesSize += len(data)
	}
	rh.bandwidthTracker.RecordReplicateReceived(len(req.BaseFile), appendFilesSize, req.Meta)

	if rh.logger != nil {
		rh.logger.Log("REPLICATE_FILE_START", fmt.Sprintf("Replicating file %s (base=%d bytes, appends=%d files)",
			req.FileID, len(req.BaseFile), len(req.AppendFiles)))
	}

	// 1. Write base file
	err := rh.localStore.WriteFile(req.FileID, req.BaseFile)
	if err != nil {
		if rh.logger != nil {
			rh.logger.Log("REPLICATE_FILE_ERROR", fmt.Sprintf("Failed to write base file %s: %v", req.FileID, err))
		}
		return ReplicateFileResp{OK: false, Err: err.Error()}
	}

	// 2. Write all append files
	for appendFilename, appendData := range req.AppendFiles {
		err := rh.localStore.WriteAppendFile(appendFilename, appendData)
		if err != nil {
			if rh.logger != nil {
				rh.logger.Log("REPLICATE_APPEND_ERROR", fmt.Sprintf("Failed to write append file %s: %v", appendFilename, err))
			}
			return ReplicateFileResp{OK: false, Err: err.Error()}
		}
	}

	// 3. Write metadata
	err = rh.localStore.WriteMeta(req.FileID, req.Meta)
	if err != nil {
		if rh.logger != nil {
			rh.logger.Log("REPLICATE_META_ERROR", fmt.Sprintf("Failed to write metadata %s: %v", req.FileID, err))
		}
		return ReplicateFileResp{OK: false, Err: err.Error()}
	}

	if rh.logger != nil {
		rh.logger.Log("REPLICATE_FILE_SUCCESS", fmt.Sprintf("Successfully replicated file %s (base=%d bytes, appends=%d files, meta length=%d)",
			req.FileID, len(req.BaseFile), len(req.AppendFiles), req.Meta.Length))
	}

	// Print terminal message: Operation completed
	fmt.Printf("[%s] [REPLICA] Successfully replicated '%s' (base=%d bytes, appends=%d files)\n",
		time.Now().Format("15:04:05.000"), req.FileID, len(req.BaseFile), len(req.AppendFiles))

	return ReplicateFileResp{OK: true}
}
