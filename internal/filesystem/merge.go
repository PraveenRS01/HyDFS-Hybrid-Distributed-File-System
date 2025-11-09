package filesystem

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/routing"
)

// MergeCoordinator handles MERGE operation initiation
type MergeCoordinator struct {
	routingManager *routing.RoutingManager
	rpcClient      *RPCClient
	logger         *logger.Logger

	// Merge coordination: prevent concurrent merges on same file
	activeMerges map[string]bool
	mergeMutex   sync.Mutex
}

// NewMergeCoordinator creates a new MERGE coordinator
func NewMergeCoordinator(routingManager *routing.RoutingManager, rpcClient *RPCClient, logger *logger.Logger) *MergeCoordinator {
	return &MergeCoordinator{
		routingManager: routingManager,
		rpcClient:      rpcClient,
		logger:         logger,
		activeMerges:   make(map[string]bool),
	}
}

// MergeFile initiates MERGE operation with perfect synchronization
func (mc *MergeCoordinator) MergeFile(filename string) error {
	// Check if merge is already running for this file
	mc.mergeMutex.Lock()
	if mc.activeMerges[filename] {
		// Merge already in progress, skip
		mc.mergeMutex.Unlock()
		if mc.logger != nil {
			mc.logger.Log("MERGE_SKIPPED", fmt.Sprintf("Merge already in progress for '%s', skipping", filename))
		}
		return fmt.Errorf("merge already in progress for file: %s", filename)
	}
	// Mark file as being merged
	mc.activeMerges[filename] = true
	mc.mergeMutex.Unlock()

	// Ensure we release the lock when done (success or failure)
	defer func() {
		mc.mergeMutex.Lock()
		delete(mc.activeMerges, filename)
		mc.mergeMutex.Unlock()
	}()

	if mc.logger != nil {
		mc.logger.Log("MERGE_START", fmt.Sprintf("Starting synchronized merge operation for file '%s'", filename))
	}

	// Start timing for coordinator-side merge
	startTime := time.Now()
	var phase1Time, phase2Time, phase4Time, phase5Time, phase7Time, phase8Time, phase8_5Time, phase9Time time.Duration
	fastPath := false
	numReplicas := 0
	numAppends := 0

	// Step 1: Collect metadata from ALL replicas (not quorum)
	phaseStart := time.Now()
	metas, err := mc.collectMetadataFromAllReplicas(filename)
	if err != nil {
		if mc.logger != nil {
			mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Failed to collect metadata from all replicas: %v", err))
		}
		return err
	}

	if len(metas) == 0 {
		return fmt.Errorf("no metadata collected from any replica")
	}
	phase1Time = time.Since(phaseStart)

	if mc.logger != nil {
		mc.logger.Log("MERGE_METADATA_COLLECTED", fmt.Sprintf("Collected metadata from %d replicas", len(metas)))
	}

	// Step 2: Union append entries by AppendID, sort by client timestamp
	phaseStart = time.Now()
	sortedAppends := mc.unionAndSortAppendsByTimestamp(metas)

	phase2Time = time.Since(phaseStart)
	numAppends = len(sortedAppends)

	if mc.logger != nil {
		mc.logger.Log("MERGE_APPENDS_MERGED", fmt.Sprintf("Merged %d unique append entries", len(sortedAppends)))
	}

	// Step 3: Create merged metadata with sorted appends
	mergedMeta := mc.createMergedMetadata(filename, sortedAppends)

	// Step 4: Get replica addresses for distribution
	_, replicaAddrs := mc.routingManager.GetReplicas(filename)
	numReplicas = len(replicaAddrs)

	// Step 5: Distribute merged metadata to ALL replicas
	phaseStart = time.Now()
	err = mc.distributeMergedMetadata(mergedMeta, replicaAddrs)
	if err != nil {
		if mc.logger != nil {
			mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Failed to distribute merged metadata: %v", err))
		}
		return err
	}
	phase4Time = time.Since(phaseStart)

	// Step 6: Identify missing append files per replica
	phaseStart = time.Now()
	inventory, err := mc.collectAppendFileInventory(filename, sortedAppends)
	if err != nil {
		if mc.logger != nil {
			mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Failed to collect append file inventory: %v", err))
		}
		return err
	}
	phase5Time = time.Since(phaseStart)

	missingFiles := mc.identifyMissingFiles(inventory)

	// Check if any append files actually exist on any replica
	hasAnyAppendFiles := false
	for _, files := range inventory {
		for _, exists := range files {
			if exists {
				hasAnyAppendFiles = true
				break
			}
		}
		if hasAnyAppendFiles {
			break
		}
	}

	if !hasAnyAppendFiles {
		fastPath = true
		if mc.logger != nil {
			mc.logger.Log("MERGE_INFO", "No append files exist on any replica - skipping reconstruction and going directly to cleanup")
		}
		// Skip reconstruction and go directly to cleanup (with no concurrent appends)
		phaseStart = time.Now()
		err = mc.distributeCleanMetadata(filename, replicaAddrs, []AppendEntry{})
		if err != nil {
			if mc.logger != nil {
				mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Failed to distribute clean metadata: %v", err))
			}
			return err
		}
		phase9Time = time.Since(phaseStart)

		totalDuration := time.Since(startTime)
		mc.writeCoordinatorMetrics(filename, totalDuration, phase1Time, phase2Time, phase4Time, phase5Time, phase7Time, phase8Time, phase8_5Time, phase9Time, fastPath, numReplicas, numAppends)

		if mc.logger != nil {
			mc.logger.Log("MERGE_SUCCESS", fmt.Sprintf("Successfully completed synchronized merge for file '%s' with %d append entries (no reconstruction needed)", filename, len(sortedAppends)))
			mc.logger.Log("MERGE_COORDINATOR_DURATION", fmt.Sprintf("Coordinator merge time: %d μs (%.3f ms) - Fast Path", totalDuration.Microseconds(), float64(totalDuration.Microseconds())/1000.0))
		}

		// Print terminal message
		fmt.Printf("[%s] [COORDINATOR] Merge '%s' completed in %d μs (%.3f ms) - Fast Path\n",
			time.Now().Format("15:04:05.000"), filename, totalDuration.Microseconds(), float64(totalDuration.Microseconds())/1000.0)

		return nil
	}

	// Step 7: Transfer missing files with ACK confirmation
	phaseStart = time.Now()
	if len(missingFiles) > 0 {
		err = mc.transferMissingFilesWithACK(missingFiles, inventory, replicaAddrs)
		if err != nil {
			if mc.logger != nil {
				mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Failed to transfer missing files with ACK: %v", err))
			}
			return err
		}
	} else {
		if mc.logger != nil {
			mc.logger.Log("MERGE_INFO", fmt.Sprintf("No file transfers needed - all replicas already have all append files"))
		}
	}
	phase7Time = time.Since(phaseStart)

	// Step 8: Wait for reconstruction completion on ALL replicas
	phaseStart = time.Now()
	err = mc.waitForReconstructionCompletion(filename, replicaAddrs)
	if err != nil {
		if mc.logger != nil {
			mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Failed to wait for reconstruction completion: %v", err))
		}
		return err
	}
	phase8Time = time.Since(phaseStart)

	// Step 8.5: Detect concurrent appends that happened during merge
	phaseStart = time.Now()
	concurrentAppends := mc.detectConcurrentAppends(filename, sortedAppends, replicaAddrs)
	if len(concurrentAppends) > 0 {
		if mc.logger != nil {
			mc.logger.Log("MERGE_CONCURRENT_APPENDS_DETECTED",
				fmt.Sprintf("Detected %d concurrent append(s) during merge, preserving for next merge", len(concurrentAppends)))
		}
	}
	phase8_5Time = time.Since(phaseStart)

	// Step 9: Distribute clean metadata (with concurrent appends preserved)
	phaseStart = time.Now()
	err = mc.distributeCleanMetadata(filename, replicaAddrs, concurrentAppends)
	if err != nil {
		if mc.logger != nil {
			mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Failed to distribute clean metadata: %v", err))
		}
		return err
	}
	phase9Time = time.Since(phaseStart)

	totalDuration := time.Since(startTime)
	mc.writeCoordinatorMetrics(filename, totalDuration, phase1Time, phase2Time, phase4Time, phase5Time, phase7Time, phase8Time, phase8_5Time, phase9Time, fastPath, numReplicas, numAppends)

	if mc.logger != nil {
		mc.logger.Log("MERGE_SUCCESS", fmt.Sprintf("Successfully completed synchronized merge for file '%s' with %d append entries", filename, len(sortedAppends)))
		mc.logger.Log("MERGE_COORDINATOR_DURATION", fmt.Sprintf("Coordinator merge time: %d μs (%.3f ms) - Full Reconstruction", totalDuration.Microseconds(), float64(totalDuration.Microseconds())/1000.0))
	}

	// Print terminal message
	fmt.Printf("[%s] [COORDINATOR] Merge '%s' completed in %d μs (%.3f ms) - Full Reconstruction\n",
		time.Now().Format("15:04:05.000"), filename, totalDuration.Microseconds(), float64(totalDuration.Microseconds())/1000.0)

	return nil
}

// collectMetadataFromAllReplicas collects metadata from ALL replicas (not quorum)
func (mc *MergeCoordinator) collectMetadataFromAllReplicas(filename string) ([]FileMeta, error) {
	// Check if ring is empty
	if mc.routingManager.IsRingEmpty() {
		return nil, fmt.Errorf("ring is empty, cannot merge file")
	}

	// Resolve intended replicas
	replicaIDs, endpoints := mc.routingManager.GetReplicas(filename)
	if len(replicaIDs) == 0 {
		return nil, fmt.Errorf("no replicas found for file %s", filename)
	}

	// Collect metadata from ALL replicas
	var metas []FileMeta
	for _, endpoint := range endpoints {
		req := ReadMetaReq{FileID: filename}
		resp := mc.rpcClient.SendReadMetaRPC(endpoint, req)
		if resp.OK {
			metas = append(metas, resp.Meta)
			if mc.logger != nil {
				mc.logger.Log("MERGE_DEBUG_METADATA", fmt.Sprintf("Collected metadata from %s:%d: FileID=%s, Length=%d, Appends=%d",
					endpoint.IP, endpoint.Port, resp.Meta.FileID, resp.Meta.Length, len(resp.Meta.Appends)))
			}
		} else {
			if mc.logger != nil {
				mc.logger.Log("MERGE_METADATA_ERROR", fmt.Sprintf("Failed to read metadata from %s:%d: %s", endpoint.IP, endpoint.Port, resp.Err))
			}
		}
	}

	return metas, nil
}

// unionAndSortAppendsByTimestamp unions append entries by AppendID and sorts by client timestamp
func (mc *MergeCoordinator) unionAndSortAppendsByTimestamp(metas []FileMeta) []AppendEntry {
	// Union all append entries by AppendID
	appendMap := make(map[string]AppendEntry)
	for i, meta := range metas {
		if mc.logger != nil {
			mc.logger.Log("MERGE_DEBUG_UNION", fmt.Sprintf("Processing metadata %d: FileID=%s, Appends=%d", i, meta.FileID, len(meta.Appends)))
		}
		for j, entry := range meta.Appends {
			if mc.logger != nil {
				mc.logger.Log("MERGE_DEBUG_APPEND", fmt.Sprintf("Append %d: AppendID=%s, ClientID=%s, Timestamp=%d, AppendFile=%s",
					j, entry.AppendID, entry.ClientID, entry.Timestamp, entry.AppendFile))
			}
			appendMap[entry.AppendID] = entry
		}
	}

	// Convert to slice
	var allAppends []AppendEntry
	for _, entry := range appendMap {
		allAppends = append(allAppends, entry)
	}

	// Sort by client timestamp (not filename timestamp)
	sort.Slice(allAppends, func(i, j int) bool {
		return allAppends[i].Timestamp < allAppends[j].Timestamp
	})

	if mc.logger != nil {
		mc.logger.Log("MERGE_DEBUG_UNION_RESULT", fmt.Sprintf("Union result: %d unique append entries", len(allAppends)))
	}

	return allAppends
}

// createMergedMetadata creates merged metadata with sorted appends
func (mc *MergeCoordinator) createMergedMetadata(filename string, sortedAppends []AppendEntry) FileMeta {
	return FileMeta{
		FileID:       filename,
		Length:       mc.calculateTotalLength(sortedAppends),
		Appends:      sortedAppends,
		LastUpdateTS: time.Now().Unix(),
	}
}

// distributeMergedMetadata distributes merged metadata to ALL replicas
func (mc *MergeCoordinator) distributeMergedMetadata(mergedMeta FileMeta, replicaAddrs []routing.Endpoint) error {
	// Create merge metadata request
	mergeReq := MergeMetadataReq{
		MessageType: "MERGE_METADATA",
		FileID:      mergedMeta.FileID,
		Meta:        mergedMeta,
	}

	// Send to ALL replicas and collect responses
	successCount := 0
	for _, addr := range replicaAddrs {
		resp := mc.rpcClient.SendMergeMetadataRPC(addr, mergeReq)
		if resp.OK {
			successCount++
		} else {
			if mc.logger != nil {
				mc.logger.Log("MERGE_METADATA_ERROR", fmt.Sprintf("Failed to distribute metadata to %s:%d: %s", addr.IP, addr.Port, resp.Err))
			}
		}
	}

	// ALL replicas must succeed
	if successCount != len(replicaAddrs) {
		return fmt.Errorf("merge metadata distribution failed: %d/%d replicas succeeded (need all)", successCount, len(replicaAddrs))
	}

	if mc.logger != nil {
		mc.logger.Log("MERGE_METADATA_DISTRIBUTED", fmt.Sprintf("Distributed merged metadata to %d/%d replicas", successCount, len(replicaAddrs)))
	}

	return nil
}

// transferMissingFilesWithACK transfers missing files with ACK confirmation
// Uses inventory to find sources and transfers to EVERY destination replica that needs each file
func (mc *MergeCoordinator) transferMissingFilesWithACK(missingFiles map[string][]string, inventory map[string]map[string]bool, replicaAddrs []routing.Endpoint) error {
	// Build a map: appendFile -> list of source replicaIDs that have it
	fileSources := make(map[string][]string)
	for replicaID, files := range inventory {
		for appendFile, exists := range files {
			if exists {
				fileSources[appendFile] = append(fileSources[appendFile], replicaID)
			}
		}
	}

	// For each replica that needs files
	for destReplicaID, missingList := range missingFiles {
		for _, missingFile := range missingList {
			// Find which replicas have this file (sources) from inventory
			sources := fileSources[missingFile]

			if len(sources) == 0 {
				// No source has this file - log and continue
				if mc.logger != nil {
					mc.logger.Log("MERGE_ERROR", fmt.Sprintf("No source found for file %s, cannot transfer to %s", missingFile, destReplicaID))
				}
				continue
			}

			// Pick first available source
			sourceReplicaID := sources[0]

			// Find endpoint for source
			sourceEndpoint := mc.findReplicaByID(sourceReplicaID, replicaAddrs)
			if sourceEndpoint.IP == "" {
				if mc.logger != nil {
					mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Source replica %s not found in replicaAddrs", sourceReplicaID))
				}
				continue
			}

			// Find endpoint for destination
			destEndpoint := mc.findReplicaByID(destReplicaID, replicaAddrs)
			if destEndpoint.IP == "" {
				if mc.logger != nil {
					mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Destination replica %s not found in replicaAddrs", destReplicaID))
				}
				continue
			}

			// Transfer file from source to destination
			transferReq := SendAppendFileToReplicaReq{
				MessageType: "SEND_APPEND_FILE_TO_REPLICA",
				AppendFile:  missingFile,
				DestIP:      destEndpoint.IP,
				DestPort:    int(destEndpoint.Port) + 1000,
				DestNodeID:  destEndpoint.NodeID,
			}

			// Execute transfer
			resp := mc.rpcClient.SendSendAppendFileToReplicaRPC(sourceEndpoint, transferReq)
			if !resp.OK {
				return fmt.Errorf("failed to transfer %s from %s to %s: %s",
					missingFile, sourceReplicaID, destReplicaID, resp.Err)
			}

			if mc.logger != nil {
				mc.logger.Log("MERGE_TRANSFER_SUCCESS",
					fmt.Sprintf("Transferred %s from %s to %s",
						missingFile, sourceReplicaID, destReplicaID))
			}
		}
	}

	return nil
}

// waitForReconstructionCompletion waits for ALL replicas to complete reconstruction
func (mc *MergeCoordinator) waitForReconstructionCompletion(filename string, replicaAddrs []routing.Endpoint) error {
	// Send reconstruction request to ALL replicas
	reconstructReq := ReconstructFileReq{
		MessageType: "RECONSTRUCT_FILE",
		FileID:      filename,
		Meta:        FileMeta{}, // Will be filled by each replica from local metadata
	}

	successCount := 0
	for _, addr := range replicaAddrs {
		resp := mc.rpcClient.SendReconstructFileRPC(addr, reconstructReq)
		if resp.OK {
			successCount++
		} else {
			if mc.logger != nil {
				mc.logger.Log("MERGE_RECONSTRUCTION_ERROR", fmt.Sprintf("Failed to reconstruct on %s:%d: %s", addr.IP, addr.Port, resp.Err))
			}
		}
	}

	// ALL replicas must succeed
	if successCount != len(replicaAddrs) {
		return fmt.Errorf("reconstruction failed: %d/%d replicas succeeded (need all)", successCount, len(replicaAddrs))
	}

	if mc.logger != nil {
		mc.logger.Log("MERGE_RECONSTRUCTION_COMPLETE", fmt.Sprintf("All %d replicas completed reconstruction", successCount))
	}

	return nil
}

// detectConcurrentAppends detects append entries that were added during the merge operation
func (mc *MergeCoordinator) detectConcurrentAppends(filename string, originalAppends []AppendEntry, replicaAddrs []routing.Endpoint) []AppendEntry {
	// Create a set of original append IDs for quick lookup
	originalAppendIDs := make(map[string]bool)
	for _, entry := range originalAppends {
		originalAppendIDs[entry.AppendID] = true
	}

	// Collect current metadata from all replicas after reconstruction
	concurrentAppendsMap := make(map[string]AppendEntry)

	for _, endpoint := range replicaAddrs {
		req := ReadMetaReq{FileID: filename}
		resp := mc.rpcClient.SendReadMetaRPC(endpoint, req)
		if resp.OK {
			// Check each append in current metadata
			for _, entry := range resp.Meta.Appends {
				// If this append wasn't in the original merge set, it's concurrent
				if !originalAppendIDs[entry.AppendID] {
					concurrentAppendsMap[entry.AppendID] = entry
					if mc.logger != nil {
						mc.logger.Log("MERGE_CONCURRENT_APPEND_FOUND",
							fmt.Sprintf("Found concurrent append: %s (timestamp=%d) on replica %s:%d",
								entry.AppendID, entry.Timestamp, endpoint.IP, endpoint.Port))
					}
				}
			}
		}
	}

	// Convert map to sorted slice
	var concurrentAppends []AppendEntry
	for _, entry := range concurrentAppendsMap {
		concurrentAppends = append(concurrentAppends, entry)
	}

	// Sort by timestamp to maintain ordering
	sort.Slice(concurrentAppends, func(i, j int) bool {
		return concurrentAppends[i].Timestamp < concurrentAppends[j].Timestamp
	})

	return concurrentAppends
}

// distributeCleanMetadata distributes clean metadata (with optional concurrent appends) to ALL replicas
func (mc *MergeCoordinator) distributeCleanMetadata(filename string, replicaAddrs []routing.Endpoint, concurrentAppends []AppendEntry) error {
	// Create clean metadata with concurrent appends preserved
	cleanMeta := FileMeta{
		FileID:       filename,
		Length:       0,                 // Will be updated by each replica
		Appends:      concurrentAppends, // Preserve concurrent appends for next merge
		LastUpdateTS: time.Now().Unix(),
	}

	// Create write metadata request
	writeReq := WriteMetaReq{
		FileID: filename,
		Meta:   cleanMeta,
	}

	successCount := 0
	for _, addr := range replicaAddrs {
		resp := mc.rpcClient.SendWriteMetaRPC(addr, writeReq)
		if resp.OK {
			successCount++
		} else {
			if mc.logger != nil {
				mc.logger.Log("MERGE_CLEAN_META_ERROR", fmt.Sprintf("Failed to write clean metadata to %s:%d: %s", addr.IP, addr.Port, resp.Err))
			}
		}
	}

	// ALL replicas must succeed
	if successCount != len(replicaAddrs) {
		return fmt.Errorf("clean metadata distribution failed: %d/%d replicas succeeded (need all)", successCount, len(replicaAddrs))
	}

	if mc.logger != nil {
		mc.logger.Log("MERGE_CLEAN_META_DISTRIBUTED", fmt.Sprintf("Distributed clean metadata to %d/%d replicas", successCount, len(replicaAddrs)))
	}

	return nil
}

// findReplicaByID finds replica endpoint by replica ID string
func (mc *MergeCoordinator) findReplicaByID(replicaID string, replicaAddrs []routing.Endpoint) routing.Endpoint {
	for _, endpoint := range replicaAddrs {
		replicaIDFromEndpoint := fmt.Sprintf("%s:%d", endpoint.IP, endpoint.Port)
		if replicaIDFromEndpoint == replicaID {
			return endpoint
		}
	}
	return routing.Endpoint{} // Return empty endpoint if not found
}

// collectMetadataFromReplicas collects metadata from all replicas
func (mc *MergeCoordinator) collectMetadataFromReplicas(filename string) ([]FileMeta, error) {
	// Check if ring is empty
	if mc.routingManager.IsRingEmpty() {
		return nil, fmt.Errorf("ring is empty, cannot merge file")
	}

	// Resolve intended replicas
	replicaIDs, endpoints := mc.routingManager.GetReplicas(filename)
	if len(replicaIDs) == 0 {
		return nil, fmt.Errorf("no replicas found for file %s", filename)
	}

	// Collect metadata from all replicas
	var metas []FileMeta
	for _, endpoint := range endpoints {
		req := ReadMetaReq{FileID: filename}
		resp := mc.rpcClient.SendReadMetaRPC(endpoint, req)
		if resp.OK {
			metas = append(metas, resp.Meta)
		}
	}

	return metas, nil
}

// mergeAndSortAppendEntries merges append entries by AppendID and sorts by filename timestamp
func (mc *MergeCoordinator) mergeAndSortAppendEntries(metas []FileMeta) []AppendEntry {
	// Union all append entries by AppendID
	appendMap := make(map[string]AppendEntry)
	for _, meta := range metas {
		for _, entry := range meta.Appends {
			appendMap[entry.AppendID] = entry
		}
	}

	// Convert to slice
	var allAppends []AppendEntry
	for _, entry := range appendMap {
		allAppends = append(allAppends, entry)
	}

	// Sort by filename timestamp (extracted from AppendFile)
	sort.Slice(allAppends, func(i, j int) bool {
		timestampI := mc.extractTimestampFromFilename(allAppends[i].AppendFile)
		timestampJ := mc.extractTimestampFromFilename(allAppends[j].AppendFile)
		return timestampI < timestampJ
	})

	return allAppends
}

// extractTimestampFromFilename extracts timestamp from filename
func (mc *MergeCoordinator) extractTimestampFromFilename(appendFile string) int64 {
	// Extract timestamp from filename: "filename_clientID_timestamp.data"
	parts := strings.Split(appendFile, "_")
	if len(parts) >= 3 {
		timestampStr := strings.TrimSuffix(parts[len(parts)-1], ".data")
		if timestamp, err := strconv.ParseInt(timestampStr, 10, 64); err == nil {
			return timestamp
		}
	}
	return 0
}

// calculateTotalLength calculates total file length from append entries
func (mc *MergeCoordinator) calculateTotalLength(appends []AppendEntry) int64 {
	var totalLength int64
	for _, append := range appends {
		totalLength += append.Length
	}
	return totalLength
}

// collectAppendFileInventory collects inventory of which append files exist on which replicas
func (mc *MergeCoordinator) collectAppendFileInventory(filename string, sortedAppends []AppendEntry) (map[string]map[string]bool, error) {
	// Get replica addresses
	_, replicaAddrs := mc.routingManager.GetReplicas(filename)
	if len(replicaAddrs) == 0 {
		return nil, fmt.Errorf("no replicas found for file %s", filename)
	}

	// Build inventory: replica -> appendFile -> exists
	inventory := make(map[string]map[string]bool)

	for _, endpoint := range replicaAddrs {
		replicaID := fmt.Sprintf("%s:%d", endpoint.IP, endpoint.Port)
		inventory[replicaID] = make(map[string]bool)

		// Check each append file on this replica
		for _, appendEntry := range sortedAppends {
			req := CheckAppendFileExistsReq{
				MessageType: "CHECK_APPEND_FILE_EXISTS",
				AppendFile:  appendEntry.AppendFile,
			}
			resp := mc.rpcClient.SendCheckAppendFileExistsRPC(endpoint, req)

			if resp.OK {
				inventory[replicaID][appendEntry.AppendFile] = resp.Exists
			} else {
				// If RPC failed, assume file doesn't exist
				inventory[replicaID][appendEntry.AppendFile] = false
				if mc.logger != nil {
					mc.logger.Log("MERGE_INVENTORY_ERROR", fmt.Sprintf("Failed to check append file %s on %s: %s",
						appendEntry.AppendFile, replicaID, resp.Err))
				}
			}
		}
	}

	if mc.logger != nil {
		mc.logger.Log("MERGE_INVENTORY_COLLECTED", fmt.Sprintf("Collected inventory for %d append files across %d replicas",
			len(sortedAppends), len(replicaAddrs)))
	}

	return inventory, nil
}

// identifyMissingFiles identifies which files are missing on which replicas
func (mc *MergeCoordinator) identifyMissingFiles(inventory map[string]map[string]bool) map[string][]string {
	missingFiles := make(map[string][]string)

	for replicaID, files := range inventory {
		var missing []string
		for appendFile, exists := range files {
			if !exists {
				missing = append(missing, appendFile)
			}
		}
		if len(missing) > 0 {
			missingFiles[replicaID] = missing
		}
	}

	if mc.logger != nil {
		totalMissing := 0
		for _, missing := range missingFiles {
			totalMissing += len(missing)
		}
		mc.logger.Log("MERGE_MISSING_FILES_IDENTIFIED", fmt.Sprintf("Identified %d missing files across %d replicas",
			totalMissing, len(missingFiles)))
	}

	return missingFiles
}

// findReplicaWithFile finds a replica that has the specified append file
func (mc *MergeCoordinator) findReplicaWithFile(appendFile string, inventory map[string]map[string]bool, replicaAddrs []routing.Endpoint) routing.Endpoint {
	for replicaID, files := range inventory {
		if exists, found := files[appendFile]; found && exists {
			// Find the endpoint for this replica ID
			for _, endpoint := range replicaAddrs {
				replicaIDFromEndpoint := fmt.Sprintf("%s:%d", endpoint.IP, endpoint.Port)
				if replicaIDFromEndpoint == replicaID {
					return endpoint
				}
			}
		}
	}
	return routing.Endpoint{} // Return empty endpoint if not found
}

// transferMissingAppendFiles transfers all missing append files to their respective replicas
func (mc *MergeCoordinator) transferMissingAppendFiles(filename string, inventory map[string]map[string]bool) error {
	// Get replica addresses
	_, replicaAddrs := mc.routingManager.GetReplicas(filename)

	// Identify missing files
	missingFiles := mc.identifyMissingFiles(inventory)

	if len(missingFiles) == 0 {
		if mc.logger != nil {
			mc.logger.Log("MERGE_NO_MISSING_FILES", "No missing append files found, skipping transfer")
		}
		return nil
	}

	// Transfer missing files
	for replicaID, missingList := range missingFiles {
		// Find the endpoint for this replica ID
		var destEndpoint routing.Endpoint
		for _, endpoint := range replicaAddrs {
			replicaIDFromEndpoint := fmt.Sprintf("%s:%d", endpoint.IP, endpoint.Port)
			if replicaIDFromEndpoint == replicaID {
				destEndpoint = endpoint
				break
			}
		}

		if destEndpoint.IP == "" {
			if mc.logger != nil {
				mc.logger.Log("MERGE_ERROR", fmt.Sprintf("Could not find endpoint for replica %s", replicaID))
			}
			continue
		}

		for _, missingFile := range missingList {
			// Find source replica
			sourceEndpoint := mc.findReplicaWithFile(missingFile, inventory, replicaAddrs)
			if sourceEndpoint.IP == "" {
				if mc.logger != nil {
					mc.logger.Log("MERGE_WARNING", fmt.Sprintf("No replica has append file %s", missingFile))
				}
				continue
			}

			// Transfer file using direct peer-to-peer communication
			err := mc.transferSingleAppendFile(sourceEndpoint, destEndpoint, missingFile)
			if err != nil {
				if mc.logger != nil {
					mc.logger.Log("MERGE_TRANSFER_ERROR", fmt.Sprintf("Failed to transfer %s: %v", missingFile, err))
				}
				return err
			}
		}
	}

	if mc.logger != nil {
		mc.logger.Log("MERGE_TRANSFER_COMPLETE", "Successfully transferred all missing append files")
	}

	return nil
}

// transferSingleAppendFile transfers a single append file from source to destination
func (mc *MergeCoordinator) transferSingleAppendFile(sourceAddr, destAddr routing.Endpoint, appendFile string) error {
	// Send direct transfer instruction to source replica
	req := SendAppendFileToReplicaReq{
		MessageType: "SEND_APPEND_FILE_TO_REPLICA",
		AppendFile:  appendFile,
		DestIP:      destAddr.IP,
		DestPort:    int(destAddr.Port) + 1000, // TCP port
		DestNodeID:  destAddr.NodeID,
	}

	resp := mc.rpcClient.SendSendAppendFileToReplicaRPC(sourceAddr, req)
	if !resp.OK {
		return fmt.Errorf("failed to transfer append file: %s", resp.Err)
	}

	if mc.logger != nil {
		mc.logger.Log("MERGE_TRANSFER_SUCCESS", fmt.Sprintf("Transferred %s from %s:%d to %s:%d",
			appendFile, sourceAddr.IP, sourceAddr.Port, destAddr.IP, destAddr.Port))
	}

	return nil
}

// writeCoordinatorMetrics writes coordinator-side merge metrics to file
func (mc *MergeCoordinator) writeCoordinatorMetrics(filename string, totalDuration, phase1, phase2, phase4, phase5, phase7, phase8, phase8_5, phase9 time.Duration, fastPath bool, numReplicas, numAppends int) {
	// Create metrics directory if it doesn't exist
	metricsDir := "metrics"
	err := os.MkdirAll(metricsDir, 0755)
	if err != nil {
		if mc.logger != nil {
			mc.logger.Log("MERGE_COORDINATOR_METRICS_ERROR", fmt.Sprintf("Failed to create metrics directory: %v", err))
		}
		return
	}

	// Create metrics filename with timestamp
	timestamp := time.Now().Format("20060102_150405")
	metricsFilename := fmt.Sprintf("%s/merge_coordinator_%s_%s.txt", metricsDir, filename, timestamp)

	// Convert to microseconds for precision
	totalUs := totalDuration.Microseconds()
	totalMs := float64(totalUs) / 1000.0

	// Calculate percentages
	calcPercent := func(phaseDur time.Duration) float64 {
		if totalDuration == 0 {
			return 0
		}
		return float64(phaseDur.Microseconds()) * 100.0 / float64(totalUs)
	}

	// Determine merge type
	mergeType := "Full Reconstruction"
	if fastPath {
		mergeType = "Fast Path (metadata-only)"
	}

	// Format metrics content with conditional phases
	var content string
	if fastPath {
		// Fast path: only phases 1, 2, 4, 5, 9
		content = fmt.Sprintf(`Merge Coordinator Timing Metrics
=================================
Filename: %s
Timestamp: %s
Merge Type: %s

Total Merge Duration: %d μs (%.3f ms)

Phase Breakdown:
  1. Metadata Collection:     %d μs (%.1f%%)
  2. Union & Sort:             %d μs (%.1f%%)
  4. Metadata Distribution:    %d μs (%.1f%%)
  5. Inventory Collection:     %d μs (%.1f%%)
  9. Cleanup Distribution:     %d μs (%.1f%%)

Metadata:
  Number of Replicas: %d
  Number of Appends: %d
`,
			filename,
			time.Now().Format("2006-01-02 15:04:05"),
			mergeType,
			totalUs, totalMs,
			phase1.Microseconds(), calcPercent(phase1),
			phase2.Microseconds(), calcPercent(phase2),
			phase4.Microseconds(), calcPercent(phase4),
			phase5.Microseconds(), calcPercent(phase5),
			phase9.Microseconds(), calcPercent(phase9),
			numReplicas,
			numAppends)
	} else {
		// Full reconstruction: all phases
		content = fmt.Sprintf(`Merge Coordinator Timing Metrics
=================================
Filename: %s
Timestamp: %s
Merge Type: %s

Total Merge Duration: %d μs (%.3f ms)

Phase Breakdown:
  1. Metadata Collection:     %d μs (%.1f%%)
  2. Union & Sort:             %d μs (%.1f%%)
  4. Metadata Distribution:    %d μs (%.1f%%)
  5. Inventory Collection:     %d μs (%.1f%%)
  7. File Transfers:           %d μs (%.1f%%)
  8. Reconstruction Wait:      %d μs (%.1f%%)
  8.5. Concurrent Detection:   %d μs (%.1f%%)
  9. Cleanup Distribution:     %d μs (%.1f%%)

Metadata:
  Number of Replicas: %d
  Number of Appends: %d
`,
			filename,
			time.Now().Format("2006-01-02 15:04:05"),
			mergeType,
			totalUs, totalMs,
			phase1.Microseconds(), calcPercent(phase1),
			phase2.Microseconds(), calcPercent(phase2),
			phase4.Microseconds(), calcPercent(phase4),
			phase5.Microseconds(), calcPercent(phase5),
			phase7.Microseconds(), calcPercent(phase7),
			phase8.Microseconds(), calcPercent(phase8),
			phase8_5.Microseconds(), calcPercent(phase8_5),
			phase9.Microseconds(), calcPercent(phase9),
			numReplicas,
			numAppends)
	}

	// Write to file
	err = os.WriteFile(metricsFilename, []byte(content), 0644)
	if err != nil {
		if mc.logger != nil {
			mc.logger.Log("MERGE_COORDINATOR_METRICS_ERROR", fmt.Sprintf("Failed to write coordinator metrics file: %v", err))
		}
		return
	}

	if mc.logger != nil {
		mc.logger.Log("MERGE_COORDINATOR_METRICS_WRITTEN", fmt.Sprintf("Wrote coordinator metrics to %s", metricsFilename))
	}
}

// MergeHandler handles incoming MERGE requests
type MergeHandler struct {
	localStore LocalStore
	logger     *logger.Logger
}

// NewMergeHandler creates a new merge handler
func NewMergeHandler(localStore LocalStore, logger *logger.Logger) *MergeHandler {
	return &MergeHandler{
		localStore: localStore,
		logger:     logger,
	}
}

// HandleCheckAppendFileExists processes CHECK_APPEND_FILE_EXISTS request
func (mh *MergeHandler) HandleCheckAppendFileExists(req CheckAppendFileExistsReq) CheckAppendFileExistsResp {
	if mh.logger != nil {
		mh.logger.Log("TCP_CHECK_APPEND_FILE_EXISTS_REQUEST", fmt.Sprintf("Received CHECK_APPEND_FILE_EXISTS request for file %s", req.AppendFile))
	}

	// Check if append file exists
	exists := mh.localStore.AppendFileExists(req.AppendFile)

	if mh.logger != nil {
		if exists {
			mh.logger.Log("CHECK_APPEND_FILE_EXISTS_SUCCESS", fmt.Sprintf("Append file %s exists", req.AppendFile))
		} else {
			mh.logger.Log("CHECK_APPEND_FILE_EXISTS_NOT_FOUND", fmt.Sprintf("Append file %s not found", req.AppendFile))
		}
	}

	return CheckAppendFileExistsResp{OK: true, Exists: exists}
}

// HandleSendAppendFileToReplica processes SEND_APPEND_FILE_TO_REPLICA request
func (mh *MergeHandler) HandleSendAppendFileToReplica(req SendAppendFileToReplicaReq) SendAppendFileToReplicaResp {
	if mh.logger != nil {
		mh.logger.Log("TCP_SEND_APPEND_FILE_TO_REPLICA_REQUEST", fmt.Sprintf("Received SEND_APPEND_FILE_TO_REPLICA request for file %s to %s:%d",
			req.AppendFile, req.DestIP, req.DestPort))
	}

	// 1. Check if append file exists locally
	if !mh.localStore.AppendFileExists(req.AppendFile) {
		return SendAppendFileToReplicaResp{OK: false, Err: "append file not found"}
	}

	// 2. Read append file data
	data, err := mh.localStore.ReadAppendFile(req.AppendFile)
	if err != nil {
		return SendAppendFileToReplicaResp{OK: false, Err: err.Error()}
	}

	// 3. Send directly to destination replica
	destAddr := fmt.Sprintf("%s:%d", req.DestIP, req.DestPort)

	// Connect to destination replica
	conn, err := net.Dial("tcp", destAddr)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("SEND_APPEND_FILE_TO_REPLICA_ERROR", fmt.Sprintf("Failed to connect to %s: %v", destAddr, err))
		}
		return SendAppendFileToReplicaResp{OK: false, Err: fmt.Sprintf("failed to connect to %s: %v", destAddr, err)}
	}
	defer conn.Close()

	// Send the append file data to destination
	encoder := json.NewEncoder(conn)
	fileTransferReq := ReceiveAppendFileReq{
		MessageType: "RECEIVE_APPEND_FILE",
		AppendFile:  req.AppendFile,
		Data:        data,
	}

	err = encoder.Encode(fileTransferReq)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("SEND_APPEND_FILE_TO_REPLICA_ERROR", fmt.Sprintf("Failed to send data to %s: %v", destAddr, err))
		}
		return SendAppendFileToReplicaResp{OK: false, Err: fmt.Sprintf("failed to send data to %s: %v", destAddr, err)}
	}

	// Wait for confirmation from destination
	decoder := json.NewDecoder(conn)
	var resp ReceiveAppendFileResp
	err = decoder.Decode(&resp)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("SEND_APPEND_FILE_TO_REPLICA_ERROR", fmt.Sprintf("Failed to receive confirmation from %s: %v", destAddr, err))
		}
		return SendAppendFileToReplicaResp{OK: false, Err: fmt.Sprintf("failed to receive confirmation from %s: %v", destAddr, err)}
	}

	// Check if destination confirmed success
	if !resp.OK {
		errMsg := "unknown error"
		if resp.Err != "" {
			errMsg = resp.Err
		}
		if mh.logger != nil {
			mh.logger.Log("SEND_APPEND_FILE_TO_REPLICA_ERROR", fmt.Sprintf("Destination %s reported error: %s", destAddr, errMsg))
		}
		return SendAppendFileToReplicaResp{OK: false, Err: fmt.Sprintf("destination reported error: %s", errMsg)}
	}

	if mh.logger != nil {
		mh.logger.Log("SEND_APPEND_FILE_TO_REPLICA_SUCCESS", fmt.Sprintf("Successfully sent %s (%d bytes) to %s",
			req.AppendFile, len(data), destAddr))
	}

	return SendAppendFileToReplicaResp{OK: true}
}

// HandleTransferAppendFile processes TRANSFER_APPEND_FILE request
func (mh *MergeHandler) HandleTransferAppendFile(req TransferAppendFileReq) TransferAppendFileResp {
	if mh.logger != nil {
		mh.logger.Log("TCP_TRANSFER_APPEND_FILE_REQUEST", fmt.Sprintf("Received TRANSFER_APPEND_FILE request for file %s (%d bytes)",
			req.AppendFile, len(req.AppendData)))
	}

	// Write append file
	err := mh.localStore.WriteAppendFile(req.AppendFile, req.AppendData)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("TRANSFER_APPEND_FILE_ERROR", fmt.Sprintf("Failed to write append file %s: %v", req.AppendFile, err))
		}
		return TransferAppendFileResp{OK: false, Err: err.Error()}
	}

	if mh.logger != nil {
		mh.logger.Log("TRANSFER_APPEND_FILE_SUCCESS", fmt.Sprintf("Successfully wrote append file %s (%d bytes)", req.AppendFile, len(req.AppendData)))
	}

	return TransferAppendFileResp{OK: true}
}

// HandleMergeMetadata processes MERGE_METADATA request
func (mh *MergeHandler) HandleMergeMetadata(req MergeMetadataReq) MergeMetadataResp {
	// Print terminal message: Request received
	fmt.Printf("[%s] [REPLICA] Received MERGE_METADATA request for '%s' (%d appends)\n",
		time.Now().Format("15:04:05.000"), req.FileID, len(req.Meta.Appends))

	if mh.logger != nil {
		mh.logger.Log("TCP_MERGE_METADATA_REQUEST", fmt.Sprintf("Received MERGE_METADATA request for file %s (%d appends)",
			req.FileID, len(req.Meta.Appends)))
	}

	// Only update metadata - do NOT reconstruct file or delete append files yet
	// File reconstruction will happen in the reconstruction step
	cleanMeta := FileMeta{
		FileID:       req.FileID,
		Length:       req.Meta.Length,
		Appends:      req.Meta.Appends, // Preserve append entries for now
		LastUpdateTS: req.Meta.LastUpdateTS,
	}

	// Write updated metadata
	err := mh.localStore.WriteMeta(req.FileID, cleanMeta)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("MERGE_METADATA_ERROR", fmt.Sprintf("Failed to write metadata for %s: %v", req.FileID, err))
		}
		return MergeMetadataResp{OK: false, Err: err.Error()}
	}

	if mh.logger != nil {
		mh.logger.Log("MERGE_METADATA_SUCCESS", fmt.Sprintf("Updated metadata for %s (%d appends)", req.FileID, len(req.Meta.Appends)))
	}

	// Print terminal message: Operation completed
	fmt.Printf("[%s] [REPLICA] Successfully updated MERGE metadata for '%s' (%d appends)\n",
		time.Now().Format("15:04:05.000"), req.FileID, len(req.Meta.Appends))

	return MergeMetadataResp{OK: true}
}

// HandleReconstructFile processes RECONSTRUCT_FILE request
func (mh *MergeHandler) HandleReconstructFile(req ReconstructFileReq) ReconstructFileResp {
	// Start timing for replica processing
	startTime := time.Now()

	// Print terminal message: Request received
	fmt.Printf("[%s] [REPLICA] Received RECONSTRUCT_FILE request for '%s'\n",
		time.Now().Format("15:04:05.000"), req.FileID)

	if mh.logger != nil {
		mh.logger.Log("TCP_RECONSTRUCT_FILE_REQUEST", fmt.Sprintf("Received RECONSTRUCT_FILE request for file %s", req.FileID))
	}

	// 1. Read local metadata to get append entries
	localMeta, err := mh.localStore.ReadMeta(req.FileID)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("RECONSTRUCT_ERROR", fmt.Sprintf("Failed to read local metadata for %s: %v", req.FileID, err))
		}
		return ReconstructFileResp{OK: false, Err: err.Error()}
	}

	// 2. Read base file
	baseData, err := mh.localStore.ReadFile(req.FileID)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("RECONSTRUCT_ERROR", fmt.Sprintf("Failed to read base file %s: %v", req.FileID, err))
		}
		return ReconstructFileResp{OK: false, Err: err.Error()}
	}

	// 3. Reconstruct complete file using sorted appends from local metadata
	completeFile := baseData
	for _, appendEntry := range localMeta.Appends {
		appendData, err := mh.localStore.ReadAppendFile(appendEntry.AppendFile)
		if err != nil {
			if mh.logger != nil {
				mh.logger.Log("RECONSTRUCT_ERROR", fmt.Sprintf("Failed to read append file %s: %v", appendEntry.AppendFile, err))
			}
			return ReconstructFileResp{OK: false, Err: fmt.Sprintf("missing append file %s", appendEntry.AppendFile)}
		}
		completeFile = append(completeFile, appendData...)
	}

	// 4. Write reconstructed file
	err = mh.localStore.WriteFile(req.FileID, completeFile)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("RECONSTRUCT_ERROR", fmt.Sprintf("Failed to write reconstructed file %s: %v", req.FileID, err))
		}
		return ReconstructFileResp{OK: false, Err: err.Error()}
	}

	// 5. Clean up append files
	for _, appendEntry := range localMeta.Appends {
		err := mh.localStore.DeleteAppendFile(appendEntry.AppendFile)
		if err != nil {
			if mh.logger != nil {
				mh.logger.Log("RECONSTRUCT_CLEANUP_ERROR", fmt.Sprintf("Failed to delete append file %s: %v", appendEntry.AppendFile, err))
			}
			// Continue with cleanup even if some files fail to delete
		}
	}

	// Calculate reconstruction time
	duration := time.Since(startTime)

	if mh.logger != nil {
		mh.logger.Log("RECONSTRUCT_SUCCESS", fmt.Sprintf("Successfully reconstructed file %s (%d bytes, %d appends processed)",
			req.FileID, len(completeFile), len(localMeta.Appends)))
		mh.logger.Log("RECONSTRUCT_DURATION", fmt.Sprintf("Replica reconstruction time for '%s': %d μs (%d appends)",
			req.FileID, duration.Microseconds(), len(localMeta.Appends)))
	}

	// Write metrics to file
	mh.writeMergeMetrics(req.FileID, duration.Microseconds(), len(localMeta.Appends), len(completeFile))

	// Print terminal message: Operation completed
	fmt.Printf("[%s] [REPLICA] Successfully reconstructed '%s' (%d bytes, %d appends processed) in %d μs (%.3f ms)\n",
		time.Now().Format("15:04:05.000"), req.FileID, len(completeFile), len(localMeta.Appends),
		duration.Microseconds(), float64(duration.Microseconds())/1000.0)

	return ReconstructFileResp{OK: true}
}

// HandleTransferAck processes TRANSFER_ACK request
func (mh *MergeHandler) HandleTransferAck(req TransferAckReq) TransferAckResp {
	if mh.logger != nil {
		if req.Success {
			mh.logger.Log("TCP_TRANSFER_ACK_SUCCESS", fmt.Sprintf("Received TRANSFER_ACK success for file %s", req.AppendFile))
		} else {
			mh.logger.Log("TCP_TRANSFER_ACK_FAILURE", fmt.Sprintf("Received TRANSFER_ACK failure for file %s: %s", req.AppendFile, req.Err))
		}
	}

	// Simply acknowledge the ACK
	return TransferAckResp{OK: true}
}

// writeMergeMetrics writes merge reconstruction metrics to file
func (mh *MergeHandler) writeMergeMetrics(filename string, durationUs int64, numAppends int, finalSize int) {
	// Create metrics directory if it doesn't exist
	metricsDir := "metrics"
	err := os.MkdirAll(metricsDir, 0755)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("MERGE_METRICS_ERROR", fmt.Sprintf("Failed to create metrics directory: %v", err))
		}
		return
	}

	// Create metrics filename with timestamp
	timestamp := time.Now().Format("20060102_150405")
	metricsFilename := fmt.Sprintf("%s/merge_replica_%s_%s.txt", metricsDir, filename, timestamp)

	// Calculate milliseconds as floating point for readability
	durationMs := float64(durationUs) / 1000.0

	// Format metrics content
	content := fmt.Sprintf(`Merge Replica Processing Metrics
=================================
Filename: %s
Timestamp: %s

Reconstruction Time: %d μs (%.3f ms)
Number of Appends Processed: %d
Total File Size After Merge: %d bytes
`,
		filename,
		time.Now().Format("2006-01-02 15:04:05"),
		durationUs,
		durationMs,
		numAppends,
		finalSize)

	// Write to file
	err = os.WriteFile(metricsFilename, []byte(content), 0644)
	if err != nil {
		if mh.logger != nil {
			mh.logger.Log("MERGE_METRICS_ERROR", fmt.Sprintf("Failed to write metrics file: %v", err))
		}
		return
	}

	if mh.logger != nil {
		mh.logger.Log("MERGE_METRICS_WRITTEN", fmt.Sprintf("Wrote merge metrics to %s", metricsFilename))
	}
}

// ============================================================================
// BACKGROUND MERGE SERVICE
// ============================================================================

// BackgroundMergeService manages periodic automatic merging of files
type BackgroundMergeService struct {
	mergeCoordinator *MergeCoordinator
	localStore       LocalStore
	routingManager   *routing.RoutingManager
	logger           *logger.Logger
	selfNodeID       routing.NodeID

	// Configuration
	mergeInterval      time.Duration // How often to scan for files to merge
	mergeTimeThreshold time.Duration // Minimum time since last append before merge

	// State management
	isRunning bool
	stopChan  chan struct{}
	ticker    *time.Ticker
}

// NewBackgroundMergeService creates a new background merge service
func NewBackgroundMergeService(
	mergeCoordinator *MergeCoordinator,
	localStore LocalStore,
	routingManager *routing.RoutingManager,
	logger *logger.Logger,
	selfNodeID routing.NodeID,
	mergeInterval time.Duration,
	mergeTimeThreshold time.Duration,
) *BackgroundMergeService {
	return &BackgroundMergeService{
		mergeCoordinator:   mergeCoordinator,
		localStore:         localStore,
		routingManager:     routingManager,
		logger:             logger,
		selfNodeID:         selfNodeID,
		mergeInterval:      mergeInterval,
		mergeTimeThreshold: mergeTimeThreshold,
		isRunning:          false,
		stopChan:           make(chan struct{}),
	}
}

// Start starts the background merge service
func (bms *BackgroundMergeService) Start() {
	if bms.isRunning {
		return
	}

	bms.isRunning = true
	bms.ticker = time.NewTicker(bms.mergeInterval)

	if bms.logger != nil {
		bms.logger.Log("BACKGROUND_MERGE_STARTED",
			fmt.Sprintf("Background merge service started (interval: %v, time_threshold: %v)",
				bms.mergeInterval, bms.mergeTimeThreshold))
	}

	go bms.run()
}

// run is the main event loop for background merge
func (bms *BackgroundMergeService) run() {
	for {
		select {
		case <-bms.ticker.C:
			// Periodic tick - scan and merge eligible files
			bms.scanAndMergeLocalFiles()

		case <-bms.stopChan:
			// Stop signal received
			bms.ticker.Stop()
			bms.isRunning = false
			if bms.logger != nil {
				bms.logger.Log("BACKGROUND_MERGE_STOPPED", "Background merge service stopped")
			}
			return
		}
	}
}

// scanAndMergeLocalFiles scans all local files and triggers merge for eligible ones
func (bms *BackgroundMergeService) scanAndMergeLocalFiles() {
	if bms.logger != nil {
		bms.logger.Log("AUTO_MERGE_SCAN_START", "Starting automatic merge scan of local files")
	}

	// Phase 1: Discovery - get all local files
	localFiles := bms.localStore.ListFiles()

	if len(localFiles) == 0 {
		if bms.logger != nil {
			bms.logger.Log("AUTO_MERGE_SCAN_COMPLETE", "No local files found")
		}
		return
	}

	// Counters for summary
	totalFiles := len(localFiles)
	mergedCount := 0
	skippedNotPrimary := 0
	skippedNoAppends := 0
	skippedTooRecent := 0
	errorCount := 0

	// Phase 2: Filter and Merge (per file)
	for _, fileID := range localFiles {
		// 2a. Check if this node is the PRIMARY replica for this file
		replicaIDs, _ := bms.routingManager.GetReplicas(fileID)
		if len(replicaIDs) == 0 || replicaIDs[0] != bms.selfNodeID {
			// Not primary replica, skip
			skippedNotPrimary++
			continue
		}

		// 2b. Check merge eligibility by reading metadata
		meta, err := bms.localStore.ReadMeta(fileID)
		if err != nil {
			// Failed to read metadata, skip with error
			if bms.logger != nil {
				bms.logger.Log("AUTO_MERGE_ERROR",
					fmt.Sprintf("Failed to read metadata for %s: %v", fileID, err))
			}
			errorCount++
			continue
		}

		// Check if file has pending appends
		if len(meta.Appends) == 0 {
			// No pending appends, skip
			skippedNoAppends++
			continue
		}

		// Check time since last append
		timeSinceLastAppend := time.Since(time.Unix(meta.LastUpdateTS, 0))
		if timeSinceLastAppend < bms.mergeTimeThreshold {
			// Too recent, wait for threshold
			skippedTooRecent++
			continue
		}

		// 2c. File is eligible for merge - trigger merge (non-blocking)
		if bms.logger != nil {
			bms.logger.Log("AUTO_MERGE_TRIGGER",
				fmt.Sprintf("Triggering automatic merge for '%s' (appends: %d, time_since_last: %v)",
					fileID, len(meta.Appends), timeSinceLastAppend))
		}

		// Execute merge
		err = bms.mergeCoordinator.MergeFile(fileID)
		if err != nil {
			// Merge failed, log error and continue with other files
			if bms.logger != nil {
				bms.logger.Log("AUTO_MERGE_FAILED",
					fmt.Sprintf("Automatic merge failed for '%s': %v", fileID, err))
			}
			errorCount++
		} else {
			// Merge succeeded
			if bms.logger != nil {
				bms.logger.Log("AUTO_MERGE_SUCCESS",
					fmt.Sprintf("Automatic merge completed successfully for '%s'", fileID))
			}
			mergedCount++
		}
	}

	// Phase 3: Summary
	if bms.logger != nil {
		bms.logger.Log("AUTO_MERGE_SCAN_COMPLETE",
			fmt.Sprintf("Scan complete: total=%d, merged=%d, skipped_not_primary=%d, skipped_no_appends=%d, skipped_too_recent=%d, errors=%d",
				totalFiles, mergedCount, skippedNotPrimary, skippedNoAppends, skippedTooRecent, errorCount))
	}
}

// Stop stops the background merge service
func (bms *BackgroundMergeService) Stop() {
	if !bms.isRunning {
		return
	}

	if bms.logger != nil {
		bms.logger.Log("BACKGROUND_MERGE_STOPPING", "Stopping background merge service")
	}

	select {
	case <-bms.stopChan:
		// Already stopped
	default:
		close(bms.stopChan)
	}
}
