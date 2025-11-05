package filesystem

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/routing"
)

// MultiAppendCoordinator handles triggering concurrent appends from multiple VMs
type MultiAppendCoordinator struct {
	rpcClient *RPCClient
	logger    *logger.Logger
}

// NewMultiAppendCoordinator creates a new MultiAppendCoordinator
func NewMultiAppendCoordinator(rpcClient *RPCClient, logger *logger.Logger) *MultiAppendCoordinator {
	return &MultiAppendCoordinator{
		rpcClient: rpcClient,
		logger:    logger,
	}
}

// MultiAppend triggers concurrent appends from multiple VMs to the same HyDFS file
// This is a fire-and-forget operation - it sends triggers and returns immediately
func (mac *MultiAppendCoordinator) MultiAppend(
	hydfsFilename string,
	vmAddresses []string,
	localFilenames []string) error {

	// 1. Validate inputs
	if len(vmAddresses) != len(localFilenames) {
		return fmt.Errorf("VM count (%d) must match file count (%d)",
			len(vmAddresses), len(localFilenames))
	}

	if len(vmAddresses) == 0 {
		return fmt.Errorf("no VMs specified")
	}

	if mac.logger != nil {
		mac.logger.Log("MULTIAPPEND_START", fmt.Sprintf(
			"Triggering concurrent appends from %d VMs to '%s'",
			len(vmAddresses), hydfsFilename))
	}

	// 2. Print terminal message: List VMs being triggered
	triggerStartTime := time.Now()
	fmt.Printf("\n[%s] === Triggering Concurrent Appends ===\n", triggerStartTime.Format("15:04:05.000"))
	fmt.Printf("Target HyDFS file: '%s'\n", hydfsFilename)
	for i, vmAddr := range vmAddresses {
		fmt.Printf("  %d. VM: %-25s  LocalFile: %s\n",
			i+1, vmAddr, localFilenames[i])
	}
	fmt.Printf("Total: %d VMs triggered for concurrent appends\n", len(vmAddresses))
	fmt.Println("Note: Each VM will show its replication details separately")
	fmt.Println()

	// 3. Launch concurrent append triggers (fire-and-forget)
	var wg sync.WaitGroup
	for i := range vmAddresses {
		wg.Add(1)
		// Launch each trigger in a goroutine for true concurrency
		go func(vmAddr, localFile string) {
			defer wg.Done()
			mac.triggerRemoteAppend(vmAddr, hydfsFilename, localFile)
		}(vmAddresses[i], localFilenames[i])
	}

	// Wait for all triggers to be sent (not for appends to complete)
	wg.Wait()

	// 4. Print completion summary
	triggerEndTime := time.Now()
	fmt.Printf("[%s] === All Triggers Sent ===\n", triggerEndTime.Format("15:04:05.000"))
	fmt.Printf("All %d triggers sent in %v. Appends are executing asynchronously on target VMs.\n\n",
		len(vmAddresses), triggerEndTime.Sub(triggerStartTime))

	if mac.logger != nil {
		mac.logger.Log("MULTIAPPEND_TRIGGERED", fmt.Sprintf(
			"Triggered %d concurrent appends", len(vmAddresses)))
	}

	return nil
}

// triggerRemoteAppend sends a TRIGGER_APPEND RPC to a specific VM
func (mac *MultiAppendCoordinator) triggerRemoteAppend(
	vmAddress string,
	hydfsFilename string,
	localFilename string) {

	sendTime := time.Now()
	fmt.Printf("[%s] Sending trigger to VM %s for file %s\n",
		sendTime.Format("15:04:05.000"), vmAddress, localFilename)

	// Parse VM address (format: "IP:Port" or "IP")
	ip, port, err := mac.parseVMAddress(vmAddress)
	if err != nil {
		if mac.logger != nil {
			mac.logger.Log("MULTIAPPEND_PARSE_ERROR",
				fmt.Sprintf("Failed to parse VM address %s: %v", vmAddress, err))
		}
		return
	}

	// Create endpoint
	endpoint := routing.Endpoint{
		IP:     ip,
		Port:   uint16(port),
		NodeID: 0, // Not used for direct addressing
	}

	// Send TRIGGER_APPEND RPC
	req := TriggerAppendReq{
		MessageType:   "TRIGGER_APPEND",
		LocalFilename: localFilename,
		HyDFSFilename: hydfsFilename,
	}

	resp := mac.rpcClient.SendTriggerAppendRPC(endpoint, req)

	if resp.OK {
		if mac.logger != nil {
			mac.logger.Log("MULTIAPPEND_TRIGGER_SUCCESS",
				fmt.Sprintf("Triggered append on %s:%d (%s -> %s)",
					ip, port, localFilename, hydfsFilename))
		}
	} else {
		if mac.logger != nil {
			mac.logger.Log("MULTIAPPEND_TRIGGER_FAILED",
				fmt.Sprintf("Failed to trigger append on %s:%d: %s",
					ip, port, resp.Err))
		}
	}
}

// parseVMAddress parses VM address in format "IP:Port" or "IP"
func (mac *MultiAppendCoordinator) parseVMAddress(vmAddress string) (string, int, error) {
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
		return parts[0], port, nil
	}

	return "", 0, fmt.Errorf("invalid format (expected IP:Port or IP)")
}

// MultiAppendHandler handles incoming TRIGGER_APPEND requests
// This handler reuses the existing AppendFile logic
type MultiAppendHandler struct {
	fileSystem *FileSystem
	logger     *logger.Logger
}

// NewMultiAppendHandler creates a new MultiAppendHandler
func NewMultiAppendHandler(fileSystem *FileSystem, logger *logger.Logger) *MultiAppendHandler {
	return &MultiAppendHandler{
		fileSystem: fileSystem,
		logger:     logger,
	}
}

// HandleTriggerAppend processes TRIGGER_APPEND request by calling existing AppendFile
func (mah *MultiAppendHandler) HandleTriggerAppend(req TriggerAppendReq) TriggerAppendResp {
	startTime := time.Now()

	// Print terminal message: Request received
	fmt.Printf("[%s] [TARGET VM] ▶ TRIGGER_APPEND received: '%s' -> '%s'\n",
		startTime.Format("15:04:05.000"), req.LocalFilename, req.HyDFSFilename)

	if mah.logger != nil {
		mah.logger.Log("TRIGGER_APPEND_RECEIVED",
			fmt.Sprintf("Received trigger to append '%s' -> '%s'",
				req.LocalFilename, req.HyDFSFilename))
	}

	// Read local file from this VM's filesystem
	data, err := os.ReadFile(req.LocalFilename)
	if err != nil {
		if mah.logger != nil {
			mah.logger.Log("TRIGGER_APPEND_READ_ERROR",
				fmt.Sprintf("Failed to read local file %s: %v",
					req.LocalFilename, err))
		}
		return TriggerAppendResp{OK: false, Err: err.Error()}
	}

	// Execute append using existing AppendFile method
	// This VM becomes the coordinator for this append operation
	err = mah.fileSystem.AppendFile(req.HyDFSFilename, data)
	if err != nil {
		if mah.logger != nil {
			mah.logger.Log("TRIGGER_APPEND_FAILED",
				fmt.Sprintf("Failed to append %s -> %s: %v",
					req.LocalFilename, req.HyDFSFilename, err))
		}
		return TriggerAppendResp{OK: false, Err: err.Error()}
	}

	if mah.logger != nil {
		mah.logger.Log("TRIGGER_APPEND_SUCCESS",
			fmt.Sprintf("Successfully appended %s (%d bytes) -> %s",
				req.LocalFilename, len(data), req.HyDFSFilename))
	}

	// Print terminal message: Operation completed with timing
	endTime := time.Now()
	duration := endTime.Sub(startTime)
	fmt.Printf("[%s] [TARGET VM] ■ TRIGGER_APPEND completed: '%s' (%d bytes) -> '%s' (took %v)\n",
		endTime.Format("15:04:05.000"), req.LocalFilename, len(data), req.HyDFSFilename, duration)

	return TriggerAppendResp{OK: true}
}
