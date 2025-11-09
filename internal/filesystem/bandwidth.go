package filesystem

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	"hydfs/internal/routing"
)

// BandwidthTracker tracks bandwidth usage during re-replication events
type BandwidthTracker struct {
	mu sync.Mutex

	// Sent bytes
	ReplicateSent int64 // REPLICATE_FILE sent
	GetCheckSent  int64 // GET_FILE existence check sent

	// Received bytes
	ReplicateReceived int64 // REPLICATE_FILE received

	// Timing
	StartTime  time.Time
	EndTime    time.Time
	IsTracking bool
}

// NewBandwidthTracker creates a new bandwidth tracker
func NewBandwidthTracker() *BandwidthTracker {
	return &BandwidthTracker{}
}

// StartTracking resets counters and starts tracking
func (bt *BandwidthTracker) StartTracking() {
	bt.mu.Lock()
	defer bt.mu.Unlock()

	bt.ReplicateSent = 0
	bt.GetCheckSent = 0
	bt.ReplicateReceived = 0
	bt.StartTime = time.Now()
	bt.IsTracking = true
}

// StopTracking marks the end time
func (bt *BandwidthTracker) StopTracking() {
	bt.mu.Lock()
	defer bt.mu.Unlock()

	bt.EndTime = time.Now()
	bt.IsTracking = false
}

// RecordReplicateSent records bytes sent in REPLICATE_FILE RPC
func (bt *BandwidthTracker) RecordReplicateSent(baseFileSize int, appendFilesSize int, meta FileMeta) {
	bt.mu.Lock()
	defer bt.mu.Unlock()

	if !bt.IsTracking {
		return
	}

	// Count base file + all append files + metadata JSON
	metaBytes, _ := json.Marshal(meta)
	total := int64(baseFileSize + appendFilesSize + len(metaBytes))
	bt.ReplicateSent += total
}

// RecordReplicateReceived records bytes received in HandleReplicateFile
func (bt *BandwidthTracker) RecordReplicateReceived(baseFileSize int, appendFilesSize int, meta FileMeta) {
	bt.mu.Lock()
	defer bt.mu.Unlock()

	if !bt.IsTracking {
		return
	}

	metaBytes, _ := json.Marshal(meta)
	total := int64(baseFileSize + appendFilesSize + len(metaBytes))
	bt.ReplicateReceived += total
}

// RecordGetCheckSent records bytes sent in GET_FILE for existence checks
func (bt *BandwidthTracker) RecordGetCheckSent(fileIDLength int) {
	bt.mu.Lock()
	defer bt.mu.Unlock()

	if !bt.IsTracking {
		return
	}

	// Small overhead: JSON request with fileID
	bt.GetCheckSent += int64(fileIDLength + 50) // ~50 bytes JSON overhead
}

// GetStats returns current statistics
func (bt *BandwidthTracker) GetStats() (sent, received int64, duration time.Duration) {
	bt.mu.Lock()
	defer bt.mu.Unlock()

	totalSent := bt.ReplicateSent + bt.GetCheckSent
	totalReceived := bt.ReplicateReceived

	if bt.EndTime.IsZero() {
		duration = time.Since(bt.StartTime)
	} else {
		duration = bt.EndTime.Sub(bt.StartTime)
	}

	return totalSent, totalReceived, duration
}

// WriteMetricsToFile writes bandwidth metrics to a file
func (bt *BandwidthTracker) WriteMetricsToFile(nodeID routing.NodeID) error {
	// Create metrics directory if not exists
	metricsDir := "metrics"
	os.MkdirAll(metricsDir, 0755)

	// File format: metrics/bandwidth_<nodeID>_<timestamp>.txt
	timestamp := time.Now().Format("20060102_150405")
	filename := fmt.Sprintf("%s/bandwidth_%d_%s.txt", metricsDir, nodeID, timestamp)

	// Get stats
	sent, received, duration := bt.GetStats()

	// Format content
	content := fmt.Sprintf("Node ID: %d\n", nodeID)
	content += fmt.Sprintf("Re-replication Time: %s\n", duration)
	content += fmt.Sprintf("Bytes Sent: %d (%.2f MB)\n", sent, float64(sent)/1024/1024)
	content += fmt.Sprintf("Bytes Received: %d (%.2f MB)\n", received, float64(received)/1024/1024)
	content += fmt.Sprintf("Total Bandwidth: %d (%.2f MB)\n", sent+received, float64(sent+received)/1024/1024)
	content += fmt.Sprintf("Timestamp: %s\n", time.Now().Format(time.RFC3339))

	// Write to file
	err := os.WriteFile(filename, []byte(content), 0644)
	if err != nil {
		return fmt.Errorf("failed to write metrics file: %w", err)
	}

	// Also print to terminal for immediate visibility
	fmt.Printf("\n=== Re-replication Metrics (Node %d) ===\n", nodeID)
	fmt.Printf("Duration: %s\n", duration)
	fmt.Printf("Sent: %d bytes (%.2f MB)\n", sent, float64(sent)/1024/1024)
	fmt.Printf("Received: %d bytes (%.2f MB)\n", received, float64(received)/1024/1024)
	fmt.Printf("Total: %d bytes (%.2f MB)\n", sent+received, float64(sent+received)/1024/1024)
	fmt.Printf("Metrics file: %s\n\n", filename)

	return nil
}
