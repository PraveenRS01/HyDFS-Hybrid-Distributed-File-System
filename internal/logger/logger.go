/* Logger Utility for logging events to a file */
package logger

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Logger struct {
	nodeID    string
	filePath  string
	file      *os.File
	mu        sync.Mutex
	startTime time.Time
}

// Constructor for a new logger
func NewLogger(nodeID string) (*Logger, error) {
	logsDir := "logs"
	if err := os.MkdirAll(logsDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create logs directory: %w", err)
	}

	// Convert host:port:timestamp to safe filename format
	safeNodeID := strings.ReplaceAll(nodeID, ":", "_")
	timestamp := time.Now().Format("20060102_150405")
	filename := fmt.Sprintf("%s_%s.log", safeNodeID, timestamp)
	filePath := filepath.Join(logsDir, filename)

	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}

	logger := &Logger{
		nodeID:    nodeID,
		filePath:  filePath,
		file:      file,
		startTime: time.Now(),
	}

	logger.Log("STARTUP", fmt.Sprintf("Logger started for node %s", nodeID))

	return logger, nil
}

// Log logs an event with type and description
func (l *Logger) Log(eventType, description string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	elapsed := time.Since(l.startTime)

	timestamp := time.Now().Format("15:04:05.000")
	logLine := fmt.Sprintf("[%s] [%s] [%s] [%s] %s\n",
		timestamp, elapsed.Truncate(time.Millisecond), l.nodeID, eventType, description)

	if _, err := l.file.WriteString(logLine); err != nil {
		fmt.Printf("Failed to write to log file: %v\n", err)
	}

	// Print critical events to stdout
	if l.shouldPrintToStdout(eventType) {
		fmt.Print(logLine)
	}
}

// Logf logs an event with formatted description
func (l *Logger) Logf(eventType, format string, args ...interface{}) {
	l.Log(eventType, fmt.Sprintf(format, args...))
}

// LogStdout logs and always prints to stdout
func (l *Logger) LogStdout(eventType, description string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	timestamp := time.Now().Format("15:04:05.000")
	elapsed := time.Since(l.startTime).Truncate(time.Millisecond)
	logLine := fmt.Sprintf("[%s] [%s] [%s] [%s] %s\n",
		timestamp, elapsed, l.nodeID, eventType, description)

	if _, err := l.file.WriteString(logLine); err != nil {
		fmt.Printf("Failed to write to log file: %v\n", err)
	}

	fmt.Print(logLine)
}

// shouldPrintToStdout determines if an event should be printed to stdout
func (l *Logger) shouldPrintToStdout(eventType string) bool {
	criticalEvents := []string{
		"FAILURE_SUSPECTED",
		"FAILURE_DETECTED",
		"FAILURE_REMOTE",
		"MERGE_SUSPECT_OVERRIDE",
		"JOIN_REQUEST_RECEIVED",
		"JOIN_RESPONSE_SENT",
		"LEAVE_REQUEST_RECEIVED",
		"STARTUP",
		"SHUTDOWN",
	}

	for _, event := range criticalEvents {
		if eventType == event {
			return true
		}
	}
	return false
}

// Close closes the logger
func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.file != nil {
		l.Log("SHUTDOWN", "Logger shutting down")
		return l.file.Close()
	}
	return nil
}

// GetFilePath returns the log file path
func (l *Logger) GetFilePath() string {
	return l.filePath
}

// GetNodeID returns the node ID
func (l *Logger) GetNodeID() string {
	return l.nodeID
}
