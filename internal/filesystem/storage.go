package filesystem

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"hydfs/internal/logger"
	"hydfs/internal/membership"
)

// LocalStore interface for file operations
type LocalStore interface {
	WriteFile(fileID string, data []byte) error
	ReadFile(fileID string) ([]byte, error)
	FileExists(fileID string) bool
	DeleteFile(fileID string) error

	WriteMeta(fileID string, meta FileMeta) error
	ReadMeta(fileID string) (FileMeta, error)
	MetaExists(fileID string) bool

	ListFiles() []string
	GetStoragePath() string
}

// DiskStore implements LocalStore using local filesystem
type DiskStore struct {
	baseDir string
	logger  *logger.Logger
}

// NewDiskStore creates a new disk-based store
func NewDiskStore(baseDir string, nodeIDStr string, logger *logger.Logger) *DiskStore {
	// Parse node ID to get IP:Port
	ip, port, _, err := membership.ParseNodeIDString(nodeIDStr)
	if err != nil {
		// Fallback to using the full node ID string
		nodeDir := strings.ReplaceAll(nodeIDStr, ":", "_")
		baseDir = filepath.Join(baseDir, nodeDir)
	} else {
		// Use IP:Port format
		nodeDir := fmt.Sprintf("%s_%d", ip, port)
		baseDir = filepath.Join(baseDir, nodeDir)
	}

	// Create directory if it doesn't exist
	os.MkdirAll(baseDir, 0755)

	if logger != nil {
		logger.Log("STORAGE_INIT", fmt.Sprintf("Initialized storage directory: %s", baseDir))
	}

	return &DiskStore{
		baseDir: baseDir,
		logger:  logger,
	}
}

// WriteFile writes file data to disk
func (ds *DiskStore) WriteFile(fileID string, data []byte) error {
	filePath := filepath.Join(ds.baseDir, fileID+".data")

	err := os.WriteFile(filePath, data, 0644)
	if err != nil {
		return fmt.Errorf("failed to write file %s: %w", fileID, err)
	}

	if ds.logger != nil {
		ds.logger.Log("STORAGE_WRITE_FILE", fmt.Sprintf("Written file %s (%d bytes) to %s", fileID, len(data), filePath))
	}

	return nil
}

// ReadFile reads file data from disk
func (ds *DiskStore) ReadFile(fileID string) ([]byte, error) {
	filePath := filepath.Join(ds.baseDir, fileID+".data")

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read file %s: %w", fileID, err)
	}

	return data, nil
}

// FileExists checks if file exists
func (ds *DiskStore) FileExists(fileID string) bool {
	filePath := filepath.Join(ds.baseDir, fileID+".data")
	_, err := os.Stat(filePath)
	return err == nil
}

// WriteMeta writes metadata to disk
func (ds *DiskStore) WriteMeta(fileID string, meta FileMeta) error {
	metaPath := filepath.Join(ds.baseDir, fileID+".meta")

	data, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("failed to marshal metadata: %w", err)
	}

	err = os.WriteFile(metaPath, data, 0644)
	if err != nil {
		return fmt.Errorf("failed to write metadata %s: %w", fileID, err)
	}

	if ds.logger != nil {
		ds.logger.Log("STORAGE_WRITE_META", fmt.Sprintf("Written metadata for %s to %s", fileID, metaPath))
	}

	return nil
}

// ReadMeta reads metadata from disk
func (ds *DiskStore) ReadMeta(fileID string) (FileMeta, error) {
	metaPath := filepath.Join(ds.baseDir, fileID+".meta")

	data, err := os.ReadFile(metaPath)
	if err != nil {
		return FileMeta{}, fmt.Errorf("failed to read metadata %s: %w", fileID, err)
	}

	var meta FileMeta
	err = json.Unmarshal(data, &meta)
	if err != nil {
		return FileMeta{}, fmt.Errorf("failed to unmarshal metadata: %w", err)
	}

	return meta, nil
}

// MetaExists checks if metadata exists
func (ds *DiskStore) MetaExists(fileID string) bool {
	metaPath := filepath.Join(ds.baseDir, fileID+".meta")
	_, err := os.Stat(metaPath)
	return err == nil
}

// DeleteFile deletes file and metadata
func (ds *DiskStore) DeleteFile(fileID string) error {
	filePath := filepath.Join(ds.baseDir, fileID+".data")
	metaPath := filepath.Join(ds.baseDir, fileID+".meta")

	os.Remove(filePath)
	os.Remove(metaPath)

	if ds.logger != nil {
		ds.logger.Log("STORAGE_DELETE_FILE", fmt.Sprintf("Deleted file %s from %s", fileID, ds.baseDir))
	}

	return nil
}

// ListFiles returns all file IDs
func (ds *DiskStore) ListFiles() []string {
	files, err := filepath.Glob(filepath.Join(ds.baseDir, "*.data"))
	if err != nil {
		return []string{}
	}

	var fileIDs []string
	for _, file := range files {
		base := filepath.Base(file)
		fileID := base[:len(base)-5] // Remove ".data" extension
		fileIDs = append(fileIDs, fileID)
	}

	return fileIDs
}

// GetStoragePath returns the storage directory path
func (ds *DiskStore) GetStoragePath() string {
	return ds.baseDir
}
