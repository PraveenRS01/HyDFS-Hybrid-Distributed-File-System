package filesystem

import (
	"encoding/json"
	"fmt"
	"net"

	"hydfs/internal/logger"
	"hydfs/internal/network"
)

// FileSystemHandler handles all filesystem-related messages
type FileSystemHandler struct {
	createHandler *CreateHandler
	localStore    LocalStore
	// TODO: Add other handlers (get, append, merge)
	logger *logger.Logger
}

// NewFileSystemHandler creates a new filesystem handler
func NewFileSystemHandler(createHandler *CreateHandler, localStore LocalStore, logger *logger.Logger) *FileSystemHandler {
	return &FileSystemHandler{
		createHandler: createHandler,
		localStore:    localStore,
		logger:        logger,
	}
}

// HandleMessage processes incoming filesystem messages
func (h *FileSystemHandler) HandleMessage(msg *network.Message, addr *net.UDPAddr) error {
	if h.logger != nil {
		h.logger.Log("FILESYSTEM_MESSAGE_RECEIVED", fmt.Sprintf("Received %s from %s", msg.Type, addr.String()))
	}

	switch msg.Type {
	case "create_file":
		return h.handleCreateFile(msg, addr)
	case "read_file":
		return h.handleReadFile(msg, addr)
	case "read_meta":
		return h.handleReadMeta(msg, addr)
	case "write_meta":
		return h.handleWriteMeta(msg, addr)
	default:
		if h.logger != nil {
			h.logger.Log("FILESYSTEM_UNKNOWN_MESSAGE", fmt.Sprintf("Unknown message type: %s", msg.Type))
		}
		return nil
	}
}

// handleCreateFile processes CREATE_FILE messages
func (h *FileSystemHandler) handleCreateFile(msg *network.Message, addr *net.UDPAddr) error {
	// Parse request
	fileID, ok := msg.Data["file_id"].(string)
	if !ok {
		return fmt.Errorf("invalid file_id in create_file message")
	}

	dataBytes, ok := msg.Data["data"].([]byte)
	if !ok {
		return fmt.Errorf("invalid data in create_file message")
	}

	req := CreateFileReq{
		FileID: fileID,
		Data:   dataBytes,
	}

	// Handle the request
	resp := h.createHandler.HandleCreateFile(req)

	// Send response (TODO: Implement proper response sending)
	if h.logger != nil {
		h.logger.Log("FILESYSTEM_CREATE_RESPONSE", fmt.Sprintf("CREATE_FILE response: OK=%t, Err=%s", resp.OK, resp.Err))
	}

	return nil
}

// handleReadFile processes READ_FILE messages
func (h *FileSystemHandler) handleReadFile(msg *network.Message, addr *net.UDPAddr) error {
	// Parse request
	fileID, ok := msg.Data["file_id"].(string)
	if !ok {
		return fmt.Errorf("invalid file_id in read_file message")
	}

	req := ReadFileReq{
		FileID: fileID,
	}

	// Handle the request
	resp := h.handleReadFileRequest(req)

	// Send response (TODO: Implement proper response sending)
	if h.logger != nil {
		h.logger.Log("FILESYSTEM_READ_RESPONSE", fmt.Sprintf("READ_FILE response: OK=%t, Err=%s", resp.OK, resp.Err))
	}

	return nil
}

// handleReadFileRequest processes READ_FILE request
func (h *FileSystemHandler) handleReadFileRequest(req ReadFileReq) ReadFileResp {
	// Check if file exists
	if !h.localStore.FileExists(req.FileID) {
		if h.logger != nil {
			h.logger.Log("READ_FILE_NOT_FOUND", fmt.Sprintf("File %s not found", req.FileID))
		}
		return ReadFileResp{OK: false, Err: "file not found"}
	}

	// Read file data
	data, err := h.localStore.ReadFile(req.FileID)
	if err != nil {
		if h.logger != nil {
			h.logger.Log("READ_FILE_ERROR", fmt.Sprintf("Failed to read file %s: %v", req.FileID, err))
		}
		return ReadFileResp{OK: false, Err: err.Error()}
	}

	if h.logger != nil {
		h.logger.Log("READ_FILE_SUCCESS", fmt.Sprintf("Read file %s (%d bytes)", req.FileID, len(data)))
	}

	return ReadFileResp{OK: true, Data: data}
}

// handleReadMeta processes READ_META messages
func (h *FileSystemHandler) handleReadMeta(msg *network.Message, addr *net.UDPAddr) error {
	// Parse request
	fileID, ok := msg.Data["file_id"].(string)
	if !ok {
		return fmt.Errorf("invalid file_id in read_meta message")
	}

	req := ReadMetaReq{
		FileID: fileID,
	}

	// TODO: Implement read meta handler
	if h.logger != nil {
		h.logger.Log("FILESYSTEM_READ_META", fmt.Sprintf("READ_META request for %s (not implemented)", req.FileID))
	}

	return nil
}

// handleWriteMeta processes WRITE_META messages
func (h *FileSystemHandler) handleWriteMeta(msg *network.Message, addr *net.UDPAddr) error {
	// Parse request
	fileID, ok := msg.Data["file_id"].(string)
	if !ok {
		return fmt.Errorf("invalid file_id in write_meta message")
	}

	metaData, ok := msg.Data["meta"].(map[string]interface{})
	if !ok {
		return fmt.Errorf("invalid meta in write_meta message")
	}

	// Convert map to FileMeta struct
	metaBytes, err := json.Marshal(metaData)
	if err != nil {
		return fmt.Errorf("failed to marshal meta data: %w", err)
	}

	var meta FileMeta
	err = json.Unmarshal(metaBytes, &meta)
	if err != nil {
		return fmt.Errorf("failed to unmarshal meta data: %w", err)
	}

	req := WriteMetaReq{
		FileID: fileID,
		Meta:   meta,
	}

	// TODO: Implement write meta handler
	if h.logger != nil {
		h.logger.Log("FILESYSTEM_WRITE_META", fmt.Sprintf("WRITE_META request for %s (not implemented)", req.FileID))
	}

	return nil
}

// HandleTCPConnection processes incoming TCP connections
func (h *FileSystemHandler) HandleTCPConnection(conn net.Conn) {
	defer conn.Close()

	if h.logger != nil {
		h.logger.Log("TCP_CONNECTION_ACCEPTED", fmt.Sprintf("Accepted TCP connection from %s", conn.RemoteAddr()))
	}

	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	for {
		// Read request - try to decode as different message types
		var rawMessage map[string]interface{}
		err := decoder.Decode(&rawMessage)
		if err != nil {
			if h.logger != nil {
				h.logger.Log("TCP_DECODE_ERROR", fmt.Sprintf("Failed to decode TCP message: %v", err))
			}
			break
		}

		// Determine message type based on fields
		var resp interface{}

		if _, hasData := rawMessage["data"]; hasData {
			// This is a CREATE_FILE request
			var req CreateFileReq
			// Properly marshal rawMessage to JSON, then unmarshal to struct
			jsonBytes, err := json.Marshal(rawMessage)
			if err == nil {
				err = json.Unmarshal(jsonBytes, &req)
				if err == nil {
					if h.logger != nil {
						h.logger.Log("TCP_CREATE_REQUEST", fmt.Sprintf("Received CREATE_FILE request for %s (%d bytes)", req.FileID, len(req.Data)))
					}
					resp = h.createHandler.HandleCreateFile(req)
				}
			}
		} else if _, hasFileID := rawMessage["file_id"]; hasFileID {
			// This is a READ_FILE request
			var req ReadFileReq
			// Properly marshal rawMessage to JSON, then unmarshal to struct
			jsonBytes, err := json.Marshal(rawMessage)
			if err == nil {
				err = json.Unmarshal(jsonBytes, &req)
				if err == nil {
					if h.logger != nil {
						h.logger.Log("TCP_READ_REQUEST", fmt.Sprintf("Received READ_FILE request for %s", req.FileID))
					}
					resp = h.handleReadFileRequest(req)
				}
			}
		}

		if resp == nil {
			if h.logger != nil {
				h.logger.Log("TCP_UNKNOWN_REQUEST", fmt.Sprintf("Unknown request type: %v", rawMessage))
			}
			break
		}

		// Send response
		err = encoder.Encode(resp)
		if err != nil {
			if h.logger != nil {
				h.logger.Log("TCP_ENCODE_ERROR", fmt.Sprintf("Failed to encode TCP response: %v", err))
			}
			break
		}

		if h.logger != nil {
			h.logger.Log("TCP_RESPONSE_SENT", fmt.Sprintf("Sent TCP response: %T", resp))
		}

		// For now, handle one request per connection
		break
	}

	if h.logger != nil {
		h.logger.Log("TCP_CONNECTION_CLOSED", fmt.Sprintf("Closed TCP connection from %s", conn.RemoteAddr()))
	}
}
