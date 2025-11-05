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
	createHandler      *CreateHandler
	getHandler         *GetHandler
	appendHandler      *AppendHandler
	replicateHandler   *ReplicateHandler
	mergeHandler       *MergeHandler
	multiAppendHandler *MultiAppendHandler
	localStore         LocalStore
	logger             *logger.Logger
}

// NewFileSystemHandler creates a new filesystem handler
func NewFileSystemHandler(createHandler *CreateHandler, getHandler *GetHandler, appendHandler *AppendHandler, replicateHandler *ReplicateHandler, mergeHandler *MergeHandler, multiAppendHandler *MultiAppendHandler, localStore LocalStore, logger *logger.Logger) *FileSystemHandler {
	return &FileSystemHandler{
		createHandler:      createHandler,
		getHandler:         getHandler,
		appendHandler:      appendHandler,
		multiAppendHandler: multiAppendHandler,
		replicateHandler:   replicateHandler,
		mergeHandler:       mergeHandler,
		localStore:         localStore,
		logger:             logger,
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
	resp := h.getHandler.HandleReadFile(req)

	// Send response (TODO: Implement proper response sending)
	if h.logger != nil {
		h.logger.Log("FILESYSTEM_READ_RESPONSE", fmt.Sprintf("READ_FILE response: OK=%t, Err=%s", resp.OK, resp.Err))
	}

	return nil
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

		// DEBUG: Log all incoming message fields
		if h.logger != nil {
			h.logger.Log("TCP_DEBUG_MESSAGE", fmt.Sprintf("Received message with fields: %v", rawMessage))
		}

		// First check for message_type field (most specific)
		if messageType, hasMessageType := rawMessage["message_type"]; hasMessageType {
			if h.logger != nil {
				h.logger.Log("TCP_DEBUG_MESSAGE_TYPE", fmt.Sprintf("Message has message_type: %s", messageType.(string)))
			}
			switch messageType.(string) {
			case "READ_META":
				// READ_META request
				var req ReadMetaReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_READ_META_REQUEST", fmt.Sprintf("Received READ_META request for %s", req.FileID))
						}
						resp = h.getHandler.HandleReadMeta(req)
					}
				}
			case "MERGE_METADATA":
				// MERGE_METADATA request
				var req MergeMetadataReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_MERGE_METADATA_REQUEST", fmt.Sprintf("Received MERGE_METADATA request for file %s (%d appends)", req.FileID, len(req.Meta.Appends)))
						}
						resp = h.mergeHandler.HandleMergeMetadata(req)
					}
				}
			case "RECONSTRUCT_FILE":
				// RECONSTRUCT_FILE request
				var req ReconstructFileReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_RECONSTRUCT_FILE_REQUEST", fmt.Sprintf("Received RECONSTRUCT_FILE request for file %s", req.FileID))
						}
						resp = h.mergeHandler.HandleReconstructFile(req)
					}
				}
			case "RECEIVE_APPEND_FILE":
				// RECEIVE_APPEND_FILE request
				if h.logger != nil {
					h.logger.Log("TCP_DEBUG_RECEIVE_APPEND_FILE", fmt.Sprintf("Processing RECEIVE_APPEND_FILE case"))
				}
				var req ReceiveAppendFileReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_RECEIVE_APPEND_FILE_REQUEST", fmt.Sprintf("Received RECEIVE_APPEND_FILE request for %s (%d bytes)", req.AppendFile, len(req.Data)))
						}
						resp = h.handleReceiveAppendFile(req)
					} else {
						if h.logger != nil {
							h.logger.Log("TCP_DEBUG_RECEIVE_APPEND_FILE_ERROR", fmt.Sprintf("Failed to unmarshal RECEIVE_APPEND_FILE request: %v", err))
						}
					}
				} else {
					if h.logger != nil {
						h.logger.Log("TCP_DEBUG_RECEIVE_APPEND_FILE_ERROR", fmt.Sprintf("Failed to marshal RECEIVE_APPEND_FILE request: %v", err))
					}
				}
			case "SEND_APPEND_FILE_TO_REPLICA":
				// SEND_APPEND_FILE_TO_REPLICA request
				var req SendAppendFileToReplicaReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_SEND_APPEND_FILE_TO_REPLICA_REQUEST", fmt.Sprintf("Received SEND_APPEND_FILE_TO_REPLICA request for file %s to %s:%d", req.AppendFile, req.DestIP, req.DestPort))
						}
						resp = h.mergeHandler.HandleSendAppendFileToReplica(req)
					}
				}
			case "CHECK_APPEND_FILE_EXISTS":
				// CHECK_APPEND_FILE_EXISTS request
				var req CheckAppendFileExistsReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_CHECK_APPEND_FILE_EXISTS_REQUEST", fmt.Sprintf("Received CHECK_APPEND_FILE_EXISTS request for file %s", req.AppendFile))
						}
						resp = h.mergeHandler.HandleCheckAppendFileExists(req)
					}
				}
			case "TRIGGER_APPEND":
				// TRIGGER_APPEND request (for multiappend)
				var req TriggerAppendReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_TRIGGER_APPEND_REQUEST", fmt.Sprintf("Received TRIGGER_APPEND request: %s -> %s", req.LocalFilename, req.HyDFSFilename))
						}
						resp = h.multiAppendHandler.HandleTriggerAppend(req)
					}
				}
			}
		} else if _, hasBaseFile := rawMessage["base_file"]; hasBaseFile {
			if h.logger != nil {
				h.logger.Log("TCP_DEBUG_ROUTING", fmt.Sprintf("Message routed to base_file handler (no message_type)"))
			}
			if _, hasAppendFiles := rawMessage["append_files"]; hasAppendFiles {
				if _, hasMeta := rawMessage["meta"]; hasMeta {
					// REPLICATE_FILE request
					var req ReplicateFileReq
					jsonBytes, err := json.Marshal(rawMessage)
					if err == nil {
						err = json.Unmarshal(jsonBytes, &req)
						if err == nil {
							if h.logger != nil {
								h.logger.Log("TCP_REPLICATE_REQUEST", fmt.Sprintf("Received REPLICATE_FILE request for %s (base=%d bytes, appends=%d files)",
									req.FileID, len(req.BaseFile), len(req.AppendFiles)))
							}
							resp = h.replicateHandler.HandleReplicateFile(req)
						}
					}
				}
			}
		} else if _, hasData := rawMessage["data"]; hasData {
			if h.logger != nil {
				h.logger.Log("TCP_DEBUG_ROUTING", fmt.Sprintf("Message routed to data handler (no message_type)"))
			}
			// Check if this is an APPEND_FILE request (has timestamp and append_filename)
			if _, hasTimestamp := rawMessage["timestamp"]; hasTimestamp {
				if _, hasAppendFilename := rawMessage["append_filename"]; hasAppendFilename {
					// APPEND_FILE request
					var req AppendFileReq
					jsonBytes, err := json.Marshal(rawMessage)
					if err == nil {
						err = json.Unmarshal(jsonBytes, &req)
						if err == nil {
							if h.logger != nil {
								h.logger.Log("TCP_APPEND_REQUEST", fmt.Sprintf("Received APPEND_FILE request for %s (%d bytes, timestamp=%d)", req.FileID, len(req.Data), req.Timestamp))
							}
							resp = h.appendHandler.HandleAppendFile(req)
						}
					}
				} else {
					// CREATE_FILE request
					if h.logger != nil {
						h.logger.Log("TCP_DEBUG_ROUTING", fmt.Sprintf("Message routed to CREATE_FILE handler (has data but no timestamp/append_filename)"))
					}
					var req CreateFileReq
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
				}
			} else {
				// CREATE_FILE request (legacy)
				var req CreateFileReq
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
			}
		} else if _, hasAppendFile := rawMessage["append_file"]; hasAppendFile {
			// New branch for merge operations
			if _, hasAppendData := rawMessage["append_data"]; hasAppendData {
				// TRANSFER_APPEND_FILE request
				var req TransferAppendFileReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_TRANSFER_APPEND_FILE_REQUEST", fmt.Sprintf("Received TRANSFER_APPEND_FILE request for %s (%d bytes)", req.AppendFile, len(req.AppendData)))
						}
						resp = h.mergeHandler.HandleTransferAppendFile(req)
					}
				}
			} else if _, hasDestIP := rawMessage["dest_ip"]; hasDestIP {
				// SEND_APPEND_FILE_TO_REPLICA request
				var req SendAppendFileToReplicaReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_SEND_APPEND_FILE_TO_REPLICA_REQUEST", fmt.Sprintf("Received SEND_APPEND_FILE_TO_REPLICA request for %s to %s:%d", req.AppendFile, req.DestIP, req.DestPort))
						}
						resp = h.mergeHandler.HandleSendAppendFileToReplica(req)
					}
				}
			} else if _, hasSuccess := rawMessage["success"]; hasSuccess {
				// TRANSFER_ACK request
				var req TransferAckReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_TRANSFER_ACK_REQUEST", fmt.Sprintf("Received TRANSFER_ACK request for %s (success=%t)", req.AppendFile, req.Success))
						}
						resp = h.mergeHandler.HandleTransferAck(req)
					}
				}
			} else {
				// CHECK_APPEND_FILE_EXISTS request
				var req CheckAppendFileExistsReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_CHECK_APPEND_FILE_EXISTS_REQUEST", fmt.Sprintf("Received CHECK_APPEND_FILE_EXISTS request for %s", req.AppendFile))
						}
						resp = h.mergeHandler.HandleCheckAppendFileExists(req)
					}
				}
			}
		} else if _, hasFileID := rawMessage["file_id"]; hasFileID {
			// Determine request type based on message structure
			messageType, hasMessageType := rawMessage["message_type"]

			if hasMessageType && messageType.(string) == "READ_META" {
				// READ_META request
				var req ReadMetaReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_READ_META_REQUEST", fmt.Sprintf("Received READ_META request for %s", req.FileID))
						}
						resp = h.getHandler.HandleReadMeta(req)
					}
				}
			} else if _, hasMeta := rawMessage["meta"]; hasMeta {
				// Check message type to distinguish WRITE_META from MERGE_METADATA
				messageType, hasMessageType := rawMessage["message_type"]

				if hasMessageType && messageType.(string) == "MERGE_METADATA" {
					// MERGE_METADATA request
					var req MergeMetadataReq
					jsonBytes, err := json.Marshal(rawMessage)
					if err == nil {
						err = json.Unmarshal(jsonBytes, &req)
						if err == nil {
							if h.logger != nil {
								h.logger.Log("TCP_MERGE_METADATA_REQUEST", fmt.Sprintf("Received MERGE_METADATA request for %s (%d appends)", req.FileID, len(req.Meta.Appends)))
							}
							resp = h.mergeHandler.HandleMergeMetadata(req)
						}
					}
				} else if hasMessageType && messageType.(string) == "RECONSTRUCT_FILE" {
					// RECONSTRUCT_FILE request
					var req ReconstructFileReq
					jsonBytes, err := json.Marshal(rawMessage)
					if err == nil {
						err = json.Unmarshal(jsonBytes, &req)
						if err == nil {
							if h.logger != nil {
								h.logger.Log("TCP_RECONSTRUCT_FILE_REQUEST", fmt.Sprintf("Received RECONSTRUCT_FILE request for %s", req.FileID))
							}
							resp = h.mergeHandler.HandleReconstructFile(req)
						}
					}
				} else {
					// WRITE_META request
					var req WriteMetaReq
					jsonBytes, err := json.Marshal(rawMessage)
					if err == nil {
						err = json.Unmarshal(jsonBytes, &req)
						if err == nil {
							if h.logger != nil {
								h.logger.Log("TCP_WRITE_META_REQUEST", fmt.Sprintf("Received WRITE_META request for %s", req.FileID))
							}
							resp = h.handleWriteMetaTCP(req)
						}
					}
				}
			} else if len(rawMessage) == 1 && rawMessage["file_id"] != nil {
				// GET_FILE request (new) - only has file_id field
				var req GetFileReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_GET_FILE_REQUEST", fmt.Sprintf("Received GET_FILE request for %s", req.FileID))
						}
						resp = h.getHandler.HandleGetFile(req)
					}
				}
			} else {
				// READ_FILE request (legacy)
				var req ReadFileReq
				jsonBytes, err := json.Marshal(rawMessage)
				if err == nil {
					err = json.Unmarshal(jsonBytes, &req)
					if err == nil {
						if h.logger != nil {
							h.logger.Log("TCP_READ_FILE_REQUEST", fmt.Sprintf("Received READ_FILE request for %s", req.FileID))
						}
						resp = h.getHandler.HandleReadFile(req)
					}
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

// handleWriteMetaTCP processes WRITE_META requests via TCP
func (h *FileSystemHandler) handleWriteMetaTCP(req WriteMetaReq) WriteMetaResp {
	// Write metadata to local store
	err := h.localStore.WriteMeta(req.FileID, req.Meta)
	if err != nil {
		if h.logger != nil {
			h.logger.Log("WRITE_META_ERROR", fmt.Sprintf("Failed to write metadata for %s: %v", req.FileID, err))
		}
		return WriteMetaResp{OK: false, Err: err.Error()}
	}

	if h.logger != nil {
		h.logger.Log("WRITE_META_SUCCESS", fmt.Sprintf("Written metadata for %s (length=%d, appends=%d)", req.FileID, req.Meta.Length, len(req.Meta.Appends)))
	}

	return WriteMetaResp{OK: true}
}

// handleReceiveAppendFile processes RECEIVE_APPEND_FILE requests
func (h *FileSystemHandler) handleReceiveAppendFile(req ReceiveAppendFileReq) ReceiveAppendFileResp {
	// Write the append file to local storage
	err := h.localStore.WriteAppendFile(req.AppendFile, req.Data)
	if err != nil {
		if h.logger != nil {
			h.logger.Log("RECEIVE_APPEND_FILE_ERROR", fmt.Sprintf("Failed to write append file %s: %v", req.AppendFile, err))
		}
		return ReceiveAppendFileResp{
			OK:  false,
			Err: err.Error(),
		}
	}

	if h.logger != nil {
		h.logger.Log("RECEIVE_APPEND_FILE_SUCCESS", fmt.Sprintf("Successfully received append file %s (%d bytes)", req.AppendFile, len(req.Data)))
	}

	return ReceiveAppendFileResp{
		OK: true,
	}
}
