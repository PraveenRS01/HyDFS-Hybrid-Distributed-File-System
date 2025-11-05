package filesystem

// File metadata stored on each replica
type FileMeta struct {
	FileID       string        `json:"file_id"`
	Length       int64         `json:"length"`
	Appends      []AppendEntry `json:"appends"`
	LastUpdateTS int64         `json:"last_update_ts"`
}

// CREATE operation messages
type CreateFileReq struct {
	FileID string `json:"file_id"`
	Data   []byte `json:"data"`
}

type CreateFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// READ operation messages
type ReadFileReq struct {
	FileID string `json:"file_id"`
}

type ReadFileResp struct {
	OK   bool   `json:"ok"`
	Data []byte `json:"data,omitempty"`
	Err  string `json:"err,omitempty"`
}

// Metadata operation messages
type ReadMetaReq struct {
	MessageType string `json:"message_type"` // "READ_META"
	FileID      string `json:"file_id"`
}

type ReadMetaResp struct {
	OK   bool     `json:"ok"`
	Meta FileMeta `json:"meta,omitempty"`
	Err  string   `json:"err,omitempty"`
}

type WriteMetaReq struct {
	FileID string   `json:"file_id"`
	Meta   FileMeta `json:"meta"`
}

type WriteMetaResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// GET operation messages
type GetFileReq struct {
	FileID string `json:"file_id"`
}

type GetFileResp struct {
	OK           bool   `json:"ok"`
	Data         []byte `json:"data,omitempty"`
	LastUpdateTS int64  `json:"last_update_ts,omitempty"`
	FileLength   int64  `json:"file_length,omitempty"`
	AppendCount  int    `json:"append_count,omitempty"`
	Err          string `json:"err,omitempty"`
}

// APPEND operation messages
type AppendFileReq struct {
	FileID         string `json:"file_id"`
	Data           []byte `json:"data"`
	Timestamp      int64  `json:"timestamp"`
	AppendFilename string `json:"append_filename"`
	ClientID       string `json:"client_id"`
}

type AppendFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// Enhanced AppendEntry with append filename
type AppendEntry struct {
	AppendID   string `json:"append_id"`
	ClientID   string `json:"client_id"`
	Timestamp  int64  `json:"timestamp"`
	Offset     int64  `json:"offset"`
	Length     int64  `json:"length"`
	AppendFile string `json:"append_file"`
}

// REPLICATE operation messages
type ReplicateFileReq struct {
	FileID      string            `json:"file_id"`
	BaseFile    []byte            `json:"base_file"`    // Original file content
	AppendFiles map[string][]byte `json:"append_files"` // append_filename -> content
	Meta        FileMeta          `json:"meta"`         // Complete metadata
}

type ReplicateFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// MERGE operation messages
type CheckAppendFileExistsReq struct {
	MessageType string `json:"message_type"` // "CHECK_APPEND_FILE_EXISTS"
	AppendFile  string `json:"append_file"`  // Filename to check
}

type CheckAppendFileExistsResp struct {
	OK     bool   `json:"ok"`
	Exists bool   `json:"exists"`
	Err    string `json:"err,omitempty"`
}

type SendAppendFileToReplicaReq struct {
	MessageType string `json:"message_type"` // "SEND_APPEND_FILE_TO_REPLICA"
	AppendFile  string `json:"append_file"`  // Filename to transfer
	DestIP      string `json:"dest_ip"`      // Destination IP
	DestPort    int    `json:"dest_port"`    // Destination TCP port
	DestNodeID  uint64 `json:"dest_node_id"` // Destination node ID
}

type SendAppendFileToReplicaResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

type TransferAppendFileReq struct {
	MessageType string `json:"message_type"` // "TRANSFER_APPEND_FILE"
	AppendFile  string `json:"append_file"`  // Filename
	AppendData  []byte `json:"append_data"`  // File content
	SourceIP    string `json:"source_ip"`    // Source IP (for logging)
	SourcePort  int    `json:"source_port"`  // Source port (for logging)
}

type TransferAppendFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// RECEIVE_APPEND_FILE operation messages
type ReceiveAppendFileReq struct {
	MessageType string `json:"message_type"` // "RECEIVE_APPEND_FILE"
	AppendFile  string `json:"append_file"`  // Filename
	Data        []byte `json:"data"`         // File content
}

type ReceiveAppendFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

type MergeMetadataReq struct {
	MessageType string   `json:"message_type"` // "MERGE_METADATA"
	FileID      string   `json:"file_id"`      // File ID
	Meta        FileMeta `json:"meta"`         // Merged metadata
}

type MergeMetadataResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// RECONSTRUCT_FILE operation messages
type ReconstructFileReq struct {
	MessageType string   `json:"message_type"` // "RECONSTRUCT_FILE"
	FileID      string   `json:"file_id"`      // File ID
	Meta        FileMeta `json:"meta"`         // Merged metadata with appends
}

type ReconstructFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// TRANSFER_ACK operation messages
type TransferAckReq struct {
	MessageType string `json:"message_type"`  // "TRANSFER_ACK"
	AppendFile  string `json:"append_file"`   // Filename that was transferred
	Success     bool   `json:"success"`       // Whether transfer succeeded
	Err         string `json:"err,omitempty"` // Error message if failed
}

type TransferAckResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// TRIGGER_APPEND operation messages (for multiappend)
type TriggerAppendReq struct {
	MessageType   string `json:"message_type"`   // "TRIGGER_APPEND"
	LocalFilename string `json:"local_filename"` // Local file to append from target VM
	HyDFSFilename string `json:"hydfs_filename"` // HyDFS file to append to
}

type TriggerAppendResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// CHECK_FILE_EXISTS operation messages (for ls operation)
type CheckFileExistsReq struct {
	FileID string `json:"file_id"` // Filename to check
}

type CheckFileExistsResp struct {
	OK     bool   `json:"ok"`
	Exists bool   `json:"exists"`
	Err    string `json:"err,omitempty"`
}
