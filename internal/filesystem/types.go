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
	FileID string `json:"file_id"`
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
	BaseFile    []byte            `json:"base_file"`        // Original file content
	AppendFiles map[string][]byte `json:"append_files"`     // append_filename -> content
	Meta        FileMeta          `json:"meta"`             // Complete metadata
}

type ReplicateFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}
