package filesystem

// File metadata stored on each replica
type FileMeta struct {
	FileID       string        `json:"file_id"`
	Length       int64         `json:"length"`
	Appends      []AppendEntry `json:"appends"`
	LastUpdateTS int64         `json:"last_update_ts"`
}

// Append entry for tracking appends
type AppendEntry struct {
	AppendID  string `json:"append_id"`
	ClientID  string `json:"client_id"`
	Counter   uint64 `json:"counter"`
	Timestamp int64  `json:"timestamp"`
	Offset    int64  `json:"offset"`
	Length    int64  `json:"length"`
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

// APPEND operation messages (for future implementation)
type AppendFileReq struct {
	FileID string `json:"file_id"`
	Data   []byte `json:"data"`
}

type AppendFileResp struct {
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}
