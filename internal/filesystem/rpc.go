package filesystem

import (
	"encoding/json"
	"fmt"
	"net"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/network"
	"hydfs/internal/routing"
)

// RPCClient handles sending RPC requests
type RPCClient struct {
	tcpServer *network.TCPServer
	logger    *logger.Logger
}

// NewRPCClient creates a new RPC client
func NewRPCClient(tcpServer *network.TCPServer, logger *logger.Logger) *RPCClient {
	return &RPCClient{
		tcpServer: tcpServer,
		logger:    logger,
	}
}

// SendCreateFileRPC sends CREATE_FILE request via TCP
func (c *RPCClient) SendCreateFileRPC(endpoint routing.Endpoint, req CreateFileReq) CreateFileResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_CREATE_TCP", fmt.Sprintf("Sending CREATE_FILE to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return CreateFileResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send CREATE_FILE to %s: %v", addr, err))
		}
		return CreateFileResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp CreateFileResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return CreateFileResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received response from %s: OK=%t, Err=%s", addr, resp.OK, resp.Err))
	}

	return resp
}

// SendReadFileRPC sends READ_FILE request
func (c *RPCClient) SendReadFileRPC(endpoint routing.Endpoint, req ReadFileReq) ReadFileResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_READ_TCP", fmt.Sprintf("Sending READ_FILE to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Send request via TCP
	err := c.tcpServer.SendMessageToHost(endpoint.IP, tcpPort, req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send READ_FILE via TCP: %v", err))
		}
		return ReadFileResp{OK: false, Err: err.Error()}
	}

	// TODO: Implement proper request-response pattern
	time.Sleep(10 * time.Millisecond)

	return ReadFileResp{OK: false, Err: "not implemented"}
}

// SendReadMetaRPC sends READ_META request via TCP
func (c *RPCClient) SendReadMetaRPC(endpoint routing.Endpoint, req ReadMetaReq) ReadMetaResp {
	// Ensure MessageType is set
	req.MessageType = "READ_META"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_READ_META_TCP", fmt.Sprintf("Sending READ_META to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return ReadMetaResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send READ_META to %s: %v", addr, err))
		}
		return ReadMetaResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp ReadMetaResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return ReadMetaResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received READ_META response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendWriteMetaRPC sends WRITE_META request via TCP
func (c *RPCClient) SendWriteMetaRPC(endpoint routing.Endpoint, req WriteMetaReq) WriteMetaResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_WRITE_META_TCP", fmt.Sprintf("Sending WRITE_META to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return WriteMetaResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send WRITE_META to %s: %v", addr, err))
		}
		return WriteMetaResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp WriteMetaResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return WriteMetaResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received WRITE_META response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendGetFileRPC sends GET_FILE request via TCP
func (c *RPCClient) SendGetFileRPC(endpoint routing.Endpoint, req GetFileReq) GetFileResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_GET_FILE_TCP", fmt.Sprintf("Sending GET_FILE to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return GetFileResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send GET_FILE to %s: %v", addr, err))
		}
		return GetFileResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp GetFileResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return GetFileResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received GET_FILE response from %s: OK=%t, DataLen=%d, LastUpdateTS=%d, Err=%s",
			addr, resp.OK, len(resp.Data), resp.LastUpdateTS, resp.Err))
	}

	return resp
}

// SendAppendFileRPC sends APPEND_FILE request via TCP
func (c *RPCClient) SendAppendFileRPC(endpoint routing.Endpoint, req AppendFileReq) AppendFileResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_APPEND_FILE_TCP", fmt.Sprintf("Sending APPEND_FILE to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return AppendFileResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send APPEND_FILE to %s: %v", addr, err))
		}
		return AppendFileResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp AppendFileResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return AppendFileResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received APPEND_FILE response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendReplicateFileRPC sends REPLICATE_FILE request via TCP
func (c *RPCClient) SendReplicateFileRPC(endpoint routing.Endpoint, req ReplicateFileReq) ReplicateFileResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_REPLICATE_TCP", fmt.Sprintf("Sending REPLICATE_FILE to %s:%d via TCP (base=%d bytes, appends=%d files)",
			endpoint.IP, tcpPort, len(req.BaseFile), len(req.AppendFiles)))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return ReplicateFileResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send REPLICATE_FILE to %s: %v", addr, err))
		}
		return ReplicateFileResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp ReplicateFileResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return ReplicateFileResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received REPLICATE_FILE response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendCheckAppendFileExistsRPC sends CHECK_APPEND_FILE_EXISTS request via TCP
func (c *RPCClient) SendCheckAppendFileExistsRPC(endpoint routing.Endpoint, req CheckAppendFileExistsReq) CheckAppendFileExistsResp {
	// Ensure MessageType is set
	req.MessageType = "CHECK_APPEND_FILE_EXISTS"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_CHECK_APPEND_FILE_EXISTS_TCP", fmt.Sprintf("Sending CHECK_APPEND_FILE_EXISTS to %s:%d via TCP (file=%s)",
			endpoint.IP, tcpPort, req.AppendFile))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return CheckAppendFileExistsResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send CHECK_APPEND_FILE_EXISTS to %s: %v", addr, err))
		}
		return CheckAppendFileExistsResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp CheckAppendFileExistsResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return CheckAppendFileExistsResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received CHECK_APPEND_FILE_EXISTS response from %s: OK=%t, Exists=%t, Err=%s",
			addr, resp.OK, resp.Exists, resp.Err))
	}

	return resp
}

// SendSendAppendFileToReplicaRPC sends SEND_APPEND_FILE_TO_REPLICA request via TCP
func (c *RPCClient) SendSendAppendFileToReplicaRPC(endpoint routing.Endpoint, req SendAppendFileToReplicaReq) SendAppendFileToReplicaResp {
	// Ensure MessageType is set
	req.MessageType = "SEND_APPEND_FILE_TO_REPLICA"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_SEND_APPEND_FILE_TO_REPLICA_TCP", fmt.Sprintf("Sending SEND_APPEND_FILE_TO_REPLICA to %s:%d via TCP (file=%s, dest=%s:%d)",
			endpoint.IP, tcpPort, req.AppendFile, req.DestIP, req.DestPort))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return SendAppendFileToReplicaResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send SEND_APPEND_FILE_TO_REPLICA to %s: %v", addr, err))
		}
		return SendAppendFileToReplicaResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp SendAppendFileToReplicaResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return SendAppendFileToReplicaResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received SEND_APPEND_FILE_TO_REPLICA response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendTransferAppendFileRPC sends TRANSFER_APPEND_FILE request via TCP
func (c *RPCClient) SendTransferAppendFileRPC(endpoint routing.Endpoint, req TransferAppendFileReq) TransferAppendFileResp {
	// Ensure MessageType is set
	req.MessageType = "TRANSFER_APPEND_FILE"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_TRANSFER_APPEND_FILE_TCP", fmt.Sprintf("Sending TRANSFER_APPEND_FILE to %s:%d via TCP (file=%s, %d bytes)",
			endpoint.IP, tcpPort, req.AppendFile, len(req.AppendData)))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return TransferAppendFileResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send TRANSFER_APPEND_FILE to %s: %v", addr, err))
		}
		return TransferAppendFileResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp TransferAppendFileResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return TransferAppendFileResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received TRANSFER_APPEND_FILE response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendMergeMetadataRPC sends MERGE_METADATA request via TCP
func (c *RPCClient) SendMergeMetadataRPC(endpoint routing.Endpoint, req MergeMetadataReq) MergeMetadataResp {
	// Ensure MessageType is set
	req.MessageType = "MERGE_METADATA"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_MERGE_METADATA_TCP", fmt.Sprintf("Sending MERGE_METADATA to %s:%d via TCP (file=%s, appends=%d)",
			endpoint.IP, tcpPort, req.FileID, len(req.Meta.Appends)))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return MergeMetadataResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send MERGE_METADATA to %s: %v", addr, err))
		}
		return MergeMetadataResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp MergeMetadataResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return MergeMetadataResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received MERGE_METADATA response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendReconstructFileRPC sends RECONSTRUCT_FILE request via TCP
func (c *RPCClient) SendReconstructFileRPC(endpoint routing.Endpoint, req ReconstructFileReq) ReconstructFileResp {
	// Ensure MessageType is set
	req.MessageType = "RECONSTRUCT_FILE"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_RECONSTRUCT_FILE_TCP", fmt.Sprintf("Sending RECONSTRUCT_FILE to %s:%d via TCP (file=%s)",
			endpoint.IP, tcpPort, req.FileID))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return ReconstructFileResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send RECONSTRUCT_FILE to %s: %v", addr, err))
		}
		return ReconstructFileResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp ReconstructFileResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return ReconstructFileResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received RECONSTRUCT_FILE response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendTransferAckRPC sends TRANSFER_ACK request via TCP
func (c *RPCClient) SendTransferAckRPC(endpoint routing.Endpoint, req TransferAckReq) TransferAckResp {
	// Ensure MessageType is set
	req.MessageType = "TRANSFER_ACK"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_TRANSFER_ACK_TCP", fmt.Sprintf("Sending TRANSFER_ACK to %s:%d via TCP (file=%s, success=%t)",
			endpoint.IP, tcpPort, req.AppendFile, req.Success))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return TransferAckResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send TRANSFER_ACK to %s: %v", addr, err))
		}
		return TransferAckResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp TransferAckResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return TransferAckResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received TRANSFER_ACK response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendTriggerAppendRPC sends TRIGGER_APPEND request via TCP (for multiappend)
func (c *RPCClient) SendTriggerAppendRPC(endpoint routing.Endpoint, req TriggerAppendReq) TriggerAppendResp {
	// Ensure MessageType is set
	req.MessageType = "TRIGGER_APPEND"

	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_TRIGGER_APPEND_TCP", fmt.Sprintf("Sending TRIGGER_APPEND to %s:%d via TCP (localfile=%s, hydfsfile=%s)",
			endpoint.IP, tcpPort, req.LocalFilename, req.HyDFSFilename))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return TriggerAppendResp{OK: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send TRIGGER_APPEND to %s: %v", addr, err))
		}
		return TriggerAppendResp{OK: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp TriggerAppendResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return TriggerAppendResp{OK: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received TRIGGER_APPEND response from %s: OK=%t, Err=%s",
			addr, resp.OK, resp.Err))
	}

	return resp
}

// SendCheckFileExistsRPC sends CHECK_FILE_EXISTS request via TCP (for ls operation)
func (c *RPCClient) SendCheckFileExistsRPC(endpoint routing.Endpoint, req CheckFileExistsReq) CheckFileExistsResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_CHECK_FILE_EXISTS_TCP", fmt.Sprintf("Sending CHECK_FILE_EXISTS to %s:%d via TCP (file=%s)",
			endpoint.IP, tcpPort, req.FileID))
	}

	// Connect to the replica
	addr := fmt.Sprintf("%s:%d", endpoint.IP, tcpPort)
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_CONNECT_ERROR", fmt.Sprintf("Failed to connect to %s: %v", addr, err))
		}
		return CheckFileExistsResp{OK: false, Exists: false, Err: err.Error()}
	}
	defer conn.Close()

	// Send request
	encoder := json.NewEncoder(conn)
	err = encoder.Encode(req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send CHECK_FILE_EXISTS to %s: %v", addr, err))
		}
		return CheckFileExistsResp{OK: false, Exists: false, Err: err.Error()}
	}

	// Read response
	decoder := json.NewDecoder(conn)
	var resp CheckFileExistsResp
	err = decoder.Decode(&resp)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_RECEIVE_ERROR", fmt.Sprintf("Failed to receive response from %s: %v", addr, err))
		}
		return CheckFileExistsResp{OK: false, Exists: false, Err: err.Error()}
	}

	if c.logger != nil {
		c.logger.Log("RPC_RECEIVED_RESPONSE", fmt.Sprintf("Received CHECK_FILE_EXISTS response from %s: OK=%t, Exists=%t",
			addr, resp.OK, resp.Exists))
	}

	return resp
}
