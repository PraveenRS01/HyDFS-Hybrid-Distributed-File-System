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
