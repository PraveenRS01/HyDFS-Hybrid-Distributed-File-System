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

// SendReadMetaRPC sends READ_META request
func (c *RPCClient) SendReadMetaRPC(endpoint routing.Endpoint, req ReadMetaReq) ReadMetaResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_READ_META_TCP", fmt.Sprintf("Sending READ_META to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Send request via TCP
	err := c.tcpServer.SendMessageToHost(endpoint.IP, tcpPort, req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send READ_META via TCP: %v", err))
		}
		return ReadMetaResp{OK: false, Err: err.Error()}
	}

	// TODO: Implement proper request-response pattern
	time.Sleep(10 * time.Millisecond)

	return ReadMetaResp{OK: false, Err: "not implemented"}
}

// SendWriteMetaRPC sends WRITE_META request
func (c *RPCClient) SendWriteMetaRPC(endpoint routing.Endpoint, req WriteMetaReq) WriteMetaResp {
	// Calculate TCP port (UDP port + 1000)
	tcpPort := int(endpoint.Port) + 1000

	if c.logger != nil {
		c.logger.Log("RPC_SEND_WRITE_META_TCP", fmt.Sprintf("Sending WRITE_META to %s:%d via TCP", endpoint.IP, tcpPort))
	}

	// Send request via TCP
	err := c.tcpServer.SendMessageToHost(endpoint.IP, tcpPort, req)
	if err != nil {
		if c.logger != nil {
			c.logger.Log("RPC_SEND_ERROR", fmt.Sprintf("Failed to send WRITE_META via TCP: %v", err))
		}
		return WriteMetaResp{OK: false, Err: err.Error()}
	}

	// TODO: Implement proper request-response pattern
	time.Sleep(10 * time.Millisecond)

	return WriteMetaResp{OK: true}
}
