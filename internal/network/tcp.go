package network

import (
	"encoding/json"
	"fmt"
	"net"
	"time"

	"hydfs/internal/logger"
)

// TCPServer represents the TCP communication layer for file operations
type TCPServer struct {
	port     int
	listener net.Listener
	logger   *logger.Logger
}

// NewTCPServer creates a new TCP server
func NewTCPServer(port int, logger *logger.Logger) *TCPServer {
	return &TCPServer{
		port:   port,
		logger: logger,
	}
}

// Start starts the TCP server
func (s *TCPServer) Start() error {
	addr := fmt.Sprintf(":%d", s.port)

	var err error
	s.listener, err = net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on TCP: %w", err)
	}

	if s.logger != nil {
		s.logger.Log("TCP_SERVER_STARTED", fmt.Sprintf("TCP server listening on port %d", s.port))
	}

	return nil
}

// Stop stops the TCP server
func (s *TCPServer) Stop() error {
	if s.listener != nil {
		if s.logger != nil {
			s.logger.Log("TCP_SERVER_STOPPED", fmt.Sprintf("TCP server stopped on port %d", s.port))
		}
		return s.listener.Close()
	}
	return nil
}

// GetPort returns the port
func (s *TCPServer) GetPort() int {
	return s.port
}

// Accept accepts incoming TCP connections
func (s *TCPServer) Accept() (net.Conn, error) {
	if s.listener == nil {
		return nil, fmt.Errorf("server not started")
	}
	return s.listener.Accept()
}

// SetDeadline sets the deadline for accepting connections
func (s *TCPServer) SetDeadline(t time.Time) error {
	if s.listener == nil {
		return fmt.Errorf("server not started")
	}
	return s.listener.(*net.TCPListener).SetDeadline(t)
}

// SendMessageToHost sends a message to host:port via TCP
func (s *TCPServer) SendMessageToHost(host string, port int, message interface{}) error {
	addr := fmt.Sprintf("%s:%d", host, port)

	conn, err := net.DialTimeout("tcp", addr, 10*time.Second)
	if err != nil {
		return fmt.Errorf("failed to connect to %s: %w", addr, err)
	}
	defer conn.Close()

	// Set write deadline
	conn.SetWriteDeadline(time.Now().Add(30 * time.Second))

	// Send message
	err = s.sendMessage(conn, message)
	if err != nil {
		return fmt.Errorf("failed to send message to %s: %w", addr, err)
	}

	return nil
}

// sendMessage sends a message over TCP connection
func (s *TCPServer) sendMessage(conn net.Conn, message interface{}) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	_, err = conn.Write(data)
	if err != nil {
		return fmt.Errorf("failed to write to connection: %w", err)
	}

	return nil
}
