package network

import (
	"encoding/json"
	"fmt"
	"net"
	"time"
)

// Message represents a network message
type Message struct {
	Type     string                 `json:"type"`
	SenderID string                 `json:"sender_id"`
	Data     map[string]interface{} `json:"data"`
}

// UDPServer represents the UDP communication layer
type UDPServer struct {
	port     int
	listener *net.UDPConn
	addr     *net.UDPAddr
}

// NewUDPServer creates a new UDP server
func NewUDPServer(port int) *UDPServer {
	return &UDPServer{
		port: port,
	}
}

// Start starts the UDP server
func (s *UDPServer) Start() error {
	addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		return fmt.Errorf("failed to resolve UDP address: %w", err)
	}

	s.addr = addr
	s.listener, err = net.ListenUDP("udp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on UDP: %w", err)
	}

	return nil
}

// Stop stops the UDP server
func (s *UDPServer) Stop() error {
	if s.listener != nil {
		return s.listener.Close()
	}
	return nil
}

// GetPort returns the port
func (s *UDPServer) GetPort() int {
	return s.port
}

// SendMessage sends a message to an address
func (s *UDPServer) SendMessage(addr *net.UDPAddr, message *Message) error {
	data, err := json.Marshal(message)
	if err != nil {
		return fmt.Errorf("failed to marshal message: %w", err)
	}

	_, err = s.listener.WriteToUDP(data, addr)
	if err != nil {
		return fmt.Errorf("failed to send message: %w", err)
	}

	return nil
}

// SendMessageToHost sends a message to host:port
func (s *UDPServer) SendMessageToHost(host string, port int, message *Message) error {
	addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", host, port))
	if err != nil {
		return fmt.Errorf("failed to resolve address: %w", err)
	}

	return s.SendMessage(addr, message)
}

// SetReadDeadline sets the read deadline for the UDP listener
func (s *UDPServer) SetReadDeadline(t time.Time) error {
	if s.listener == nil {
		return fmt.Errorf("server not started")
	}
	return s.listener.SetReadDeadline(t)
}

// ReceiveMessage receives a message
func (s *UDPServer) ReceiveMessage() (*Message, *net.UDPAddr, error) {
	if s.listener == nil {
		return nil, nil, fmt.Errorf("server not started")
	}

	buffer := make([]byte, 4096)
	n, addr, err := s.listener.ReadFromUDP(buffer)
	if err != nil {
		return nil, nil, err
	}

	var message Message
	err = json.Unmarshal(buffer[:n], &message)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to unmarshal message: %w", err)
	}

	return &message, addr, nil
}
