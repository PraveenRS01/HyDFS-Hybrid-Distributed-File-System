package filesystem

import (
	"fmt"
	"net"

	"hydfs/internal/logger"
	"hydfs/internal/membership"
	"hydfs/internal/network"
	"hydfs/internal/routing"
)

// FileSystem is the main coordinator for all file operations
type FileSystem struct {
	createCoordinator *CreateCoordinator
	getCoordinator    *GetCoordinator
	appendCoordinator *AppendCoordinator
	handler           *FileSystemHandler
	localStore        LocalStore
	routingManager    *routing.RoutingManager
	tcpServer         *network.TCPServer
	logger            *logger.Logger
}

// NewFileSystem creates a new filesystem instance
func NewFileSystem(udpServer *network.UDPServer, nodeIDStr string, logger *logger.Logger) *FileSystem {
	// Parse node ID to get components
	ip, parsedPort, timestamp, err := membership.ParseNodeIDString(nodeIDStr)
	if err != nil {
		logger.Log("FILESYSTEM_ERROR", fmt.Sprintf("Failed to parse node ID: %v", err))
		return nil
	}
	selfNodeID := membership.ComputeNodeID(ip, parsedPort, timestamp)

	// Create routing manager
	routingManager := routing.NewRoutingManager(logger, selfNodeID)

	// Create local store with node-specific directory
	localStore := NewDiskStore("./storage", nodeIDStr, logger)

	// Create TCP server (UDP port + 1000)
	tcpPort := udpServer.GetPort() + 1000
	tcpServer := network.NewTCPServer(tcpPort, logger)

	// Create RPC client
	rpcClient := NewRPCClient(tcpServer, logger)

	// Create coordinators
	createCoordinator := NewCreateCoordinator(routingManager, rpcClient, logger)
	getCoordinator := NewGetCoordinator(routingManager, rpcClient, localStore, logger)
	appendCoordinator := NewAppendCoordinator(routingManager, rpcClient, logger)

	// Create handlers
	createHandler := NewCreateHandler(localStore, logger)
	getHandler := NewGetHandler(localStore, logger)
	appendHandler := NewAppendHandler(localStore, logger)

	// Create unified handler
	handler := NewFileSystemHandler(createHandler, getHandler, appendHandler, localStore, logger)

	return &FileSystem{
		createCoordinator: createCoordinator,
		getCoordinator:    getCoordinator,
		appendCoordinator: appendCoordinator,
		handler:           handler,
		localStore:        localStore,
		routingManager:    routingManager,
		tcpServer:         tcpServer,
		logger:            logger,
	}
}

// SubscribeToMembershipChanges subscribes the filesystem to membership changes
func (fs *FileSystem) SubscribeToMembershipChanges(gossipNode *membership.GossipNode) {
	fs.routingManager.SubscribeToMembershipChanges(gossipNode)
}

// StartTCPServer starts the TCP server for file operations
func (fs *FileSystem) StartTCPServer() error {
	return fs.tcpServer.Start()
}

// StopTCPServer stops the TCP server
func (fs *FileSystem) StopTCPServer() error {
	return fs.tcpServer.Stop()
}

// HandleTCPConnections handles incoming TCP connections
func (fs *FileSystem) HandleTCPConnections() {
	for {
		conn, err := fs.tcpServer.Accept()
		if err != nil {
			if fs.logger != nil {
				fs.logger.Log("TCP_ACCEPT_ERROR", fmt.Sprintf("Failed to accept TCP connection: %v", err))
			}
			continue
		}

		// Handle each connection in a goroutine
		go fs.handler.HandleTCPConnection(conn)
	}
}

// CreateFile initiates CREATE operation
func (fs *FileSystem) CreateFile(filename string, data []byte) error {
	return fs.createCoordinator.CreateFile(filename, data)
}

// GetFile initiates GET operation
func (fs *FileSystem) GetFile(filename string) ([]byte, error) {
	return fs.getCoordinator.GetFile(filename)
}

// AppendFile initiates APPEND operation
func (fs *FileSystem) AppendFile(filename string, data []byte) error {
	return fs.appendCoordinator.AppendFile(filename, data)
}

// HandleMessage processes incoming messages
func (fs *FileSystem) HandleMessage(msg *network.Message, addr *net.UDPAddr) error {
	return fs.handler.HandleMessage(msg, addr)
}

// GetLocalStore returns the local store (for debugging/testing)
func (fs *FileSystem) GetLocalStore() LocalStore {
	return fs.localStore
}

// GetStoragePath returns the storage directory path
func (fs *FileSystem) GetStoragePath() string {
	return fs.localStore.GetStoragePath()
}

// ListLocalFiles returns all files stored locally
func (fs *FileSystem) ListLocalFiles() []string {
	return fs.localStore.ListFiles()
}
