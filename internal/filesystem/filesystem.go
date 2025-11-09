package filesystem

import (
	"fmt"
	"net"
	"time"

	"hydfs/internal/logger"
	"hydfs/internal/membership"
	"hydfs/internal/network"
	"hydfs/internal/routing"
)

// FileSystem is the main coordinator for all file operations
type FileSystem struct {
	createCoordinator         *CreateCoordinator
	getCoordinator            *GetCoordinator
	getFromReplicaCoordinator *GetFromReplicaCoordinator
	appendCoordinator         *AppendCoordinator
	mergeCoordinator          *MergeCoordinator
	multiAppendCoordinator    *MultiAppendCoordinator
	lsCoordinator             *LsCoordinator
	handler                   *FileSystemHandler
	localStore                LocalStore
	routingManager            *routing.RoutingManager
	tcpServer                 *network.TCPServer
	logger                    *logger.Logger
	reReplicationService      *ReReplicationService
	backgroundMergeService    *BackgroundMergeService
	selfNodeID                routing.NodeID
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

	// Create node address string for unique ClientID generation
	nodeAddress := fmt.Sprintf("%s:%d", ip, parsedPort)

	// Create coordinators
	createCoordinator := NewCreateCoordinator(routingManager, rpcClient, logger)
	getCoordinator := NewGetCoordinator(routingManager, rpcClient, localStore, logger)
	getFromReplicaCoordinator := NewGetFromReplicaCoordinator(rpcClient, logger)
	appendCoordinator := NewAppendCoordinator(routingManager, rpcClient, logger, nodeAddress)
	mergeCoordinator := NewMergeCoordinator(routingManager, rpcClient, logger)
	multiAppendCoordinator := NewMultiAppendCoordinator(rpcClient, logger)
	lsCoordinator := NewLsCoordinator(routingManager, rpcClient, logger)

	// Create re-replication service first (we need its BandwidthTracker for replicateHandler)
	reReplicationService := NewReReplicationService(routingManager, rpcClient, localStore, logger, selfNodeID)

	// Create handlers (replicateHandler needs BandwidthTracker from reReplicationService)
	createHandler := NewCreateHandler(localStore, logger)
	getHandler := NewGetHandler(localStore, logger)
	appendHandler := NewAppendHandler(localStore, logger)
	replicateHandler := NewReplicateHandler(localStore, logger, reReplicationService.bandwidthTracker)
	mergeHandler := NewMergeHandler(localStore, logger)

	// Note: fileSystem is needed for multiAppendHandler (to call AppendFile)
	// We'll create it below with a forward reference
	var fileSystem *FileSystem

	// Create multiAppendHandler (needs fileSystem reference)
	multiAppendHandler := NewMultiAppendHandler(nil, logger) // Will be set after filesystem creation

	// Create unified handler
	handler := NewFileSystemHandler(createHandler, getHandler, appendHandler, replicateHandler, mergeHandler, multiAppendHandler, localStore, logger)

	// Create background merge service (30s interval, 60s time threshold)
	backgroundMergeService := NewBackgroundMergeService(
		mergeCoordinator,
		localStore,
		routingManager,
		logger,
		selfNodeID,
		30*time.Second,  // Scan interval: every 30 seconds
		300*time.Second, // Time threshold: wait 60s after last append before merging
	)

	fileSystem = &FileSystem{
		createCoordinator:         createCoordinator,
		getCoordinator:            getCoordinator,
		getFromReplicaCoordinator: getFromReplicaCoordinator,
		appendCoordinator:         appendCoordinator,
		mergeCoordinator:          mergeCoordinator,
		multiAppendCoordinator:    multiAppendCoordinator,
		lsCoordinator:             lsCoordinator,
		handler:                   handler,
		localStore:                localStore,
		routingManager:            routingManager,
		tcpServer:                 tcpServer,
		logger:                    logger,
		reReplicationService:      reReplicationService,
		backgroundMergeService:    backgroundMergeService,
		selfNodeID:                selfNodeID,
	}

	// Set the fileSystem reference in multiAppendHandler now that it's created
	multiAppendHandler.fileSystem = fileSystem

	return fileSystem
}

// SubscribeToMembershipChanges subscribes the filesystem to membership changes
func (fs *FileSystem) SubscribeToMembershipChanges(gossipNode *membership.GossipNode) {
	// Module 2: Update routing on membership changes (only routing manager subscribes to membership)
	fs.routingManager.SubscribeToMembershipChanges(gossipNode)

	// ReReplicationService: Subscribe to routing changes instead of membership directly
	fs.reReplicationService.SubscribeToRoutingChanges(fs.routingManager)
}

// StartTCPServer starts the TCP server for file operations
func (fs *FileSystem) StartTCPServer() error {
	return fs.tcpServer.Start()
}

// Start starts all filesystem services
func (fs *FileSystem) Start() error {
	// Start TCP server for file operations
	err := fs.StartTCPServer()
	if err != nil {
		return err
	}

	// Start re-replication service (event-driven)
	fs.reReplicationService.Start()

	// Start background merge service (periodic)
	fs.backgroundMergeService.Start()

	// Handle TCP connections
	go fs.HandleTCPConnections()

	return nil
}

// StopTCPServer stops the TCP server
func (fs *FileSystem) StopTCPServer() error {
	return fs.tcpServer.Stop()
}

// Stop stops all filesystem services
func (fs *FileSystem) Stop() error {
	// Stop background merge service
	fs.backgroundMergeService.Stop()

	// Stop re-replication service
	fs.reReplicationService.Stop()

	// Stop TCP server
	return fs.StopTCPServer()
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

// GetFileFromReplica initiates direct GET from specific replica (bypasses routing/quorum)
func (fs *FileSystem) GetFileFromReplica(vmAddress string, filename string) ([]byte, error) {
	return fs.getFromReplicaCoordinator.GetFromReplica(vmAddress, filename)
}

// AppendFile initiates APPEND operation
func (fs *FileSystem) AppendFile(filename string, data []byte) error {
	return fs.appendCoordinator.AppendFile(filename, data)
}

// MergeFile initiates MERGE operation
func (fs *FileSystem) MergeFile(filename string) error {
	return fs.mergeCoordinator.MergeFile(filename)
}

// MultiAppend triggers concurrent appends from multiple VMs to the same HyDFS file
func (fs *FileSystem) MultiAppend(hydfsFilename string, vmAddresses []string, localFilenames []string) error {
	return fs.multiAppendCoordinator.MultiAppend(hydfsFilename, vmAddresses, localFilenames)
}

// ListFileLocations initiates LS operation (list file replica locations)
func (fs *FileSystem) ListFileLocations(filename string) (*FileLocationInfo, error) {
	return fs.lsCoordinator.ListFileLocations(filename)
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

// FileStoreInfo contains information about a single stored file
type FileStoreInfo struct {
	Filename string
	FileID   uint64
}

// LocalStoreInfo contains complete local storage information
type LocalStoreInfo struct {
	SelfNodeID routing.NodeID
	Files      []FileStoreInfo
}

// ListLocalStore returns information about files stored locally on this node
func (fs *FileSystem) ListLocalStore() *LocalStoreInfo {
	// Get all local files from HyDFS storage
	filenames := fs.localStore.ListFiles()

	// Create file info list
	files := make([]FileStoreInfo, 0, len(filenames))
	for _, filename := range filenames {
		fileInfo := FileStoreInfo{
			Filename: filename,
			FileID:   routing.HashFile(filename),
		}
		files = append(files, fileInfo)
	}

	// Return complete local store info
	return &LocalStoreInfo{
		SelfNodeID: fs.selfNodeID,
		Files:      files,
	}
}
