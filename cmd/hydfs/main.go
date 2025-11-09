package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"hydfs/internal/filesystem"
	"hydfs/internal/logger"
	"hydfs/internal/membership"
	"hydfs/internal/network"
)

func main() {
	// Command line flags
	nodeID := flag.String("id", "", "Node ID (host:port:timestamp)")
	introducerHost := flag.String("introducer-host", "127.0.0.1", "Introducer host")
	introducerPort := flag.Int("introducer-port", 0, "Introducer port")
	isIntroducer := flag.Bool("introducer", false, "Run as introducer")
	port := flag.Int("port", 5000, "UDP port for communication")
	autoJoin := flag.Bool("auto-join", false, "Automatically join cluster on startup")
	batchCreateDir := flag.String("batch-create", "", "Batch create files in directory")
	batchCount := flag.Int("batch-count", 0, "Number of files to upload (0 = all files)")

	// Gossip configuration
	gossipInterval := flag.Duration("gossip-interval", 500*time.Millisecond, "Gossip interval")
	failTimeout := flag.Duration("fail-timeout", 4*time.Second, "Failure timeout")
	suspectTimeout := flag.Duration("suspect-timeout", 2*time.Second, "Suspect timeout")
	cleanupTimeout := flag.Duration("cleanup-timeout", 3*time.Second, "Cleanup timeout")
	gossipFanout := flag.Int("gossip-fanout", 3, "Gossip fanout")
	enableSuspicion := flag.Bool("suspicion", true, "Enable suspicion mode")

	flag.Parse()

	// Validate required parameters
	if *nodeID == "" {
		fmt.Println("Error: -id is required (format host:port:timestamp)")
		os.Exit(1)
	}

	if !*isIntroducer && *introducerPort == 0 {
		fmt.Println("Error: -introducer-port is required when not an introducer")
		os.Exit(1)
	}

	// Parse port from nodeID
	nodePort, err := parsePortFromNodeID(*nodeID)
	if err != nil {
		fmt.Printf("Error: failed to parse port from node ID: %v\n", err)
		os.Exit(1)
	}

	// Use nodeID port if port not specified
	if *port == 5000 {
		*port = nodePort
	}

	// Initialize logger
	loggerInstance, err := logger.NewLogger(*nodeID)
	if err != nil {
		fmt.Printf("Error: failed to initialize logger: %v\n", err)
		os.Exit(1)
	}
	defer loggerInstance.Close()

	fmt.Printf("Starting HyDFS node: %s (introducer=%t, port=%d)\n",
		*nodeID, *isIntroducer, *port)
	fmt.Printf("Log file: %s\n", loggerInstance.GetFilePath())

	// Create UDP server
	udpServer := network.NewUDPServer(*port)
	if err := udpServer.Start(); err != nil {
		fmt.Printf("Error: failed to start UDP server: %v\n", err)
		os.Exit(1)
	}
	defer udpServer.Stop()

	// Create membership list
	membershipList := membership.NewMembershipList(*nodeID)

	// Create gossip configuration
	gossipConfig := &membership.GossipConfig{
		M:               64, // Ring bits
		TGossip:         *gossipInterval,
		TFail:           *failTimeout,
		TSuspect:        *suspectTimeout,
		TCleanup:        *cleanupTimeout,
		EnableSuspicion: *enableSuspicion,
		NumPeers:        *gossipFanout,
	}

	// Create gossip node (but don't start yet)
	gossipNode := membership.NewGossipNode(membershipList, udpServer, gossipConfig, *isIntroducer, loggerInstance)
	defer gossipNode.Stop()

	// Create filesystem (handles all orchestration internally)
	fileSystem := filesystem.NewFileSystem(udpServer, *nodeID, loggerInstance)
	if fileSystem == nil {
		fmt.Println("Error: failed to create filesystem")
		os.Exit(1)
	}

	// Subscribe filesystem to membership changes
	fileSystem.SubscribeToMembershipChanges(gossipNode)

	// Start all filesystem services (including re-replication)
	if err := fileSystem.Start(); err != nil {
		fmt.Printf("Error: failed to start filesystem services: %v\n", err)
		os.Exit(1)
	}
	defer fileSystem.Stop()

	fmt.Println("HyDFS node initialized successfully!")

	// Auto-join if flag is set
	if *autoJoin {
		fmt.Println("\nAuto-joining cluster...")
		handleJoin(gossipNode, *introducerHost, *introducerPort, *isIntroducer, loggerInstance)
		time.Sleep(2 * time.Second) // Wait for membership to stabilize
	}

	// Batch-create if flag is set
	if *batchCreateDir != "" {
		if *batchCount > 0 {
			fmt.Printf("\nBatch-creating %d files from directory: %s\n", *batchCount, *batchCreateDir)
		} else {
			fmt.Printf("\nBatch-creating all files from directory: %s\n", *batchCreateDir)
		}
		batchCreateFromDirectory(fileSystem, *batchCreateDir, *batchCount, loggerInstance)
		fmt.Println("\nBatch-create completed. Node continues running...")
		fmt.Println()
	}

	fmt.Println("\n=== Available Commands ===")
	fmt.Println("\nMembership commands:")
	fmt.Println("  join | list_mem | list_self | leave | quit")
	fmt.Println("\nHyDFS operations:")
	fmt.Println("  1) create <localfilename> <HyDFSfilename>")
	fmt.Println("  2) get <HyDFSfilename> <localfilename>")
	fmt.Println("  3) append <localfilename> <HyDFSfilename>")
	fmt.Println("  4) merge <HyDFSfilename>")
	fmt.Println("\nDemo operations:")
	fmt.Println("  - ls <HyDFSfilename>")
	fmt.Println("  - liststore")
	fmt.Println("  - getfromreplica <VMaddress> <HyDFSfilename> <localfilename>")
	fmt.Println("  - list_mem_ids")
	fmt.Println("  - multiappend <HyDFSfilename> <VM1,VM2,...> <localfile1,localfile2,...>")
	fmt.Println()

	// Start CLI
	runCLI(membershipList, gossipNode, fileSystem, *introducerHost, *introducerPort, *isIntroducer, loggerInstance)
}

func parsePortFromNodeID(nodeID string) (int, error) {
	parts := strings.Split(nodeID, ":")
	if len(parts) < 2 {
		return 0, fmt.Errorf("invalid node id: %s", nodeID)
	}
	return strconv.Atoi(parts[1])
}

func runCLI(membershipList *membership.MembershipList, gossipNode *membership.GossipNode, fileSystem *filesystem.FileSystem, introducerHost string, introducerPort int, isIntroducer bool, loggerInstance *logger.Logger) {
	// Simple CLI for testing
	scanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())
		parts := strings.Fields(line)

		if len(parts) == 0 {
			continue
		}

		command := strings.ToLower(parts[0])

		switch command {
		case "join":
			loggerInstance.Log("CLI_COMMAND", "User issued join command")
			handleJoin(gossipNode, introducerHost, introducerPort, isIntroducer, loggerInstance)
		case "list_mem":
			loggerInstance.Log("CLI_COMMAND", "User issued list_mem command")
			listMembership(membershipList)
		case "list_self":
			loggerInstance.Log("CLI_COMMAND", "User issued list_self command")
			fmt.Println(membershipList.GetNodeID())
		case "leave":
			loggerInstance.Log("CLI_COMMAND", "User issued leave command")
			handleLeave(gossipNode, loggerInstance)
		case "create":
			if len(parts) < 3 {
				fmt.Println("Usage: create <localfilename> <HyDFSfilename>")
				continue
			}
			localFilename := parts[1]
			hydfsFilename := parts[2]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued create command: %s -> %s", localFilename, hydfsFilename))
			handleCreate(fileSystem, localFilename, hydfsFilename, loggerInstance)
		case "get":
			if len(parts) < 3 {
				fmt.Println("Usage: get <HyDFSfilename> <localfilename>")
				continue
			}
			hydfsFilename := parts[1]
			localFilename := parts[2]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued get command: %s -> %s", hydfsFilename, localFilename))
			handleGet(fileSystem, hydfsFilename, localFilename, loggerInstance)
		case "append":
			if len(parts) < 3 {
				fmt.Println("Usage: append <localfilename> <HyDFSfilename>")
				continue
			}
			localFilename := parts[1]
			hydfsFilename := parts[2]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued append command: %s -> %s", localFilename, hydfsFilename))
			handleAppend(fileSystem, localFilename, hydfsFilename, loggerInstance)
		case "merge":
			if len(parts) < 2 {
				fmt.Println("Usage: merge <HyDFSfilename>")
				continue
			}
			hydfsFilename := parts[1]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued merge command: %s", hydfsFilename))
			handleMerge(fileSystem, hydfsFilename, loggerInstance)
		case "getfromreplica":
			if len(parts) < 4 {
				fmt.Println("Usage: getfromreplica <VMaddress> <HyDFSfilename> <localfilename>")
				fmt.Println("Example: getfromreplica 127.0.0.1:5001 food1.txt local_food1.txt")
				fmt.Println("Example: getfromreplica 172.22.156.10:5000 food1.txt local_food1.txt")
				continue
			}
			vmAddress := parts[1]
			hydfsFilename := parts[2]
			localFilename := parts[3]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued getfromreplica command: %s from %s -> %s", hydfsFilename, vmAddress, localFilename))
			handleGetFromReplica(fileSystem, vmAddress, hydfsFilename, localFilename, loggerInstance)
		case "ls":
			if len(parts) < 2 {
				fmt.Println("Usage: ls <HyDFSfilename>")
				continue
			}
			hydfsFilename := parts[1]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued ls command: %s", hydfsFilename))
			handleLs(fileSystem, hydfsFilename, loggerInstance)
		case "liststore":
			loggerInstance.Log("CLI_COMMAND", "User issued liststore command")
			handleListStore(fileSystem, loggerInstance)
		case "list_mem_ids":
			loggerInstance.Log("CLI_COMMAND", "User issued list_mem_ids command")
			listMembershipWithIDs(membershipList)
		case "multiappend":
			if len(parts) < 4 {
				fmt.Println("Usage: multiappend <HyDFSfilename> <VM1,VM2,...> <localfile1,localfile2,...>")
				fmt.Println("Example: multiappend food.txt 127.0.0.1:5001,127.0.0.1:5003 file1.txt,file2.txt")
				continue
			}

			hydfsFilename := parts[1]
			vmAddressesStr := parts[2]
			localFilenamesStr := parts[3]

			// Parse comma-separated lists
			vmAddresses := strings.Split(vmAddressesStr, ",")
			localFilenames := strings.Split(localFilenamesStr, ",")

			loggerInstance.Log("CLI_COMMAND",
				fmt.Sprintf("User issued multiappend command: %d VMs -> %s",
					len(vmAddresses), hydfsFilename))

			handleMultiAppend(fileSystem, hydfsFilename, vmAddresses, localFilenames, loggerInstance)
		case "quit":
			loggerInstance.Log("CLI_COMMAND", "User issued quit command")
			fmt.Println("Exiting...")
			return
		default:
			loggerInstance.Log("CLI_ERROR", fmt.Sprintf("Unknown command: %s", command))
			fmt.Printf("Unknown command: %s\n\n", command)
			fmt.Println("=== Available Commands ===")
			fmt.Println("\nMembership commands:")
			fmt.Println("  join | list_mem | list_self | leave | quit")
			fmt.Println("\nHyDFS operations:")
			fmt.Println("  1) create <localfilename> <HyDFSfilename>")
			fmt.Println("  2) get <HyDFSfilename> <localfilename>")
			fmt.Println("  3) append <localfilename> <HyDFSfilename>")
			fmt.Println("  4) merge <HyDFSfilename>")
			fmt.Println("\nDemo operations:")
			fmt.Println("  - ls <HyDFSfilename>")
			fmt.Println("  - liststore")
			fmt.Println("  - getfromreplica <VMaddress> <HyDFSfilename> <localfilename>")
			fmt.Println("  - list_mem_ids")
			fmt.Println("  - multiappend <HyDFSfilename> <VM1,VM2,...> <localfile1,localfile2,...>")
			fmt.Println()
		}
	}
}

func handleJoin(gossipNode *membership.GossipNode, introducerHost string, introducerPort int, isIntroducer bool, loggerInstance *logger.Logger) {
	fmt.Println("Starting gossip protocol...")
	loggerInstance.Log("JOIN_INITIATED", "Starting gossip protocol")

	// Start the gossip node
	if err := gossipNode.Start(); err != nil {
		fmt.Printf("Error: failed to start gossip node: %v\n", err)
		loggerInstance.Log("JOIN_ERROR", fmt.Sprintf("Failed to start gossip node: %v", err))
		return
	}

	// Join the cluster if not introducer
	if !isIntroducer {
		if err := gossipNode.SendJoinRequest(introducerHost, introducerPort); err != nil {
			fmt.Printf("Warning: failed to send join request: %v\n", err)
			loggerInstance.Log("JOIN_ERROR", fmt.Sprintf("Failed to send join request: %v", err))
		} else {
			fmt.Printf("Join request sent to introducer %s:%d\n", introducerHost, introducerPort)
			loggerInstance.Log("JOIN_REQUEST_SENT", fmt.Sprintf("Sent join request to introducer %s:%d", introducerHost, introducerPort))
		}
	} else {
		fmt.Println("Started as introducer - waiting for join requests...")
		loggerInstance.Log("JOIN_INTRODUCER", "Started as introducer - waiting for join requests")
	}

	fmt.Println("Gossip protocol started successfully!")
	loggerInstance.Log("JOIN_SUCCESS", "Gossip protocol started successfully")
}

func listMembership(membershipList *membership.MembershipList) {
	members := membershipList.GetAllMembers()
	if len(members) == 0 {
		fmt.Println("(no members)")
		return
	}

	fmt.Printf("%-20s %-12s %-25s %-8s %-6s\n", "NodeID", "State", "IP:Port", "Inc", "HB")
	fmt.Println(strings.Repeat("-", 75))

	for idStr, m := range members {
		// Parse the string ID to get components
		ip, port, timestamp, err := membership.ParseNodeIDString(idStr)
		if err != nil {
			fmt.Printf("%-20s %-12s %-25s %-8d %-6d\n",
				"INVALID", m.State, idStr, m.Inc, m.Heartbeat)
			continue
		}

		// Compute NodeID hash
		nodeID := membership.ComputeNodeID(ip, port, timestamp)

		fmt.Printf("%-20d %-12s %-25s %-8d %-6d\n",
			nodeID, m.State, fmt.Sprintf("%s:%d", ip, port), m.Inc, m.Heartbeat)
	}
}

// MemberWithNodeID holds member info with computed NodeID for sorting
type MemberWithNodeID struct {
	NodeID    uint64
	State     string
	IPPort    string
	Inc       int64
	Heartbeat int64
}

func listMembershipWithIDs(membershipList *membership.MembershipList) {
	members := membershipList.GetAllMembers()
	if len(members) == 0 {
		fmt.Println("(no members)")
		return
	}

	// Collect all members with computed NodeIDs
	var memberList []MemberWithNodeID
	for idStr, m := range members {
		// Parse the string ID to get components
		ip, port, timestamp, err := membership.ParseNodeIDString(idStr)
		if err != nil {
			// Add invalid entries without sorting
			memberList = append(memberList, MemberWithNodeID{
				NodeID:    0,
				State:     m.State,
				IPPort:    idStr,
				Inc:       m.Inc,
				Heartbeat: m.Heartbeat,
			})
			continue
		}

		// Compute NodeID hash
		nodeID := membership.ComputeNodeID(ip, port, timestamp)

		memberList = append(memberList, MemberWithNodeID{
			NodeID:    nodeID,
			State:     m.State,
			IPPort:    fmt.Sprintf("%s:%d", ip, port),
			Inc:       m.Inc,
			Heartbeat: m.Heartbeat,
		})
	}

	// Sort by NodeID
	sort.Slice(memberList, func(i, j int) bool {
		return memberList[i].NodeID < memberList[j].NodeID
	})

	// Display sorted list
	fmt.Printf("%-20s %-12s %-25s %-8s %-6s\n", "NodeID", "State", "IP:Port", "Inc", "HB")
	fmt.Println(strings.Repeat("-", 75))

	for _, m := range memberList {
		fmt.Printf("%-20d %-12s %-25s %-8d %-6d\n",
			m.NodeID, m.State, m.IPPort, m.Inc, m.Heartbeat)
	}
}

func handleLeave(gossipNode *membership.GossipNode, loggerInstance *logger.Logger) {
	fmt.Println("Initiating graceful leave...")
	loggerInstance.Log("LEAVE_INITIATED", "Initiating graceful leave")

	if err := gossipNode.Leave(); err != nil {
		fmt.Printf("Error: failed to initiate leave: %v\n", err)
		loggerInstance.Log("LEAVE_ERROR", fmt.Sprintf("Failed to initiate leave: %v", err))
		return
	}

	fmt.Println("Leave initiated successfully")
	loggerInstance.Log("LEAVE_SUCCESS", "Leave initiated successfully")
}

func handleCreate(fileSystem *filesystem.FileSystem, localFilename string, hydfsFilename string, loggerInstance *logger.Logger) {
	// Read local file
	data, err := os.ReadFile(localFilename)
	if err != nil {
		fmt.Printf("Error reading local file '%s': %v\n", localFilename, err)
		loggerInstance.Log("CREATE_ERROR", fmt.Sprintf("Failed to read local file %s: %v", localFilename, err))
		return
	}

	// Create HyDFS file
	err = fileSystem.CreateFile(hydfsFilename, data)
	if err != nil {
		fmt.Printf("Error creating HyDFS file '%s': %v\n", hydfsFilename, err)
		loggerInstance.Log("CREATE_ERROR", fmt.Sprintf("Failed to create HyDFS file %s: %v", hydfsFilename, err))
	} else {
		fmt.Printf("Successfully created '%s' (%d bytes)\n", hydfsFilename, len(data))
		loggerInstance.Log("CREATE_SUCCESS", fmt.Sprintf("Successfully created %s (%d bytes)", hydfsFilename, len(data)))
	}
}

func handleGet(fileSystem *filesystem.FileSystem, hydfsFilename string, localFilename string, loggerInstance *logger.Logger) {
	// Get HyDFS file
	data, err := fileSystem.GetFile(hydfsFilename)
	if err != nil {
		fmt.Printf("Error getting HyDFS file '%s': %v\n", hydfsFilename, err)
		loggerInstance.Log("GET_ERROR", fmt.Sprintf("Failed to get HyDFS file %s: %v", hydfsFilename, err))
		return
	}

	// Write to local file
	err = os.WriteFile(localFilename, data, 0644)
	if err != nil {
		fmt.Printf("Error writing to local file '%s': %v\n", localFilename, err)
		loggerInstance.Log("GET_ERROR", fmt.Sprintf("Failed to write to local file %s: %v", localFilename, err))
		return
	}

	fmt.Printf("Successfully retrieved '%s' (%d bytes) -> '%s'\n", hydfsFilename, len(data), localFilename)
	loggerInstance.Log("GET_SUCCESS", fmt.Sprintf("Successfully retrieved %s (%d bytes) -> %s", hydfsFilename, len(data), localFilename))
}

func handleAppend(fileSystem *filesystem.FileSystem, localFilename string, hydfsFilename string, loggerInstance *logger.Logger) {
	// Read local file
	data, err := os.ReadFile(localFilename)
	if err != nil {
		fmt.Printf("Error reading local file '%s': %v\n", localFilename, err)
		loggerInstance.Log("APPEND_ERROR", fmt.Sprintf("Failed to read local file %s: %v", localFilename, err))
		return
	}

	// Append to HyDFS file
	err = fileSystem.AppendFile(hydfsFilename, data)
	if err != nil {
		fmt.Printf("Error appending to HyDFS file '%s': %v\n", hydfsFilename, err)
		loggerInstance.Log("APPEND_ERROR", fmt.Sprintf("Failed to append to HyDFS file %s: %v", hydfsFilename, err))
		return
	}

	fmt.Printf("Successfully appended '%s' (%d bytes) -> '%s'\n", localFilename, len(data), hydfsFilename)
	loggerInstance.Log("APPEND_SUCCESS", fmt.Sprintf("Successfully appended %s (%d bytes) -> %s", localFilename, len(data), hydfsFilename))
}

func handleMerge(fileSystem *filesystem.FileSystem, hydfsFilename string, loggerInstance *logger.Logger) {
	// Merge HyDFS file
	err := fileSystem.MergeFile(hydfsFilename)
	if err != nil {
		fmt.Printf("Error merging HyDFS file '%s': %v\n", hydfsFilename, err)
		loggerInstance.Log("MERGE_ERROR", fmt.Sprintf("Failed to merge HyDFS file %s: %v", hydfsFilename, err))
		return
	}

	fmt.Printf("Successfully merged '%s'\n", hydfsFilename)
	loggerInstance.Log("MERGE_SUCCESS", fmt.Sprintf("Successfully merged %s", hydfsFilename))
}

func handleGetFromReplica(fileSystem *filesystem.FileSystem, vmAddress string, hydfsFilename string, localFilename string, loggerInstance *logger.Logger) {
	// Get file directly from specified replica
	data, err := fileSystem.GetFileFromReplica(vmAddress, hydfsFilename)
	if err != nil {
		fmt.Printf("Error getting '%s' from replica %s: %v\n", hydfsFilename, vmAddress, err)
		loggerInstance.Log("GET_FROM_REPLICA_ERROR", fmt.Sprintf("Failed to get %s from replica %s: %v", hydfsFilename, vmAddress, err))
		return
	}

	// Write to local file
	err = os.WriteFile(localFilename, data, 0644)
	if err != nil {
		fmt.Printf("Error writing to local file '%s': %v\n", localFilename, err)
		loggerInstance.Log("GET_FROM_REPLICA_ERROR", fmt.Sprintf("Failed to write to local file %s: %v", localFilename, err))
		return
	}

	fmt.Printf("Successfully retrieved '%s' from replica %s (%d bytes) -> '%s'\n", hydfsFilename, vmAddress, len(data), localFilename)
	loggerInstance.Log("GET_FROM_REPLICA_SUCCESS", fmt.Sprintf("Successfully retrieved %s from replica %s (%d bytes) -> %s", hydfsFilename, vmAddress, len(data), localFilename))
}

func handleLs(fileSystem *filesystem.FileSystem, hydfsFilename string, loggerInstance *logger.Logger) {
	// List file locations
	locationInfo, err := fileSystem.ListFileLocations(hydfsFilename)
	if err != nil {
		fmt.Printf("Error listing locations for '%s': %v\n", hydfsFilename, err)
		loggerInstance.Log("LS_ERROR", fmt.Sprintf("Failed to list locations for %s: %v", hydfsFilename, err))
		return
	}

	// Display file information
	fmt.Printf("\nFile: %s\n", locationInfo.Filename)
	fmt.Printf("FileID: %d\n\n", locationInfo.FileID)

	// Only display replicas that actually have the file
	if len(locationInfo.StoredReplicas) == 0 {
		fmt.Println("File not found on any replica")
		loggerInstance.Log("LS_NO_REPLICAS", fmt.Sprintf("File %s not found on any replica", hydfsFilename))
		return
	}

	fmt.Println("Replicas storing this file:")
	for _, replica := range locationInfo.StoredReplicas {
		fmt.Printf("  NodeID: %-20d  Address: %s:%d\n",
			replica.NodeID, replica.IP, replica.Port)
	}

	fmt.Printf("\nSummary: %d/%d replicas have the file\n",
		len(locationInfo.StoredReplicas), len(locationInfo.IntendedReplicas))

	loggerInstance.Log("LS_SUCCESS", fmt.Sprintf("Listed locations for %s: %d/%d replicas have the file",
		hydfsFilename, len(locationInfo.StoredReplicas), len(locationInfo.IntendedReplicas)))
}

func handleListStore(fileSystem *filesystem.FileSystem, loggerInstance *logger.Logger) {
	// Get local store information
	storeInfo := fileSystem.ListLocalStore()

	// Display node information
	fmt.Printf("\nNode Information:\n")
	fmt.Printf("  NodeID: %d\n\n", storeInfo.SelfNodeID)

	// Display files
	if len(storeInfo.Files) == 0 {
		fmt.Println("Files stored on this node:")
		fmt.Println("  (no files stored)")
		loggerInstance.Log("LISTSTORE_SUCCESS", "Listed local store: 0 files")
		return
	}

	fmt.Println("Files stored on this node:")
	for i, file := range storeInfo.Files {
		fmt.Printf("  %d. %-30s  FileID: %d\n", i+1, file.Filename, file.FileID)
	}

	fmt.Printf("\nTotal: %d file(s) stored locally\n", len(storeInfo.Files))
	loggerInstance.Log("LISTSTORE_SUCCESS", fmt.Sprintf("Listed local store: %d files", len(storeInfo.Files)))
}

func handleMultiAppend(
	fileSystem *filesystem.FileSystem,
	hydfsFilename string,
	vmAddresses []string,
	localFilenames []string,
	loggerInstance *logger.Logger) {

	// Trigger multiappend
	err := fileSystem.MultiAppend(hydfsFilename, vmAddresses, localFilenames)
	if err != nil {
		fmt.Printf("Error triggering multiappend: %v\n", err)
		loggerInstance.Log("MULTIAPPEND_ERROR",
			fmt.Sprintf("Failed to trigger multiappend: %v", err))
		return
	}

	fmt.Printf("Triggered concurrent appends from %d VMs to '%s'\n",
		len(vmAddresses), hydfsFilename)
	fmt.Println("Note: Appends are executing asynchronously on target VMs")

	loggerInstance.Log("MULTIAPPEND_SUCCESS",
		fmt.Sprintf("Triggered %d concurrent appends to %s",
			len(vmAddresses), hydfsFilename))
}

func batchCreateFromDirectory(fs *filesystem.FileSystem, dir string, count int, logger *logger.Logger) {
	// Read all files in directory
	files, err := os.ReadDir(dir)
	if err != nil {
		fmt.Printf("Error reading directory '%s': %v\n", dir, err)
		logger.Log("BATCH_CREATE_ERROR", fmt.Sprintf("Failed to read directory %s: %v", dir, err))
		return
	}

	successCount := 0
	errorCount := 0
	uploadedCount := 0

	// Create each file in HyDFS
	for _, file := range files {
		if file.IsDir() {
			continue // Skip directories
		}

		// Check if we've reached the limit
		if count > 0 && uploadedCount >= count {
			break
		}

		localPath := fmt.Sprintf("%s/%s", dir, file.Name())
		hydfsFilename := file.Name()

		// Read local file
		data, err := os.ReadFile(localPath)
		if err != nil {
			fmt.Printf("Error reading file '%s': %v\n", localPath, err)
			logger.Log("BATCH_CREATE_FILE_ERROR", fmt.Sprintf("Failed to read file %s: %v", localPath, err))
			errorCount++
			continue
		}

		// Create file in HyDFS
		err = fs.CreateFile(hydfsFilename, data)
		if err != nil {
			fmt.Printf("Error creating HyDFS file '%s': %v\n", hydfsFilename, err)
			logger.Log("BATCH_CREATE_ERROR", fmt.Sprintf("Failed to create HyDFS file %s: %v", hydfsFilename, err))
			errorCount++
		} else {
			fmt.Printf("Created '%s' (%d bytes)\n", hydfsFilename, len(data))
			logger.Log("BATCH_CREATE_SUCCESS", fmt.Sprintf("Created %s (%d bytes)", hydfsFilename, len(data)))
			successCount++
		}

		uploadedCount++
	}

	fmt.Printf("\nBatch-create summary: %d succeeded, %d failed\n", successCount, errorCount)
	logger.Log("BATCH_CREATE_COMPLETE", fmt.Sprintf("Batch-create completed: %d succeeded, %d failed", successCount, errorCount))
}
