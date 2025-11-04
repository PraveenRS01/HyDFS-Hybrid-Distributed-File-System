package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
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

	// Gossip configuration
	gossipInterval := flag.Duration("gossip-interval", 500*time.Millisecond, "Gossip interval")
	failTimeout := flag.Duration("fail-timeout", 2*time.Second, "Failure timeout")
	suspectTimeout := flag.Duration("suspect-timeout", 1*time.Second, "Suspect timeout")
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
	fmt.Println("Commands: join | list_mem | list_self | leave | quit | create <localfile> <remotefile> | get <remotefile> <localfile> | append <localfile> <remotefile> | merge <remotefile> | getfromreplica <VM_address> <remotefile> <localfile>")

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
				fmt.Println("Usage: create <localfile> <remotefile>")
				continue
			}
			localFile := parts[1]
			remoteFile := parts[2]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued create command: %s -> %s", localFile, remoteFile))
			handleCreate(fileSystem, localFile, remoteFile, loggerInstance)
		case "get":
			if len(parts) < 3 {
				fmt.Println("Usage: get <remotefile> <localfile>")
				continue
			}
			remoteFile := parts[1]
			localFile := parts[2]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued get command: %s -> %s", remoteFile, localFile))
			handleGet(fileSystem, remoteFile, localFile, loggerInstance)
		case "append":
			if len(parts) < 3 {
				fmt.Println("Usage: append <localfile> <remotefile>")
				continue
			}
			localFile := parts[1]
			remoteFile := parts[2]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued append command: %s -> %s", localFile, remoteFile))
			handleAppend(fileSystem, localFile, remoteFile, loggerInstance)
		case "merge":
			if len(parts) < 2 {
				fmt.Println("Usage: merge <remotefile>")
				continue
			}
			remoteFile := parts[1]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued merge command: %s", remoteFile))
			handleMerge(fileSystem, remoteFile, loggerInstance)
		case "getfromreplica":
			if len(parts) < 4 {
				fmt.Println("Usage: getfromreplica <VM_address> <remotefile> <localfile>")
				fmt.Println("Example: getfromreplica 127.0.0.1:5001 food1.txt local_food1.txt")
				fmt.Println("Example: getfromreplica 172.22.156.10:5000 food1.txt local_food1.txt")
				continue
			}
			vmAddress := parts[1]
			remoteFile := parts[2]
			localFile := parts[3]
			loggerInstance.Log("CLI_COMMAND", fmt.Sprintf("User issued getfromreplica command: %s from %s -> %s", remoteFile, vmAddress, localFile))
			handleGetFromReplica(fileSystem, vmAddress, remoteFile, localFile, loggerInstance)
		case "quit":
			loggerInstance.Log("CLI_COMMAND", "User issued quit command")
			fmt.Println("Exiting...")
			return
		default:
			loggerInstance.Log("CLI_ERROR", fmt.Sprintf("Unknown command: %s", command))
			fmt.Printf("Unknown command: %s\n", command)
			fmt.Println("Available commands: join | list_mem | list_self | leave | quit | create <localfile> <remotefile> | get <remotefile> <localfile> | append <localfile> <remotefile> | merge <remotefile> | getfromreplica <VM_address> <remotefile> <localfile>")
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

func handleCreate(fileSystem *filesystem.FileSystem, localFile string, remoteFile string, loggerInstance *logger.Logger) {
	// Read local file
	data, err := os.ReadFile(localFile)
	if err != nil {
		fmt.Printf("Error reading local file '%s': %v\n", localFile, err)
		loggerInstance.Log("CREATE_ERROR", fmt.Sprintf("Failed to read local file %s: %v", localFile, err))
		return
	}

	// Create remote file
	err = fileSystem.CreateFile(remoteFile, data)
	if err != nil {
		fmt.Printf("Error creating remote file '%s': %v\n", remoteFile, err)
		loggerInstance.Log("CREATE_ERROR", fmt.Sprintf("Failed to create remote file %s: %v", remoteFile, err))
	} else {
		fmt.Printf("Successfully created '%s' (%d bytes)\n", remoteFile, len(data))
		loggerInstance.Log("CREATE_SUCCESS", fmt.Sprintf("Successfully created %s (%d bytes)", remoteFile, len(data)))
	}
}

func handleGet(fileSystem *filesystem.FileSystem, remoteFile string, localFile string, loggerInstance *logger.Logger) {
	// Get remote file
	data, err := fileSystem.GetFile(remoteFile)
	if err != nil {
		fmt.Printf("Error getting remote file '%s': %v\n", remoteFile, err)
		loggerInstance.Log("GET_ERROR", fmt.Sprintf("Failed to get remote file %s: %v", remoteFile, err))
		return
	}

	// Write to local file
	err = os.WriteFile(localFile, data, 0644)
	if err != nil {
		fmt.Printf("Error writing to local file '%s': %v\n", localFile, err)
		loggerInstance.Log("GET_ERROR", fmt.Sprintf("Failed to write to local file %s: %v", localFile, err))
		return
	}

	fmt.Printf("Successfully retrieved '%s' (%d bytes) -> '%s'\n", remoteFile, len(data), localFile)
	loggerInstance.Log("GET_SUCCESS", fmt.Sprintf("Successfully retrieved %s (%d bytes) -> %s", remoteFile, len(data), localFile))
}

func handleAppend(fileSystem *filesystem.FileSystem, localFile string, remoteFile string, loggerInstance *logger.Logger) {
	// Read local file
	data, err := os.ReadFile(localFile)
	if err != nil {
		fmt.Printf("Error reading local file '%s': %v\n", localFile, err)
		loggerInstance.Log("APPEND_ERROR", fmt.Sprintf("Failed to read local file %s: %v", localFile, err))
		return
	}

	// Append to remote file
	err = fileSystem.AppendFile(remoteFile, data)
	if err != nil {
		fmt.Printf("Error appending to remote file '%s': %v\n", remoteFile, err)
		loggerInstance.Log("APPEND_ERROR", fmt.Sprintf("Failed to append to remote file %s: %v", remoteFile, err))
		return
	}

	fmt.Printf("Successfully appended '%s' (%d bytes) -> '%s'\n", localFile, len(data), remoteFile)
	loggerInstance.Log("APPEND_SUCCESS", fmt.Sprintf("Successfully appended %s (%d bytes) -> %s", localFile, len(data), remoteFile))
}

func handleMerge(fileSystem *filesystem.FileSystem, remoteFile string, loggerInstance *logger.Logger) {
	// Merge remote file
	err := fileSystem.MergeFile(remoteFile)
	if err != nil {
		fmt.Printf("Error merging remote file '%s': %v\n", remoteFile, err)
		loggerInstance.Log("MERGE_ERROR", fmt.Sprintf("Failed to merge remote file %s: %v", remoteFile, err))
		return
	}

	fmt.Printf("Successfully merged '%s'\n", remoteFile)
	loggerInstance.Log("MERGE_SUCCESS", fmt.Sprintf("Successfully merged %s", remoteFile))
}

func handleGetFromReplica(fileSystem *filesystem.FileSystem, vmAddress string, remoteFile string, localFile string, loggerInstance *logger.Logger) {
	// Get file directly from specified replica
	data, err := fileSystem.GetFileFromReplica(vmAddress, remoteFile)
	if err != nil {
		fmt.Printf("Error getting '%s' from replica %s: %v\n", remoteFile, vmAddress, err)
		loggerInstance.Log("GET_FROM_REPLICA_ERROR", fmt.Sprintf("Failed to get %s from replica %s: %v", remoteFile, vmAddress, err))
		return
	}

	// Write to local file
	err = os.WriteFile(localFile, data, 0644)
	if err != nil {
		fmt.Printf("Error writing to local file '%s': %v\n", localFile, err)
		loggerInstance.Log("GET_FROM_REPLICA_ERROR", fmt.Sprintf("Failed to write to local file %s: %v", localFile, err))
		return
	}

	fmt.Printf("Successfully retrieved '%s' from replica %s (%d bytes) -> '%s'\n", remoteFile, vmAddress, len(data), localFile)
	loggerInstance.Log("GET_FROM_REPLICA_SUCCESS", fmt.Sprintf("Successfully retrieved %s from replica %s (%d bytes) -> %s", remoteFile, vmAddress, len(data), localFile))
}
