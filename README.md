# HyDFS - Hybrid Distributed File System

A fault-tolerant distributed file system with quorum-based replication, gossip-style membership, and eventual consistency guarantees.

---

## **Overview**

HyDFS is a distributed file system built for CS425 (Distributed Systems) that provides:
- **Fault Tolerance**: Survives up to 2 simultaneous node failures
- **Quorum-Based Replication**: W=2, R=2, N=3 for write/read guarantees
- **Eventual Consistency**: Automatic background merge reconciles divergent replicas
- **Decentralized Architecture**: Gossip-based failure detection with consistent hashing for replica placement

---

## **Design**

### **Architecture Components**

#### 1. **Membership & Failure Detection**
- **Gossip Protocol**: SWIM-style failure detector with configurable suspicion mode
- **Heartbeat Mechanism**: Periodic gossiping with exponential backoff
- **Failure Detection**: Configurable timeouts (T_fail, T_suspect, T_cleanup)
- **Ring Topology**: 64-bit consistent hash ring for deterministic replica placement

#### 2. **File Replication & Routing**
- **Consistent Hashing**: Files and nodes mapped to same 64-bit ring space (SHA1)
- **Replica Selection**: 3 consecutive successors (clockwise) on the ring
- **Quorum Writes (W=2)**: File operations complete when 2 out of 3 replicas acknowledge
- **Quorum Reads (R=2)**: Read from 2 replicas to ensure latest data

#### 3. **File Operations**
- **CREATE**: Upload a file to HyDFS with quorum-based replication
- **GET**: Retrieve file from any quorum of replicas
- **APPEND**: Append data to existing file with per-client ordering guarantees
- **MERGE**: Reconcile divergent replicas by timestamp-ordered append consolidation

#### 4. **Consistency Model**
- **Write Consistency**: Quorum writes ensure at least 2 replicas have data before ACK
- **Read Consistency**: Quorum reads ensure intersection with latest write
- **Eventual Consistency**: Background merge service automatically reconciles appends
- **Per-Client Ordering**: Appends from same client are ordered by timestamp

#### 5. **Automatic Re-Replication**
- **Failure Response**: Detects under-replicated files when nodes fail
- **Proactive Repair**: Automatically creates new replicas to maintain N=3
- **Best-Effort**: Re-replication continues even if some operations fail

#### 6. **Background Merge Service**
- **Automatic Triggering**: Scans for files with pending appends every 10 seconds
- **Primary-Only Execution**: Only the first replica triggers merge (prevents duplicates)
- **Time Threshold**: Waits 30 seconds after last append before merging (avoids merging "hot" files)
- **Merge Coordination**: File-level locking prevents concurrent merge operations

---

## **Project Structure**

```
cs425-mp3-hydfs/
├── cmd/
│   └── hydfs/
│       └── main.go              # CLI entry point
├── internal/
│   ├── filesystem/
│   │   ├── filesystem.go        # Main filesystem coordinator
│   │   ├── create.go            # CREATE operation
│   │   ├── get.go               # GET operation
│   │   ├── append.go            # APPEND operation
│   │   ├── merge.go             # MERGE operation & background service
│   │   ├── replicate.go         # Replica synchronization
│   │   ├── rereplication.go     # Automatic re-replication service
│   │   ├── handler.go           # RPC request handler
│   │   ├── rpc.go               # RPC client
│   │   ├── storage.go           # Local disk storage
│   │   └── types.go             # Message types
│   ├── membership/
│   │   └── gossip.go            # Gossip protocol implementation
│   ├── network/
│   │   ├── tcp.go               # TCP server (file operations)
│   │   └── udp.go               # UDP server (membership)
│   ├── routing/
│   │   └── routing.go           # Consistent hashing
│   └── logger/
│       └── logger.go            # Structured logging
├── storage/                      # Local file storage (per-node)
├── logs/                         # Operation logs
└── testfiles/                    # Test input files
```

---

## **Quick Setup**

### **Prerequisites**
- Go 1.24.3 or higher
- Multiple VMs or local ports for testing

### **Build**
```bash
go build -o hydfs ./cmd/hydfs
```

### **Starting Nodes**

#### **1. Start Introducer (First Node)**
```bash
./hydfs -id 127.0.0.1:5001:$(date +%s) -port 5001 -introducer
```

Then type `join` to start the gossip protocol.

#### **2. Join Additional Nodes**
On separate terminals or VMs:
```bash
# Node 2
./hydfs -id 127.0.0.1:5002:$(date +%s) -port 5002 -introducer-host 127.0.0.1 -introducer-port 5001

# Node 3
./hydfs -id 127.0.0.1:5003:$(date +%s) -port 5003 -introducer-host 127.0.0.1 -introducer-port 5001

# Node 4
./hydfs -id 127.0.0.1:5004:$(date +%s) -port 5004 -introducer-host 127.0.0.1 -introducer-port 5001
```

Each node will start and prompt:
```
> join
```
Type `join` to connect to the cluster.

---

## **Automated VM Setup (Using Setup Scripts)**

For deploying HyDFS on multiple VMs (e.g., 10 VMs in a cluster), use the provided automation scripts in `demo/setup/`.

### **Prerequisites**
- SSH access to all VMs
- Go installed on all VMs
- Kaggle account (for downloading test dataset)

### **Step 1: Setup Kaggle Credentials**

First, get your Kaggle API credentials:
1. Go to [https://www.kaggle.com/](https://www.kaggle.com/)
2. Click profile picture → Account → API → Create New API Token
3. Download `kaggle.json`

Then deploy credentials to all VMs:
```bash
./demo/setup/setup_kaggle_credentials.sh ~/Downloads/kaggle.json
```

**What this does:**
- Creates `~/.kaggle/` directory on all VMs
- Copies your `kaggle.json` to each VM
- Sets proper permissions (600)

### **Step 2: Initial Setup**

Deploy code and dataset to all VMs:
```bash
./demo/setup/initial_setup.sh
```

**What this script does:**
1. **Creates directories** on all VMs (`/home/<netid>/mp3/data`, `/home/<netid>/mp3/hydfs`)
2. **Downloads dataset** (business_1.txt through business_20.txt) from Kaggle on each VM
3. **Deploys code** (internal/, cmd/, go.mod) via SCP to all VMs
4. **Builds binary** (`bin/hydfs`) on each VM
5. **Verifies setup** by checking all files and directories exist

**Before running:**
- Edit the script to set your `NETID` (line 36)
- Edit the `VMS` array with your VM hostnames (lines 22-33)

**Output:** Setup summary showing success/failure for each VM

### **Step 3: Start All Nodes**

Start HyDFS on all VMs:
```bash
./demo/setup/start_all_nodes.sh
```

**What this script does:**
1. **Kills existing processes** (cleanup)
2. **Starts introducer** on VM1 in a tmux session
3. **Starts regular nodes** on VM2-VM10 in tmux sessions
4. **Verifies** all nodes are running
5. **Displays** commands to attach to each node's tmux session

**Configuration:**
- VM1 (fa25-cs425-5901) runs as introducer
- VM2-VM10 run as regular nodes
- Each node runs on port 5000 (UDP) and 6000 (TCP)
- Each node runs in a detached tmux session named `hydfs`

**After startup:**
Wait 5-10 seconds for membership to stabilize, then nodes are ready for operations.

### **Step 4: Monitor Nodes**

Attach to any node's tmux session:
```bash
# Introducer (VM1)
ssh <netid>@fa25-cs425-5901.cs.illinois.edu -t 'tmux attach -t hydfs'

# Regular node (VM2)
ssh <netid>@fa25-cs425-5902.cs.illinois.edu -t 'tmux attach -t hydfs'
```

**Tmux commands:**
- `Ctrl+B, D` - Detach from session (node keeps running)
- `Ctrl+C` - Stop node
- Type `join` in each node to join the cluster
- Type `list_mem` to see all cluster members

### **Step 5: Stop All Nodes**

Stop HyDFS on all VMs:
```bash
./demo/setup/stop_all_nodes.sh
```

**What this does:**
- Kills all `hydfs` processes on all VMs
- Terminates all `hydfs` tmux sessions
- Clean shutdown

---

## **Typical Workflow (Multi-VM Deployment)**

```bash
# One-time setup (first deployment)
./demo/setup/setup_kaggle_credentials.sh ~/Downloads/kaggle.json
./demo/setup/initial_setup.sh

# Start cluster
./demo/setup/start_all_nodes.sh

# Attach to introducer and join
ssh <netid>@fa25-cs425-5901.cs.illinois.edu -t 'tmux attach -t hydfs'
> join    # Type this in the tmux session

# Attach to other nodes and join them too
ssh <netid>@fa25-cs425-5902.cs.illinois.edu -t 'tmux attach -t hydfs'
> join

# ... repeat for all nodes ...

# Detach from tmux (Ctrl+B, then D)
# Now all nodes are running and joined

# Run operations from any node
ssh <netid>@fa25-cs425-5902.cs.illinois.edu -t 'tmux attach -t hydfs'
> create /home/<netid>/mp3/data/business_1.txt file1.txt
> list_mem
> get file1.txt output.txt

# Stop cluster when done
./demo/setup/stop_all_nodes.sh
```

---

## **Operations**

### **Membership Commands**

| Command | Description |
|---------|-------------|
| `join` | Join the cluster and start gossip protocol |
| `list_mem` | List all members with their status (ALIVE, SUSPECTED, FAILED) |
| `list_self` | Display this node's ID |
| `leave` | Gracefully leave the cluster |
| `quit` | Exit the program |

### **File Operations**

| Command | Syntax | Description |
|---------|--------|-------------|
| **CREATE** | `create <localfile> <HyDFSfilename>` | Upload local file to HyDFS |
| **GET** | `get <HyDFSfilename> <localfile>` | Download HyDFS file to local path |
| **APPEND** | `append <localfile> <HyDFSfilename>` | Append local file contents to HyDFS file |
| **MERGE** | `merge <HyDFSfilename>` | Manually trigger merge operation |

### **Demo Operations (Testing & Debugging)**

| Command | Syntax | Description |
|---------|--------|-------------|
| **ls** | `ls <HyDFSfilename>` | List all VM addresses (with NodeIDs) storing this file; shows FileID |
| **liststore** | `liststore` | List all HyDFS files stored on this VM with their FileIDs and VM's NodeID |
| **getfromreplica** | `getfromreplica <VMaddress> <HyDFSfilename> <localfile>` | Fetch file directly from a specific replica (bypasses quorum) |
| **list_mem_ids** | `list_mem_ids` | List all members with their NodeIDs sorted by NodeID |
| **multiappend** | `multiappend <HyDFSfilename> <VM1,VM2,...> <localfile1,localfile2,...>` | Trigger concurrent appends from multiple VMs simultaneously |

**When to use demo operations:**
- **`ls`**: Verify replica placement, check if file exists on expected nodes, inspect before/after re-replication
- **`liststore`**: Check what files are stored locally, verify storage distribution across cluster
- **`getfromreplica`**: Verify specific replica's file content, debug inconsistencies between replicas
- **`list_mem_ids`**: View NodeID assignments for debugging consistent hashing and replica selection
- **`multiappend`**: Test concurrent append handling and eventual consistency guarantees

### **Example Workflow**

```bash
# Node 1: Create a file
> create testfiles/data.txt myfile.txt
Successfully created 'myfile.txt' (1024 bytes)

# Node 2: Retrieve the file
> get myfile.txt output/myfile.txt
Successfully retrieved 'myfile.txt' (1024 bytes) -> 'output/myfile.txt'

# Node 3: Append to the file
> append testfiles/append1.txt myfile.txt
Successfully appended 'testfiles/append1.txt' (512 bytes) -> 'myfile.txt'

# Node 4: Append from another client (concurrent)
> append testfiles/append2.txt myfile.txt
Successfully appended 'testfiles/append2.txt' (256 bytes) -> 'myfile.txt'

# Wait for automatic background merge (30 seconds) or trigger manually:
> merge myfile.txt
Successfully merged 'myfile.txt'

# Retrieve merged file
> get myfile.txt output/merged.txt
Successfully retrieved 'myfile.txt' (1792 bytes) -> 'output/merged.txt'
```

### **Demo Operations Examples**

```bash
# Check where a file is replicated
> ls myfile.txt
File: myfile.txt (FileID: 12345678901234567)
Replicas:
  - NodeID: 1111111111111111, Address: 127.0.0.1:5001
  - NodeID: 2222222222222222, Address: 127.0.0.1:5003
  - NodeID: 3333333333333333, Address: 127.0.0.1:5005

# List files stored on current VM
> liststore
VM NodeID: 2222222222222222
Files stored locally:
  - myfile.txt (FileID: 12345678901234567)
  - data.txt (FileID: 98765432109876543)

# Get file directly from a specific replica (debugging)
> getfromreplica 127.0.0.1:5003 myfile.txt debug_output.txt
Successfully retrieved 'myfile.txt' from 127.0.0.1:5003 (1792 bytes)

# View membership with NodeIDs (sorted)
> list_mem_ids
NodeID               State        IP:Port                  Inc      HB
--------------------------------------------------------------------------------
1111111111111111     ALIVE        127.0.0.1:5001          0        42
2222222222222222     ALIVE        127.0.0.1:5003          0        38
3333333333333333     ALIVE        127.0.0.1:5005          0        41

# Trigger concurrent appends from multiple VMs (testing concurrency)
> multiappend testfile.txt 127.0.0.1:5001,127.0.0.1:5003,127.0.0.1:5005 local1.txt,local2.txt,local3.txt
Triggered concurrent appends:
  - 127.0.0.1:5001 appending local1.txt
  - 127.0.0.1:5003 appending local2.txt
  - 127.0.0.1:5005 appending local3.txt
MultiAppend operation initiated successfully

# After multiappend, verify merge reconciled all appends
> merge testfile.txt
> get testfile.txt merged_output.txt
# Check that merged file contains all three appends in order
```

---

## **Consistency Guarantees**

### **Write Guarantees**
- ✅ **Quorum Write (W=2)**: CREATE/APPEND completes when 2 out of 3 replicas acknowledge
- ✅ **Per-Client Ordering**: Multiple appends from the same client are ordered by timestamp
- ✅ **Durability**: Data persisted to disk on replicas before ACK

### **Read Guarantees**
- ✅ **Quorum Read (R=2)**: GET reads from 2 replicas
- ✅ **Read-After-Write**: W + R > N guarantees intersection with latest write

### **Failure Guarantees**
- ✅ **2-Failure Tolerance**: System operational with up to 2 simultaneous failures
- ✅ **Automatic Detection**: Gossip protocol detects failures within T_fail (2 seconds)
- ✅ **Automatic Re-Replication**: Under-replicated files are re-replicated within 10 seconds

### **Consistency Model**
- ✅ **Eventual Consistency**: Background merge reconciles divergent replicas
- ✅ **Deterministic Ordering**: Appends ordered globally by client timestamp
- ✅ **Concurrent Append Safety**: Multiple clients can append simultaneously; merge reconciles

---

## **Testing Guidelines**

### **1. Basic Operations Test**
```bash
# Terminal 1 (Node 5001)
./hydfs -id 127.0.0.1:5001:$(date +%s) -port 5001 -introducer
> join
> create testfiles/test.txt file1.txt

# Terminal 2 (Node 5002)
./hydfs -id 127.0.0.1:5002:$(date +%s) -port 5002 -introducer-host 127.0.0.1 -introducer-port 5001
> join
> get file1.txt output/file1.txt
```

### **2. Concurrent Append Test**
```bash
# From multiple nodes simultaneously:
> append testfiles/append1.txt shared.txt
> append testfiles/append2.txt shared.txt
> append testfiles/append3.txt shared.txt

# Wait 30 seconds for automatic merge or trigger manually:
> merge shared.txt

# Verify merged file contains all appends
> get shared.txt output/merged_shared.txt
```

### **3. Failure Detection Test**
```bash
# Start 4 nodes (5001, 5002, 5003, 5004)
# Create file on node 5001
> create testfiles/data.txt replicated.txt

# Check membership on all nodes
> list_mem

# Kill node 5002 (Ctrl+C)
# Wait 2 seconds for failure detection
# Check membership again - node 5002 should be FAILED

# Re-replication will automatically trigger to restore N=3
```

### **4. Background Merge Test**
```bash
# Node 1: Create base file
> create testfiles/base.txt appendtest.txt

# Node 2: Append (do NOT merge)
> append testfiles/data1.txt appendtest.txt

# Node 3: Append (do NOT merge)
> append testfiles/data2.txt appendtest.txt

# Wait 30 seconds - background merge will trigger automatically
# Check logs for "AUTO_MERGE_TRIGGER" and "MERGE_SUCCESS"

# Retrieve file - should contain all appends in order
> get appendtest.txt output/auto_merged.txt
```

### **5. Checking Logs**
Each node creates a log file in `logs/<nodeID>.log`:
```bash
# View node logs
tail -f logs/127.0.0.1:5001:*.log | grep -E "(CREATE|GET|APPEND|MERGE|FAILURE|REREPLICATION)"
```

### **6. Using Demo Operations for Testing**
```bash
# Test 1: Verify replica placement after create
> create testfiles/test.txt hydfs_test.txt
> ls hydfs_test.txt
# Verify 3 replicas are created

# Test 2: Check local storage on each VM
> liststore
# Verify files are distributed across cluster

# Test 3: Verify consistency across replicas
> getfromreplica 127.0.0.1:5001 hydfs_test.txt replica1.txt
> getfromreplica 127.0.0.1:5002 hydfs_test.txt replica2.txt
> diff replica1.txt replica2.txt
# Should be identical before any appends

# Test 4: Test concurrent appends with multiappend
> multiappend shared.txt 127.0.0.1:5001,127.0.0.1:5002,127.0.0.1:5003 data1.txt,data2.txt,data3.txt
# Wait 30 seconds for background merge
> getfromreplica 127.0.0.1:5001 shared.txt merged1.txt
> getfromreplica 127.0.0.1:5002 shared.txt merged2.txt
> diff merged1.txt merged2.txt
# Should be identical after merge

# Test 5: Check NodeID to verify consistent hashing
> list_mem_ids
# Use NodeIDs to manually verify replica selection matches consistent hashing algorithm
```

---

## **Configuration Parameters**

### **Membership Protocol**
- `--gossip-interval`: How often to gossip (default: 500ms)
- `--fail-timeout`: Time before marking node FAILED (default: 2s)
- `--suspect-timeout`: Time before marking node SUSPECTED (default: 1s)
- `--cleanup-timeout`: Time before removing FAILED nodes (default: 3s)
- `--gossip-fanout`: Number of peers to gossip to (default: 3)
- `--suspicion`: Enable suspicion mode (default: true)

### **File System**
- **Quorum**: N=3, W=2, R=2 (hardcoded for 2-failure tolerance)
- **Background Merge Interval**: 10 seconds
- **Merge Time Threshold**: 30 seconds after last append
- **Re-Replication Scan Interval**: 10 seconds

### **Network**
- **UDP Port**: Gossip protocol (specified by `--port`)
- **TCP Port**: File operations (UDP port + 1000)

---

## **Key Features**

### **1. Consistent Hashing**
Files and nodes are hashed into a 64-bit ring space using SHA1. Replicas are the 3 consecutive successors of the file's hash position on the ring.

### **2. Quorum-Based Replication**
- **N=3**: Total replicas per file
- **W=2**: Write quorum (success requires 2 ACKs)
- **R=2**: Read quorum (reads from 2 replicas)
- **Guarantees**: W + R > N ensures read-after-write consistency

### **3. Background Merge**
- **Purpose**: Reconcile divergent replicas after concurrent appends
- **Algorithm**: Union all append entries → Sort by timestamp → Reconstruct file → Cleanup
- **Triggering**: Only primary replica, only if >30s since last append
- **Coordination**: File-level locks prevent concurrent merges

### **4. Automatic Re-Replication**
- **Trigger**: Routing table changes (node failures/joins)
- **Detection**: Compares intended vs. actual replicas
- **Action**: Copies files to new replicas to restore N=3

### **5. Per-Client Ordering**
- **ClientID**: Includes VM address and timestamp for global uniqueness
- **AppendID**: `{fileID}_{clientID}_{timestamp}`
- **Ordering**: Merge sorts appends by timestamp within each ClientID

---
