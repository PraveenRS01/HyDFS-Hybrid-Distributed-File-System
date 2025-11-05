#!/bin/bash

################################################################################
# Start HyDFS Nodes on All VMs
#
# This script:
# 1. Starts tmux sessions on all 10 VMs
# 2. VM 5901 runs as introducer
# 3. VMs 5902-5910 run as regular nodes
# 4. Each tmux session has a descriptive name
#
# Usage: ./start_all_nodes.sh
################################################################################

set -e

# ============================================================================
# CONFIGURATION
# ============================================================================

# VM Configuration
VMS=(
    "fa25-cs425-5901.cs.illinois.edu"
    "fa25-cs425-5902.cs.illinois.edu"
    "fa25-cs425-5903.cs.illinois.edu"
    "fa25-cs425-5904.cs.illinois.edu"
    "fa25-cs425-5905.cs.illinois.edu"
    "fa25-cs425-5906.cs.illinois.edu"
    "fa25-cs425-5907.cs.illinois.edu"
    "fa25-cs425-5908.cs.illinois.edu"
    "fa25-cs425-5909.cs.illinois.edu"
    "fa25-cs425-5910.cs.illinois.edu"
)

NETID="nk46"
HYDFS_DIR="/home/${NETID}/mp3/hydfs"
PORT=5000

# Introducer configuration
INTRODUCER_VM="${VMS[0]}"
INTRODUCER_HOST="fa25-cs425-5901.cs.illinois.edu"
INTRODUCER_PORT=5000

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

print_header() {
    echo -e "\n${BLUE}========================================${NC}"
    echo -e "${BLUE}$1${NC}"
    echo -e "${BLUE}========================================${NC}\n"
}

print_success() {
    echo -e "${GREEN}✓ $1${NC}"
}

print_error() {
    echo -e "${RED}✗ $1${NC}"
}

print_info() {
    echo -e "${YELLOW}→ $1${NC}"
}

# ============================================================================
# MAIN FUNCTIONS
# ============================================================================

# Kill any existing HyDFS processes
kill_existing_processes() {
    print_header "Cleaning up existing HyDFS processes"

    for vm in "${VMS[@]}"; do
        print_info "Checking ${vm}..."
        ssh -o StrictHostKeyChecking=no ${NETID}@${vm} "
            pkill -f 'hydfs' 2>/dev/null || true
            tmux kill-session -t hydfs 2>/dev/null || true
        " || true
        print_success "Cleaned ${vm}"
    done
}

# Start introducer node
start_introducer() {
    print_header "Starting Introducer Node"

    local vm="${VMS[0]}"

    print_info "Starting introducer on ${vm}"

    ssh -o StrictHostKeyChecking=no ${NETID}@${vm} "
        cd ${HYDFS_DIR}
        # Kill existing tmux session if it exists
        tmux kill-session -t hydfs 2>/dev/null || true

        # Generate hostname, timestamp and node ID on the remote VM
        HOSTNAME=\$(hostname -f)
        TIMESTAMP=\$(date +%s%N)
        NODE_ID=\"\${HOSTNAME}:${PORT}:\${TIMESTAMP}\"

        echo \"Starting with Node ID: \${NODE_ID}\"

        # Create new session
        tmux new-session -d -s hydfs -n introducer
        tmux send-keys -t hydfs:introducer \"./bin/hydfs -id=\${NODE_ID} -port=${PORT} -introducer=true\" C-m
    " 2>&1

    if [ $? -eq 0 ]; then
        print_success "Introducer started on ${vm}"
    else
        print_error "Failed to start introducer on ${vm}"
        exit 1
    fi
}

# Start regular nodes
start_regular_nodes() {
    print_header "Starting Regular Nodes"

    # Start nodes 2-10
    for i in {1..9}; do
        local vm="${VMS[$i]}"
        local node_name="node${i}"

        print_info "Starting ${node_name} on ${vm}"

        ssh -o StrictHostKeyChecking=no ${NETID}@${vm} "
            cd ${HYDFS_DIR}
            # Kill existing tmux session if it exists
            tmux kill-session -t hydfs 2>/dev/null || true

            # Generate hostname, timestamp and node ID on the remote VM
            HOSTNAME=\$(hostname -f)
            TIMESTAMP=\$(date +%s%N)
            NODE_ID=\"\${HOSTNAME}:${PORT}:\${TIMESTAMP}\"

            echo \"Starting with Node ID: \${NODE_ID}\"

            # Create new session
            tmux new-session -d -s hydfs -n ${node_name}
            tmux send-keys -t hydfs:${node_name} \"./bin/hydfs -id=\${NODE_ID} -port=${PORT} -introducer=false -introducer-host=${INTRODUCER_HOST} -introducer-port=${INTRODUCER_PORT}\" C-m
        " 2>&1

        if [ $? -eq 0 ]; then
            print_success "${node_name} started on ${vm}"
        else
            print_error "Failed to start ${node_name} on ${vm}"
        fi

        # Small delay to avoid overwhelming the introducer
        sleep 0.5
    done
}

# Verify all nodes are running
verify_nodes() {
    print_header "Verifying Nodes"

    local success_count=0

    for i in {0..9}; do
        local vm="${VMS[$i]}"

        print_info "Checking ${vm}..."

        # Check if tmux session exists and hydfs process is running
        result=$(ssh -o StrictHostKeyChecking=no ${NETID}@${vm} "
            if tmux has-session -t hydfs 2>/dev/null && pgrep -f 'bin/hydfs' >/dev/null; then
                echo 'RUNNING'
            else
                echo 'NOT_RUNNING'
            fi
        " 2>&1)

        if [[ "$result" == *"RUNNING"* ]]; then
            print_success "${vm}: HyDFS node is running"
            ((success_count++))
        else
            print_error "${vm}: HyDFS node is NOT running"
        fi
    done

    echo ""
    print_info "Total nodes running: ${success_count}/10"
}

# Display how to attach to tmux sessions
show_attach_commands() {
    print_header "How to Monitor Nodes"

    echo "To attach to a node's tmux session:"
    echo ""

    for i in {0..9}; do
        local vm="${VMS[$i]}"
        if [ $i -eq 0 ]; then
            echo -e "${YELLOW}Introducer:${NC}"
            echo "  ssh ${NETID}@${vm} -t 'tmux attach -t hydfs'"
        else
            echo -e "${YELLOW}Node ${i}:${NC}"
            echo "  ssh ${NETID}@${vm} -t 'tmux attach -t hydfs'"
        fi
    done

    echo ""
    echo "To detach from tmux: Press Ctrl+B, then D"
    echo ""
    echo "To kill all nodes: ./stop_all_nodes.sh"
}

# ============================================================================
# MAIN EXECUTION
# ============================================================================

main() {
    print_header "HyDFS Cluster Startup"
    echo -e "Total VMs: ${#VMS[@]}"
    echo -e "Introducer: ${INTRODUCER_VM}"
    echo -e "Port: ${PORT}"
    echo ""

    # Confirm before proceeding
    read -p "Start all nodes? (y/n) " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        print_info "Startup cancelled"
        exit 0
    fi

    # Run startup sequence
    kill_existing_processes
    sleep 2
    start_introducer
    sleep 3  # Give introducer time to start
    start_regular_nodes
    sleep 5  # Give nodes time to join
    verify_nodes
    show_attach_commands

    print_header "Startup Complete!"
    echo ""
    print_success "All nodes have been started"
    echo ""
    echo "Next steps:"
    echo "  1. Wait 5-10 seconds for membership to stabilize"
    echo "  2. Check membership: ssh ${NETID}@${VMS[1]} 'cd ${HYDFS_DIR} && echo list_mem_ids | nc localhost 5000'"
    echo "  3. Run demo tests: cd demo/tests/"
}

# Run main function
main
