#!/bin/bash

################################################################################
# Stop All HyDFS Nodes
#
# This script stops all HyDFS processes and tmux sessions on all VMs
#
# Usage: ./stop_all_nodes.sh
################################################################################

set -e

# ============================================================================
# CONFIGURATION
# ============================================================================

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

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# ============================================================================
# MAIN
# ============================================================================

echo -e "\n${BLUE}========================================${NC}"
echo -e "${BLUE}Stopping All HyDFS Nodes${NC}"
echo -e "${BLUE}========================================${NC}\n"

for vm in "${VMS[@]}"; do
    echo -e "${YELLOW}→ Stopping processes on ${vm}...${NC}"

    ssh -o StrictHostKeyChecking=no ${NETID}@${vm} "
        # Kill HyDFS processes
        pkill -f 'bin/hydfs' 2>/dev/null || true

        # Kill tmux sessions
        tmux kill-session -t hydfs 2>/dev/null || true

        echo 'Stopped'
    " 2>/dev/null

    echo -e "${GREEN}✓ Stopped ${vm}${NC}"
done

echo ""
echo -e "${GREEN}✓ All nodes stopped successfully${NC}"
echo ""
