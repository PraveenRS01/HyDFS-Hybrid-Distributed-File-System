#!/bin/bash

################################################################################
# Setup Kaggle Credentials on All VMs
#
# This script helps set up Kaggle API credentials on all VMs.
# You need to have your kaggle.json file ready.
#
# To get kaggle.json:
# 1. Go to https://www.kaggle.com/
# 2. Click on your profile picture → Account
# 3. Scroll to API section → Create New API Token
# 4. Download kaggle.json
#
# Usage: ./setup_kaggle_credentials.sh <path_to_kaggle.json>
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

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
NC='\033[0m'

# ============================================================================
# FUNCTIONS
# ============================================================================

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
# MAIN
# ============================================================================

if [ $# -ne 1 ]; then
    echo "Usage: $0 <path_to_kaggle.json>"
    echo ""
    echo "Example: $0 ~/Downloads/kaggle.json"
    exit 1
fi

KAGGLE_JSON="$1"

if [ ! -f "$KAGGLE_JSON" ]; then
    print_error "File not found: $KAGGLE_JSON"
    exit 1
fi

print_info "Setting up Kaggle credentials on all VMs..."
echo ""

for vm in "${VMS[@]}"; do
    print_info "Setting up ${vm}..."

    ssh -o StrictHostKeyChecking=no "${NETID}@${vm}" "
        mkdir -p ~/.kaggle
        chmod 700 ~/.kaggle
    " 2>/dev/null

    scp -o StrictHostKeyChecking=no "$KAGGLE_JSON" "${NETID}@${vm}:~/.kaggle/kaggle.json" &>/dev/null

    ssh -o StrictHostKeyChecking=no "${NETID}@${vm}" "
        chmod 600 ~/.kaggle/kaggle.json
    " 2>/dev/null

    if [ $? -eq 0 ]; then
        print_success "Credentials set up on ${vm}"
    else
        print_error "Failed to set up credentials on ${vm}"
    fi
done

echo ""
print_success "Kaggle credentials setup complete!"
print_info "You can now run: ./initial_setup.sh"
