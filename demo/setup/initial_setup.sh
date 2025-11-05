#!/bin/bash

################################################################################
# HyDFS Initial VM Setup Script
#
# This script performs the following:
# 1. Creates/cleans the MP3 directory on all VMs
# 2. Downloads and extracts the text dataset (business_[1-20].txt)
# 3. SCPs the code (internal/, cmd/, go.mod) to all VMs
# 4. Builds the binary on each VM
#
# Usage: ./initial_setup.sh
################################################################################

set -e  # Exit on error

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

# NetID - change this to your NetID
NETID="nk46"

# Directory Configuration
REMOTE_BASE_DIR="/home/${NETID}/mp3"
REMOTE_DATA_DIR="${REMOTE_BASE_DIR}/data"
REMOTE_CODE_DIR="${REMOTE_BASE_DIR}/hydfs"

# Local Configuration (current repo)
LOCAL_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# Dataset Configuration
KAGGLE_DATASET="jensenbaxter/10dataset-text-document-classification"
DATASET_FILES=("business_1.txt" "business_2.txt" "business_3.txt" "business_4.txt" "business_5.txt"
               "business_6.txt" "business_7.txt" "business_8.txt" "business_9.txt" "business_10.txt"
               "business_11.txt" "business_12.txt" "business_13.txt" "business_14.txt" "business_15.txt"
               "business_16.txt" "business_17.txt" "business_18.txt" "business_19.txt" "business_20.txt")

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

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

# Check if VM is reachable
check_vm_reachable() {
    local vm=$1
    if ping -c 1 -W 2 "$vm" &> /dev/null; then
        return 0
    else
        return 1
    fi
}

# Execute command on remote VM
run_on_vm() {
    local vm=$1
    local cmd=$2
    ssh -o StrictHostKeyChecking=no -o ConnectTimeout=10 "${NETID}@${vm}" "$cmd"
}

# ============================================================================
# MAIN FUNCTIONS
# ============================================================================

# Step 1: Clean and create directories on all VMs
setup_directories() {
    print_header "Step 1: Setting up directories on all VMs"

    for vm in "${VMS[@]}"; do
        print_info "Setting up directories on ${vm}..."

        if ! check_vm_reachable "$vm"; then
            print_error "${vm} is not reachable. Skipping..."
            continue
        fi

        # Clean up if exists and recreate
        run_on_vm "$vm" "
            if [ -d '${REMOTE_BASE_DIR}' ]; then
                echo 'Cleaning existing directory...'
                rm -rf '${REMOTE_BASE_DIR}'
            fi
            mkdir -p '${REMOTE_DATA_DIR}'
            mkdir -p '${REMOTE_CODE_DIR}'
            echo 'Directories created successfully'
        "

        if [ $? -eq 0 ]; then
            print_success "Directories set up on ${vm}"
        else
            print_error "Failed to set up directories on ${vm}"
        fi
    done
}

# Step 2: Download dataset on all VMs
download_dataset() {
    print_header "Step 2: Downloading dataset on all VMs"

    print_info "Dataset URL: https://www.kaggle.com/datasets/${KAGGLE_DATASET}"
    print_info "Required files: business_[1-20].txt"
    echo ""

    for vm in "${VMS[@]}"; do
        print_info "Downloading dataset on ${vm}..."

        if ! check_vm_reachable "$vm"; then
            print_error "${vm} is not reachable. Skipping..."
            continue
        fi

        # Download and extract dataset
        run_on_vm "$vm" "
            cd '${REMOTE_DATA_DIR}'

            # Install pip if not present
            if ! python3 -m pip --version &> /dev/null; then
                echo 'Installing pip...'
                python3 -m ensurepip --user &> /dev/null
            fi

            # Install kaggle CLI
            echo 'Installing Kaggle CLI...'
            python3 -m pip install --user kaggle &> /dev/null

            # Add to PATH
            export PATH=\$PATH:\$HOME/.local/bin

            # Download dataset (requires ~/.kaggle/kaggle.json to be set up)
            echo 'Downloading dataset from Kaggle...'
            kaggle datasets download -d ${KAGGLE_DATASET} -p . --unzip 2>&1 | tail -5

            # Move business files from subdirectory to main directory
            if [ -d 'business' ]; then
                echo 'Moving business files 1-20 to data directory...'
                for i in {1..20}; do
                    mv business/business_\${i}.txt . 2>/dev/null || true
                done
                # Clean up other files and directories
                rm -rf business entertainment food graphics historical medical politics space sport technologie 2>/dev/null || true
            fi

            # Verify all business files exist
            missing_files=0
            for i in {1..20}; do
                if [ ! -f \"business_\${i}.txt\" ]; then
                    echo \"Missing: business_\${i}.txt\"
                    ((missing_files++))
                fi
            done

            if [ \$missing_files -eq 0 ]; then
                echo 'All 20 business files present'
            else
                echo \"Warning: \$missing_files files missing\"
                exit 1
            fi
        "

        if [ $? -eq 0 ]; then
            print_success "Dataset downloaded on ${vm}"
        else
            print_error "Failed to download dataset on ${vm}"
            print_info "Make sure Kaggle credentials are set up on ${vm} (~/.kaggle/kaggle.json)"
        fi
    done
}

# Step 3: SCP code to all VMs
deploy_code() {
    print_header "Step 3: Deploying code to all VMs"

    print_info "Deploying from: ${LOCAL_REPO_ROOT}"
    print_info "Deploying: internal/, cmd/, go.mod"
    echo ""

    # Verify local files exist
    if [ ! -d "${LOCAL_REPO_ROOT}/internal" ] || [ ! -d "${LOCAL_REPO_ROOT}/cmd" ] || [ ! -f "${LOCAL_REPO_ROOT}/go.mod" ]; then
        print_error "Required files not found in ${LOCAL_REPO_ROOT}"
        exit 1
    fi

    for vm in "${VMS[@]}"; do
        print_info "Deploying code to ${vm}..."

        if ! check_vm_reachable "$vm"; then
            print_error "${vm} is not reachable. Skipping..."
            continue
        fi

        # SCP directories and go.mod
        scp -o StrictHostKeyChecking=no -o ConnectTimeout=10 -r \
            "${LOCAL_REPO_ROOT}/internal" \
            "${LOCAL_REPO_ROOT}/cmd" \
            "${LOCAL_REPO_ROOT}/go.mod" \
            "${NETID}@${vm}:${REMOTE_CODE_DIR}/" &> /dev/null

        if [ $? -eq 0 ]; then
            print_success "Code deployed to ${vm}"
        else
            print_error "Failed to deploy code to ${vm}"
        fi
    done
}

# Step 4: Build binary on all VMs
build_binary() {
    print_header "Step 4: Building binary on all VMs"

    for vm in "${VMS[@]}"; do
        print_info "Building binary on ${vm}..."

        if ! check_vm_reachable "$vm"; then
            print_error "${vm} is not reachable. Skipping..."
            continue
        fi

        # Build the binary
        run_on_vm "$vm" "
            cd '${REMOTE_CODE_DIR}'

            # Check if Go is installed
            if ! command -v go &> /dev/null; then
                echo 'Error: Go is not installed'
                exit 1
            fi

            echo 'Building HyDFS binary...'
            mkdir -p bin
            go build -o bin/hydfs cmd/hydfs/main.go

            if [ -f 'bin/hydfs' ]; then
                echo 'Binary built successfully'
                ls -lh bin/hydfs
            else
                echo 'Build failed'
                exit 1
            fi
        "

        if [ $? -eq 0 ]; then
            print_success "Binary built on ${vm}"
        else
            print_error "Failed to build binary on ${vm}"
        fi
    done
}

# Verification step
verify_setup() {
    print_header "Step 5: Verifying setup on all VMs"

    local total_success=0
    local total_vms=${#VMS[@]}

    for vm in "${VMS[@]}"; do
        print_info "Verifying ${vm}..."

        if ! check_vm_reachable "$vm"; then
            print_error "${vm} is not reachable. Skipping..."
            continue
        fi

        # Run verification checks
        result=$(run_on_vm "$vm" "
            # Check directories exist
            [ -d /home/${NETID}/mp3/data ] || exit 1
            [ -d /home/${NETID}/mp3/hydfs/internal ] || exit 1
            [ -d /home/${NETID}/mp3/hydfs/cmd ] || exit 1

            # Check files exist
            [ -f /home/${NETID}/mp3/hydfs/go.mod ] || exit 1
            [ -f /home/${NETID}/mp3/hydfs/bin/hydfs ] || exit 1

            # Check dataset files
            missing=0
            for i in {1..20}; do
                [ -f /home/${NETID}/mp3/data/business_\${i}.txt ] || ((missing++))
            done

            if [ \$missing -eq 0 ]; then
                echo 'SUCCESS'
            else
                echo \"PARTIAL: Missing \$missing dataset files\"
            fi
        " 2>&1)

        if [[ "$result" == *"SUCCESS"* ]]; then
            print_success "${vm}: All checks passed"
            ((total_success++))
        else
            print_error "${vm}: Verification failed - $result"
        fi
    done

    echo ""
    print_header "Setup Summary"
    echo -e "Total VMs: ${total_vms}"
    echo -e "Successfully set up: ${GREEN}${total_success}${NC}"
    echo -e "Failed: ${RED}$((total_vms - total_success))${NC}"

    if [ $total_success -eq $total_vms ]; then
        print_success "All VMs set up successfully!"
        return 0
    else
        print_error "Some VMs failed setup. Please check the logs above."
        return 1
    fi
}

# ============================================================================
# MAIN EXECUTION
# ============================================================================

main() {
    print_header "HyDFS Initial VM Setup"
    echo -e "Target VMs: ${#VMS[@]}"
    echo -e "Base directory: ${REMOTE_BASE_DIR}"
    echo -e "NetID: ${NETID}"
    echo ""

    # Confirm before proceeding
    read -p "Proceed with setup? (y/n) " -n 1 -r
    echo
    if [[ ! $REPLY =~ ^[Yy]$ ]]; then
        print_info "Setup cancelled"
        exit 0
    fi

    # Run setup steps
    setup_directories
    download_dataset
    deploy_code
    build_binary
    verify_setup

    if [ $? -eq 0 ]; then
        print_header "Setup Complete!"
        echo -e "Next steps:"
        echo -e "  1. Start VMs using: ./demo/setup/start_all_vms.sh"
        echo -e "  2. Run tests using scripts in demo/tests/"
        exit 0
    else
        print_error "Setup completed with errors. Please review above."
        exit 1
    fi
}

# Run main function
main
