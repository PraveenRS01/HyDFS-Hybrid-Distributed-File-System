#!/bin/bash

# Script to generate meaningful English text files for merge testing
# Base file: 128KiB, Append files: 4KiB and 32KiB

set -e

echo "=== Generating Meaningful English Text Files ==="
echo ""

# Create test directory
mkdir -p test_merge_files

# Function to generate meaningful English text
generate_english_text() {
    local target_size=$1
    local output_file=$2

    # Sample English text (repeated to fill size)
    local text="The distributed file system implements a sophisticated merge algorithm that combines multiple append operations into a single coherent file. This process involves several phases including metadata collection from all replicas, union and sorting of append entries by timestamp, distribution of merged metadata to all replicas, verification of append file existence across replicas, transfer of missing files between replicas, reconstruction of the complete file by concatenating base file with all appends in order, detection of concurrent append operations that may have occurred during the merge process, and finally distribution of clean metadata to all replicas. The system ensures strong consistency guarantees through quorum-based replication where N equals three replicas, W equals two for write quorum, and R equals two for read quorum. This configuration provides tolerance for up to two simultaneous failures while maintaining data integrity and availability. The coordinator node initiates merge operations and waits for acknowledgments from all three replicas before declaring success. Each replica independently processes reconstruction requests by reading the base file, reading all append files in sorted order, concatenating them together, writing the reconstructed file back to disk, and cleaning up the individual append files. The merge operation is synchronous from the coordinator perspective, meaning the CLI command blocks until all replicas complete their work. This design ensures that users receive confirmation only after the merge has fully completed across all replicas in the system. Performance characteristics depend on several factors including the number of append operations, the size of append data, the initial base file size, network latency between nodes, and disk IO performance on each replica. The system logs detailed metrics about reconstruction time, number of appends processed, and total file size after merge completion. These metrics enable analysis of merge performance under varying workloads and system conditions. "

    local current_size=0
    rm -f "$output_file"

    while [ $current_size -lt $target_size ]; do
        echo -n "$text" >> "$output_file"
        current_size=$(stat -f%z "$output_file" 2>/dev/null || stat -c%s "$output_file" 2>/dev/null)
    done

    # Trim to exact size
    dd if="$output_file" of="${output_file}.tmp" bs=1 count=$target_size 2>/dev/null
    mv "${output_file}.tmp" "$output_file"

    local final_size=$(stat -f%z "$output_file" 2>/dev/null || stat -c%s "$output_file" 2>/dev/null)
    echo "  ✓ Created $output_file ($final_size bytes)"
}

# Generate base file (128KiB = 131072 bytes)
echo "Generating base file (128KiB)..."
generate_english_text 131072 "test_merge_files/base_128KB.txt"
echo ""

# Generate append file 1 (4KiB = 4096 bytes)
echo "Generating append file 1 (4KiB)..."
cat > temp_append1.txt << 'EOF'
This is the first append operation to the distributed file. It contains additional data that will be merged with the base file during the merge phase. The append operation uses a unique timestamp-based identifier to ensure proper ordering when multiple clients perform concurrent appends. Each append is independently written to all replica nodes using quorum-based writes. The system maintains strong consistency by requiring acknowledgments from at least two out of three replicas before confirming success to the client. This append demonstrates the 4KiB size category for performance testing. The merge algorithm will process this append along with others, sort them by timestamp, and reconstruct a complete unified file across all replicas in the distributed system.
EOF
generate_english_text 4096 "test_merge_files/append1_4KB.txt" < temp_append1.txt
rm -f temp_append1.txt
echo ""

# Generate append file 2 (32KiB = 32768 bytes)
echo "Generating append file 2 (32KiB)..."
cat > temp_append2.txt << 'EOF'
This is the second append operation demonstrating the 32KiB size category. The larger append size tests the system behavior with more substantial data additions. When multiple clients append concurrently to the same file, the distributed file system must coordinate these operations carefully. Each append receives a unique identifier composed of the client ID and a monotonically increasing timestamp. This ensures total ordering of appends from the same client while allowing concurrent appends from different clients to be merged deterministically. The merge coordinator collects metadata from all three replicas, identifying all append operations that have been applied. It then performs a union operation on the append entries, using the append ID to deduplicate entries that appear in multiple replicas. The resulting set of unique appends is sorted by client timestamp in ascending order, creating a deterministic global ordering. This sorted list becomes the authoritative append sequence that all replicas will use during reconstruction. The coordinator distributes this merged metadata to all replicas, ensuring they all have the same view of which appends to process and in what order. Before reconstruction begins, the system verifies that all replicas have access to all required append files. If any append file is missing from a replica, the coordinator facilitates direct peer-to-peer transfer from a replica that has the file to the replica that needs it. Once all files are in place, reconstruction proceeds on all replicas simultaneously. Each replica reads its base file, then reads each append file in the sorted order, concatenating the data together to form the complete merged file. The new merged file replaces the old base file, and all append files are deleted. Finally, the metadata is updated to reflect the clean state with an empty append list, ready for future append operations.
EOF
generate_english_text 32768 "test_merge_files/append2_32KB.txt" < temp_append2.txt
rm -f temp_append2.txt
echo ""

# Summary
echo "=== File Generation Complete ==="
echo ""
echo "Files created in test_merge_files/:"
ls -lh test_merge_files/
echo ""
echo "To use these files for testing:"
echo "  1. Create base file:   create test_merge_files/base_128KB.txt myfile"
echo "  2. Append file 1:      append test_merge_files/append1_4KB.txt myfile"
echo "  3. Append file 2:      append test_merge_files/append2_32KB.txt myfile"
echo "  4. Merge:              merge myfile"
echo "  5. Second merge:       merge myfile  (for experiment iv)"
echo ""
