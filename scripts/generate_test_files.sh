#!/bin/bash

# Script to generate test files for HyDFS re-replication testing
# 5 different sizes (64KB, 128KB, 256KB, 512KB, 1MB) x 100 files each = 500 total

set -e  # Exit on error

echo "=== Generating Test Files for HyDFS ==="
echo ""

# Create main test_files directory
mkdir -p test_files

# Function to generate files for a given size
generate_files() {
    local size_name=$1
    local size_bytes=$2
    local dir="test_files/${size_name}"

    # Create size-specific directory
    mkdir -p "$dir"

    echo "Generating ${size_name} files (${size_bytes} bytes each, 100 files)..."

    for i in $(seq -f "%03g" 1 100); do
        filename="${dir}/file_${size_name}_${i}.txt"

        # Generate random data file
        dd if=/dev/urandom of="$filename" bs=$size_bytes count=1 2>/dev/null

        # Print progress every 10 files
        if [ $((10#$i % 10)) -eq 0 ]; then
            echo "  Progress: $i/100 files created"
        fi
    done

    echo "  ✓ Completed ${size_name} (100 files)"
    echo ""
}

# Generate files for each size
generate_files "64KB" 65536
generate_files "128KB" 131072
generate_files "256KB" 262144
generate_files "512KB" 524288
generate_files "1MB" 1048576

# Summary
echo "=== Generation Complete ==="
echo ""
echo "Directory structure:"
echo "test_files/"
for size_name in "64KB" "128KB" "256KB" "512KB" "1MB"; do
    count=$(ls test_files/${size_name}/*.txt 2>/dev/null | wc -l | tr -d ' ')
    echo "  ├── ${size_name}/ ($count files)"
done

echo ""
echo "File count per size:"
for size_name in "64KB" "128KB" "256KB" "512KB" "1MB"; do
    count=$(ls test_files/${size_name}/*.txt 2>/dev/null | wc -l | tr -d ' ')
    echo "  ${size_name}: $count files"
done

total=$(find test_files/ -name "*.txt" | wc -l | tr -d ' ')
echo ""
echo "Total files generated: $total"
echo ""

# Calculate total size
total_size=$(du -sh test_files/ | awk '{print $1}')
echo "Total dataset size: $total_size"
echo ""
echo "Files are ready for upload to HyDFS!"
echo ""
echo "To upload all files from a size directory:"
echo "  ./bin/hydfs -id=\"127.0.0.1:5011:\$(date +%s)\" -port=5011 \\"
echo "      -introducer-port=5001 -auto-join -batch-create test_files/64KB"
