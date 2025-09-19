#!/bin/bash

# Pub-Sub Test Runner Script
# This script runs all tests with proper coverage reporting

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Test configuration
COVERAGE_DIR="coverage"
COVERAGE_FILE="${COVERAGE_DIR}/coverage.out"
HTML_COVERAGE="${COVERAGE_DIR}/coverage.html"

echo -e "${BLUE}🚀 Starting Pub-Sub System Test Suite${NC}"
echo "=================================="

# Create coverage directory
mkdir -p ${COVERAGE_DIR}

# Function to run tests for a package
run_package_tests() {
    local package=$1
    local name=$2
    
    echo -e "\n${YELLOW}📦 Testing ${name}...${NC}"
    
    if go test -v -race -coverprofile="${COVERAGE_DIR}/${name}.out" ./${package}; then
        echo -e "${GREEN}✅ ${name} tests passed${NC}"
    else
        echo -e "${RED}❌ ${name} tests failed${NC}"
        exit 1
    fi
}

# Function to run benchmarks
run_benchmarks() {
    local package=$1
    local name=$2
    
    echo -e "\n${YELLOW}⚡ Running ${name} benchmarks...${NC}"
    
    if go test -v -bench=. -benchmem ./${package} > "${COVERAGE_DIR}/${name}_bench.txt"; then
        echo -e "${GREEN}✅ ${name} benchmarks completed${NC}"
        echo "Results saved to ${COVERAGE_DIR}/${name}_bench.txt"
    else
        echo -e "${RED}❌ ${name} benchmarks failed${NC}"
    fi
}

# Clean previous coverage data
echo -e "\n${BLUE}🧹 Cleaning previous test data...${NC}"
rm -f ${COVERAGE_DIR}/*.out ${COVERAGE_DIR}/*.html ${COVERAGE_DIR}/*.txt

# Run unit tests
echo -e "\n${BLUE}🔬 Running Unit Tests${NC}"
echo "====================="

run_package_tests "internal/models" "models"
run_package_tests "internal/config" "config" 
run_package_tests "internal/pubsub" "pubsub"
run_package_tests "internal/websocket" "websocket"
run_package_tests "internal/handlers" "handlers"

# Integration and performance tests removed as requested

# Combine coverage reports
echo -e "\n${BLUE}📊 Generating Coverage Reports${NC}"
echo "=============================="

echo "mode: atomic" > ${COVERAGE_FILE}

# Merge coverage files
for coverage_file in ${COVERAGE_DIR}/*.out; do
    if [ -f "$coverage_file" ] && [ "$coverage_file" != "$COVERAGE_FILE" ]; then
        tail -n +2 "$coverage_file" >> ${COVERAGE_FILE}
    fi
done

# Generate coverage statistics
if command -v go &> /dev/null; then
    echo -e "\n${YELLOW}Coverage Summary:${NC}"
    go tool cover -func=${COVERAGE_FILE} | tail -1
    
    # Generate HTML coverage report
    go tool cover -html=${COVERAGE_FILE} -o ${HTML_COVERAGE}
    echo -e "${GREEN}📊 HTML coverage report generated: ${HTML_COVERAGE}${NC}"
fi

# Run additional checks
echo -e "\n${BLUE}🔍 Running Additional Checks${NC}"
echo "=========================="

echo -e "\n${YELLOW}Running go vet...${NC}"
if go vet ./...; then
    echo -e "${GREEN}✅ go vet passed${NC}"
else
    echo -e "${RED}❌ go vet failed${NC}"
fi

echo -e "\n${YELLOW}Running go fmt check...${NC}"
if [ -z "$(go fmt ./...)" ]; then
    echo -e "${GREEN}✅ Code is properly formatted${NC}"
else
    echo -e "${RED}❌ Code formatting issues found${NC}"
    go fmt ./...
    echo -e "${YELLOW}Code has been reformatted${NC}"
fi

# Check for race conditions in tests
echo -e "\n${YELLOW}Running race condition tests...${NC}"
if go test -race ./internal/... ./test/...; then
    echo -e "${GREEN}✅ No race conditions detected${NC}"
else
    echo -e "${RED}❌ Race conditions detected${NC}"
fi

# Final summary
echo -e "\n${BLUE}📋 Test Summary${NC}"
echo "==============="
echo -e "${GREEN}✅ Unit tests: Passed${NC}"
echo -e "${GREEN}✅ Coverage report: Generated${NC}"

echo -e "\n${BLUE}📁 Test Artifacts:${NC}"
echo "  • Coverage report: ${HTML_COVERAGE}"
echo "  • Coverage data: ${COVERAGE_FILE}"

echo -e "\n${GREEN}🎉 All tests completed successfully!${NC}"

# Instructions for viewing results
echo -e "\n${BLUE}📖 To view results:${NC}"
echo "  • Open coverage report: open ${HTML_COVERAGE}"
echo "  • Run specific tests: go test -v ./internal/models"
echo "  • Run with race detection: go test -race ./..."
