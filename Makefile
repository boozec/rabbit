BINARY_NAME=rabbit

GOCMD=go
GOBUILD=$(GOCMD) build
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test

BUILD_DIR=bin

MAIN_PACKAGE=./main.go

# Build the application
build:
	$(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME) $(MAIN_PACKAGE)

# Run tests
test:
	$(GOTEST) -v -race ./...

# Regenerate the Go code from the protobuf definition
# Needs protoc, protoc-gen-go and protoc-gen-go-grpc
proto:
	protoc -I proto/rabbit/v1 \
		--go_out=pkg/rabbitpb --go_opt=paths=source_relative \
		--go-grpc_out=pkg/rabbitpb --go-grpc_opt=paths=source_relative \
		rabbit.proto

# Clean build artifacts
clean:
	$(GOCLEAN)
	rm -rf $(BUILD_DIR)

# Run the application
run:
	$(GOBUILD) -o $(BUILD_DIR)/$(BINARY_NAME) $(MAIN_PACKAGE)
	./$(BUILD_DIR)/$(BINARY_NAME)

# Default target
.DEFAULT_GOAL := build

# Phony targets
.PHONY: build proto test clean run

