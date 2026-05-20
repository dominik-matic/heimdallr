PATH := $(PATH):$(shell go env GOPATH)/bin
PROTO_DIR = api/proto
PROTO_FILES := $(shell find api/proto -name "*.proto")
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")
LDFLAGS := -X main.Version=$(VERSION)

.PHONY: build install-tools proto run clean

build:
	go build -ldflags "$(LDFLAGS)" -o heimdallr ./cmd/heimdallr

install-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1

proto:
	protoc -I $(PROTO_DIR) --go_out=. --go-grpc_out=. $(PROTO_FILES)

run: build
	./heimdallr

clean:
	rm -f heimdallr
