.PHONY: all check web proto deepcopy

# Override the CLI version with make VERSION=1.2.3.
BIN_DIR ?= bin
VERSION ?=
LDFLAGS := $(if $(VERSION),-X xdts.io/mysql/cmd/xdts/app.version=$(VERSION))

all: web
	mkdir -p "$(BIN_DIR)"
	go build -trimpath -ldflags "$(LDFLAGS)" -o "$(BIN_DIR)/xdts" ./cmd/xdts

check:
	go vet ./...
	go test ./...
	cd web && npm run check

web:
	cd web && npm run build

proto:
	protoc --go_out=. --go_opt=module=xdts.io/mysql --go-grpc_out=. --go-grpc_opt=module=xdts.io/mysql $(sort $(wildcard proto/*/v*/*.proto))
	$(MAKE) deepcopy

deepcopy:
	go run ./internal/tools/protodeepcopy
	go -C internal/tools/deepcopy run .
