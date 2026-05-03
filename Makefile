BIN_DIR  := bin
PKG      := ./...
LDFLAGS  := -s -w
GO       ?= go

.PHONY: all build run test lint vet tidy clean

all: build

build:
	mkdir -p $(BIN_DIR)
	$(GO) build -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/adbswitcher ./cmd/adbswitcher
	$(GO) build -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/adbctl      ./cmd/adbctl

run: build
	$(BIN_DIR)/adbswitcher --config configs/example.yaml

test:
	$(GO) test -race -count=1 $(PKG)

vet:
	$(GO) vet $(PKG)

lint: vet
	@command -v staticcheck >/dev/null 2>&1 && staticcheck $(PKG) || echo "staticcheck not installed; skipping"

tidy:
	$(GO) mod tidy

clean:
	rm -rf $(BIN_DIR) dist
