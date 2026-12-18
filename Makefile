BINS := bin/node bin/miniraftctl
PEERS := n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003

.PHONY: all build test vet run ctl demo dashboard clean

all: build

build: $(BINS)

bin/node: $(wildcard cmd/node/*.go) raft/*.go store/*.go
	go build -o $@ ./cmd/node

bin/miniraftctl: cmd/miniraftctl/*.go
	go build -o $@ ./cmd/miniraftctl

test:
	go test ./... -race -count=1 -timeout 240s

vet:
	go vet ./...

run: build
	@mkdir -p data
	@./bin/node -id n1 -peers "$(PEERS)" -data ./data & echo "n1 pid $$!"
	@./bin/node -id n2 -peers "$(PEERS)" -data ./data & echo "n2 pid $$!"
	@./bin/node -id n3 -peers "$(PEERS)" -data ./data & echo "n3 pid $$!"
	@sleep 1
	@./bin/miniraftctl status

ctl: build
	@./bin/miniraftctl $(ARGS)

demo: build
	@bash scripts/demo.sh

dashboard:
	@echo "open http://127.0.0.1:7001/ (or :7002, :7003)"

clean:
	rm -rf bin data
