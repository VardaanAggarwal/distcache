.PHONY: build run test bench clean

build:
	go build -o bin/distcache-server ./cmd/server
	go build -o bin/distcache-cli ./cmd/cli

run: build
	./bin/distcache-server

test:
	go test -v -race ./internal/...

bench:
	go test -bench=. -benchmem ./internal/cache/

clean:
	rm -rf bin/
