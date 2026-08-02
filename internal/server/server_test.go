package server

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/VardaanAggarwal/distcache/internal/cache"
)

func TestServer_TCPCommands(t *testing.T) {
	c := cache.New(cache.DefaultConfig())
	srv := New(c, 0) // system selects free port

	// Pick a random available port
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	srv.listener = ln
	port := ln.Addr().(*net.TCPAddr).Port

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.handleConnection(conn)
		}
	}()
	defer srv.Stop()

	// Connect TCP client
	conn, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatalf("failed to connect to test server: %v", err)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)

	// Test PING
	conn.Write([]byte("PING\n"))
	resp, _ := reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+PONG" {
		t.Errorf("expected +PONG, got %s", resp)
	}

	// Test SET
	conn.Write([]byte("SET key1 hello\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+OK" {
		t.Errorf("expected +OK, got %s", resp)
	}

	// Test GET
	conn.Write([]byte("GET key1\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != "$hello" {
		t.Errorf("expected $hello, got %s", resp)
	}

	// Test DEL
	conn.Write([]byte("DEL key1\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != "+OK" {
		t.Errorf("expected +OK, got %s", resp)
	}

	// Test GET missing
	conn.Write([]byte("GET key1\n"))
	resp, _ = reader.ReadString('\n')
	if strings.TrimSpace(resp) != "(nil)" {
		t.Errorf("expected (nil), got %s", resp)
	}
}
