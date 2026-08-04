package cluster

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/VardaanAggarwal/distcache/internal/cache"
	"github.com/VardaanAggarwal/distcache/internal/server"
)

// testNode is a distcache server running on a real port for integration tests.
type testNode struct {
	addr string
	srv  *server.Server
}

// startNodes boots n servers on free ports and returns them with their addresses.
func startNodes(t *testing.T, n int) ([]*testNode, []string) {
	t.Helper()

	nodes := make([]*testNode, 0, n)
	addrs := make([]string, 0, n)

	for i := 0; i < n; i++ {
		port := freePort(t)
		c := cache.New(cache.DefaultConfig())
		srv := server.New(c, port)

		go func() { _ = srv.Start() }()

		addr := fmt.Sprintf("127.0.0.1:%d", port)
		waitForListen(t, addr)

		nodes = append(nodes, &testNode{addr: addr, srv: srv})
		addrs = append(addrs, addr)
	}

	t.Cleanup(func() {
		for _, n := range nodes {
			n.srv.Stop()
		}
	})

	return nodes, addrs
}

// freePort asks the kernel for an unused port, avoiding collisions between
// parallel test runs on a shared machine.
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return port
}

func waitForListen(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("server at %s never came up", addr)
}

// directGet reads a key straight from one node, bypassing the cluster client, so
// tests can assert where a value physically landed.
func directGet(t *testing.T, addr, key string) (string, bool) {
	t.Helper()

	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer conn.Close()

	nc := &nodeConn{addr: addr, conn: conn, reader: bufio.NewReader(conn)}

	resp, err := nc.roundTripLocked(fmt.Sprintf("GET %s\n", key))
	if err != nil {
		t.Fatalf("direct GET from %s: %v", addr, err)
	}

	val, found, err := parseValue(resp)
	if err != nil {
		t.Fatalf("parse reply from %s: %v", addr, err)
	}
	return val, found
}

func TestGetNodesReturnsDistinctPhysicalNodes(t *testing.T) {
	ring := NewHashRing(150)
	for _, n := range []string{"a:1", "b:2", "c:3", "d:4"} {
		ring.AddNode(n)
	}

	replicas, ok := ring.GetNodes("some-key", 3)
	if !ok {
		t.Fatal("GetNodes returned not-ok on a populated ring")
	}
	if len(replicas) != 3 {
		t.Fatalf("want 3 replicas, got %d: %v", len(replicas), replicas)
	}

	seen := map[string]bool{}
	for _, r := range replicas {
		if seen[r] {
			t.Fatalf("duplicate physical node in replica set: %v", replicas)
		}
		seen[r] = true
	}

	// The primary must agree with the single-node lookup.
	primary, _ := ring.GetNode("some-key")
	if replicas[0] != primary {
		t.Fatalf("primary mismatch: GetNode=%s GetNodes[0]=%s", primary, replicas[0])
	}
}

func TestGetNodesClampsToClusterSize(t *testing.T) {
	ring := NewHashRing(150)
	ring.AddNode("only:1")
	ring.AddNode("second:2")

	replicas, ok := ring.GetNodes("k", 5)
	if !ok {
		t.Fatal("GetNodes returned not-ok")
	}
	if len(replicas) != 2 {
		t.Fatalf("want replica set clamped to 2, got %d: %v", len(replicas), replicas)
	}
}

func TestSetReplicatesToAllReplicas(t *testing.T) {
	_, addrs := startNodes(t, 3)

	cfg := DefaultConfig()
	cfg.ProbeInterval = 0 // deterministic: no background prober during assertions
	client, err := NewClusterClient(addrs, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	defer client.Close()

	if err := client.Set("user:42", "vardaan", 0); err != nil {
		t.Fatalf("set: %v", err)
	}

	replicas := client.ReplicasFor("user:42")
	if len(replicas) != 3 {
		t.Fatalf("want 3 replicas, got %v", replicas)
	}

	for _, addr := range replicas {
		val, found := directGet(t, addr, "user:42")
		if !found {
			t.Errorf("replica %s is missing the key", addr)
			continue
		}
		if val != "vardaan" {
			t.Errorf("replica %s has %q, want %q", addr, val, "vardaan")
		}
	}
}

func TestGetFailsOverWhenPrimaryDies(t *testing.T) {
	nodes, addrs := startNodes(t, 3)

	cfg := DefaultConfig()
	cfg.ProbeInterval = 0
	client, err := NewClusterClient(addrs, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	defer client.Close()

	if err := client.Set("session:abc", "token-xyz", 0); err != nil {
		t.Fatalf("set: %v", err)
	}

	// Kill whichever node is the primary for this key.
	primary := client.ReplicasFor("session:abc")[0]
	for _, n := range nodes {
		if n.addr == primary {
			n.srv.Stop()
		}
	}

	val, found, err := client.Get("session:abc")
	if err != nil {
		t.Fatalf("get after primary death: %v", err)
	}
	if !found {
		t.Fatal("key lost after primary died — replication did not save the read")
	}
	if val != "token-xyz" {
		t.Fatalf("got %q, want %q", val, "token-xyz")
	}
}

func TestWriteSucceedsWithQuorumWhileNodeDown(t *testing.T) {
	nodes, addrs := startNodes(t, 3)

	cfg := DefaultConfig()
	cfg.ProbeInterval = 0
	cfg.WriteQuorum = 1
	client, err := NewClusterClient(addrs, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	defer client.Close()

	nodes[0].srv.Stop()

	if err := client.Set("k1", "v1", 0); err != nil {
		t.Fatalf("set with one node down should still meet quorum 1: %v", err)
	}

	val, found, err := client.Get("k1")
	if err != nil || !found || val != "v1" {
		t.Fatalf("get after degraded write: val=%q found=%v err=%v", val, found, err)
	}
}

func TestReadRepairRestoresMissingReplica(t *testing.T) {
	_, addrs := startNodes(t, 3)

	cfg := DefaultConfig()
	cfg.ProbeInterval = 0
	cfg.ReadRepair = true
	client, err := NewClusterClient(addrs, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	defer client.Close()

	if err := client.Set("repair:me", "value", 0); err != nil {
		t.Fatalf("set: %v", err)
	}

	replicas := client.ReplicasFor("repair:me")
	primary := replicas[0]

	// Delete only from the primary, simulating a replica that missed the write.
	nc := newNodeConn(primary)
	if _, err := nc.send("DEL repair:me\n"); err != nil {
		t.Fatalf("direct delete on primary: %v", err)
	}
	nc.close()

	if _, found := directGet(t, primary, "repair:me"); found {
		t.Fatal("setup failed: key still on primary after direct delete")
	}

	// This read falls through to a replica and should trigger repair.
	val, found, err := client.Get("repair:me")
	if err != nil || !found || val != "value" {
		t.Fatalf("fallback read: val=%q found=%v err=%v", val, found, err)
	}

	// Repair runs asynchronously; poll rather than sleeping a fixed duration.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, found := directGet(t, primary, "repair:me"); found {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("primary was never repaired after a fallback read")
}

func TestProbeRestoresRecoveredNode(t *testing.T) {
	nodes, addrs := startNodes(t, 3)

	cfg := DefaultConfig()
	cfg.ProbeInterval = 50 * time.Millisecond
	client, err := NewClusterClient(addrs, cfg)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	defer client.Close()

	dead := nodes[0]
	dead.srv.Stop()

	// Force the client to notice: a read touching the node marks it unhealthy.
	_, _, _ = client.Get("anything")
	waitForHealthyCount(t, client, 2)

	// Bring the same address back up with a fresh server.
	port := portOf(t, dead.addr)
	c := cache.New(cache.DefaultConfig())
	revived := server.New(c, port)
	go func() { _ = revived.Start() }()
	t.Cleanup(revived.Stop)
	waitForListen(t, dead.addr)

	waitForHealthyCount(t, client, 3)
}

func waitForHealthyCount(t *testing.T, c *ClusterClient, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(c.HealthyNodes()) == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("healthy node count never reached %d (currently %v)", want, c.HealthyNodes())
}

func portOf(t *testing.T, addr string) int {
	t.Helper()
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split %s: %v", addr, err)
	}
	var port int
	if _, err := fmt.Sscanf(portStr, "%d", &port); err != nil {
		t.Fatalf("parse port %q: %v", portStr, err)
	}
	return port
}
