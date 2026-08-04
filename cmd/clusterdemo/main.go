// Command clusterdemo boots a 3-node distcache cluster in one process and walks
// through replication, failover, read repair and node recovery.
//
// It exists because the cluster layer is otherwise only exercised by tests, and
// "here is a passing test" is a weaker demonstration than "watch this survive me
// killing a node".
//
//	go run ./cmd/clusterdemo
package main

import (
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/VardaanAggarwal/distcache/internal/cache"
	"github.com/VardaanAggarwal/distcache/internal/cluster"
	"github.com/VardaanAggarwal/distcache/internal/server"
)

const nodeCount = 3

type node struct {
	addr string
	port int
	srv  *server.Server
}

func main() {
	log.SetFlags(0)
	log.SetOutput(os.Stdout)

	nodes := startCluster(nodeCount)
	defer stopAll(nodes)

	addrs := make([]string, 0, len(nodes))
	for _, n := range nodes {
		addrs = append(addrs, n.addr)
	}

	cfg := cluster.DefaultConfig()
	cfg.ReplicationFactor = 3
	cfg.WriteQuorum = 1
	cfg.ProbeInterval = 500 * time.Millisecond

	client, err := cluster.NewClusterClient(addrs, cfg)
	if err != nil {
		log.Fatalf("cluster client: %v", err)
	}
	defer client.Close()

	fmt.Printf("\ncluster up: %v  (replication factor %d, write quorum %d)\n",
		addrs, cfg.ReplicationFactor, cfg.WriteQuorum)

	step(1, "Write a key — it lands on every replica")
	const key, value = "session:abc123", "user-42-token"
	if err := client.Set(key, value, 60); err != nil {
		log.Fatalf("set: %v", err)
	}
	replicas := client.ReplicasFor(key)
	fmt.Printf("   SET %s = %q (ttl 60s)\n", key, value)
	fmt.Printf("   replica set (ring order): %v\n", replicas)
	for _, addr := range replicas {
		fmt.Printf("     %s -> %s\n", addr, describe(addr, key))
	}

	step(2, "Kill the primary — reads fail over to a replica")
	primary := replicas[0]
	fmt.Printf("   stopping %s (primary for this key)\n", primary)
	for _, n := range nodes {
		if n.addr == primary {
			n.srv.Stop()
		}
	}

	got, found, err := client.Get(key)
	switch {
	case err != nil:
		log.Fatalf("   read after primary death FAILED: %v", err)
	case !found:
		log.Fatalf("   key lost after primary death")
	default:
		fmt.Printf("   GET %s -> %q  ✅ served from a surviving replica\n", key, got)
	}
	fmt.Printf("   healthy nodes now: %v\n", client.HealthyNodes())

	step(3, "Writes still succeed while degraded (quorum = 1)")
	if err := client.Set("order:9001", "confirmed", 0); err != nil {
		log.Fatalf("   degraded write failed: %v", err)
	}
	fmt.Printf("   SET order:9001 accepted with %d/%d nodes up\n",
		len(client.HealthyNodes()), nodeCount)

	step(4, "Revive the dead node — the prober re-admits it")
	for _, n := range nodes {
		if n.addr == primary {
			c := cache.New(cache.DefaultConfig())
			n.srv = server.New(c, n.port)
			go func(s *server.Server) { _ = s.Start() }(n.srv)
		}
	}
	waitForListen(primary, 2*time.Second)
	fmt.Printf("   %s is listening again\n", primary)

	if waitForHealthy(client, nodeCount, 3*time.Second) {
		fmt.Printf("   healthy nodes: %v  ✅ rejoined without restarting the client\n",
			client.HealthyNodes())
	} else {
		fmt.Printf("   ⚠️  node did not rejoin in time: %v\n", client.HealthyNodes())
	}

	step(5, "Read repair — the revived node starts empty and is healed on read")
	fmt.Printf("   %s before read: %s\n", primary, describe(primary, key))

	if _, _, err := client.Get(key); err != nil {
		log.Fatalf("   repair-triggering read failed: %v", err)
	}

	repaired := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.HasPrefix(describe(primary, key), "hit") {
			repaired = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	fmt.Printf("   %s after read:  %s\n", primary, describe(primary, key))
	if repaired {
		fmt.Printf("   ✅ replica healed from the read path, TTL preserved\n")
	} else {
		fmt.Printf("   ⚠️  repair did not land within the timeout\n")
	}

	fmt.Printf("\nWhat this does NOT do — worth saying out loud in an interview:\n")
	fmt.Printf("  · no consensus; concurrent writes resolve last-writer-wins per replica\n")
	fmt.Printf("  · no anti-entropy; a key never read again stays divergent\n")
	fmt.Printf("  · static membership; the node list is configured, not gossiped\n\n")
}

func startCluster(n int) []*node {
	nodes := make([]*node, 0, n)
	for i := 0; i < n; i++ {
		port := freePort()
		c := cache.New(cache.DefaultConfig())
		srv := server.New(c, port)
		go func() { _ = srv.Start() }()

		addr := fmt.Sprintf("127.0.0.1:%d", port)
		waitForListen(addr, 2*time.Second)
		nodes = append(nodes, &node{addr: addr, port: port, srv: srv})
	}
	return nodes
}

func stopAll(nodes []*node) {
	for _, n := range nodes {
		n.srv.Stop()
	}
}

// describe reports whether a single node holds a key, bypassing the cluster
// client so the demo can show where data physically lives.
func describe(addr, key string) string {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return "unreachable"
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(time.Second))
	if _, err := conn.Write([]byte("GET " + key + "\n")); err != nil {
		return "unreachable"
	}

	buf := make([]byte, 256)
	n, err := conn.Read(buf)
	if err != nil {
		return "unreachable"
	}

	resp := strings.TrimSpace(string(buf[:n]))
	if strings.HasPrefix(resp, "$") {
		return "hit  " + strings.TrimPrefix(resp, "$")
	}
	return "miss"
}

func freePort() int {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("reserve port: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

func waitForListen(addr string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
			conn.Close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	log.Fatalf("server at %s never came up", addr)
}

func waitForHealthy(c *cluster.ClusterClient, want int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(c.HealthyNodes()) == want {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func step(n int, title string) {
	fmt.Printf("\n[%d] %s\n", n, title)
}
