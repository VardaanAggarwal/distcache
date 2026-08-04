package cluster

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrNoReplicas is returned when a key maps to no reachable node.
var ErrNoReplicas = errors.New("no reachable replicas for key")

// Config controls cluster client behaviour.
type Config struct {
	// VNodes is the number of virtual nodes per physical node on the hash ring.
	VNodes int
	// ReplicationFactor is how many distinct nodes hold a copy of each key.
	// Clamped to the cluster size.
	ReplicationFactor int
	// WriteQuorum is how many replica writes must succeed for Set to report
	// success. Clamped to the replication factor. 1 favours availability.
	WriteQuorum int
	// ProbeInterval is how often unhealthy nodes are re-checked in the
	// background. Zero disables the prober.
	ProbeInterval time.Duration
	// ReadRepair copies a value back to replicas that missed it when a read
	// falls through to a later replica.
	ReadRepair bool
}

func DefaultConfig() Config {
	return Config{
		VNodes:            150,
		ReplicationFactor: 3,
		WriteQuorum:       1,
		ProbeInterval:     5 * time.Second,
		ReadRepair:        true,
	}
}

// ClusterClient routes cache requests across a cluster of distcache nodes using
// consistent hashing, with N-way replication and automatic failover.
//
// Consistency model, stated plainly: this is an AP system. Writes are fanned out
// to all replicas in parallel and succeed on WriteQuorum acknowledgements, so a
// write can return success while some replicas are stale. There is no consensus
// protocol, no vector clocks, and conflicting concurrent writes to the same key
// resolve as last-writer-wins by arrival order at each replica independently.
// Read repair narrows divergence on the read path but is not anti-entropy —
// a key never read again stays divergent. For a cache, where the fallback on a
// miss is to recompute from the source of truth, that is the right trade. It
// would not be acceptable for a datastore.
type ClusterClient struct {
	mu    sync.RWMutex
	ring  *HashRing
	conns map[string]*nodeConn

	cfg Config

	stopOnce  sync.Once
	stopProbe chan struct{}
	probeDone chan struct{}
}

// NewClusterClient connects to the given nodes.
//
// Partial failure is tolerated: unreachable nodes stay in the ring, marked
// unhealthy, and the background prober picks them up when they recover. An error
// is only returned when *no* node is reachable, since a client that can serve
// nothing is a startup failure rather than a degraded cluster.
func NewClusterClient(nodes []string, cfg Config) (*ClusterClient, error) {
	if cfg.VNodes <= 0 {
		cfg.VNodes = 150
	}
	if cfg.ReplicationFactor <= 0 {
		cfg.ReplicationFactor = 1
	}
	if cfg.WriteQuorum <= 0 {
		cfg.WriteQuorum = 1
	}
	if cfg.WriteQuorum > cfg.ReplicationFactor {
		cfg.WriteQuorum = cfg.ReplicationFactor
	}

	c := &ClusterClient{
		ring:      NewHashRing(cfg.VNodes),
		conns:     make(map[string]*nodeConn, len(nodes)),
		cfg:       cfg,
		stopProbe: make(chan struct{}),
		probeDone: make(chan struct{}),
	}

	reachable := 0
	for _, addr := range nodes {
		conn := newNodeConn(addr)
		c.ring.AddNode(addr)
		c.conns[addr] = conn

		if err := conn.ping(); err == nil {
			reachable++
		}
	}

	if len(nodes) > 0 && reachable == 0 {
		return nil, fmt.Errorf("no reachable nodes among %v", nodes)
	}

	if cfg.ProbeInterval > 0 {
		go c.probeLoop()
	} else {
		close(c.probeDone)
	}

	return c, nil
}

// Set writes key to every replica in parallel and succeeds once WriteQuorum
// acknowledgements arrive.
func (c *ClusterClient) Set(key, value string, ttlSeconds int) error {
	replicas, ok := c.replicasFor(key)
	if !ok {
		return ErrNoReplicas
	}

	cmd := fmt.Sprintf("SET %s %s %d\n", key, value, ttlSeconds)

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		acks    int
		lastErr error
	)

	for _, addr := range replicas {
		conn := c.conn(addr)
		if conn == nil {
			continue
		}
		wg.Add(1)
		go func(nc *nodeConn) {
			defer wg.Done()
			resp, err := nc.send(cmd)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				lastErr = err
				return
			}
			if strings.HasPrefix(resp, "-ERR") {
				lastErr = fmt.Errorf("%s: %s", nc.addr, resp)
				return
			}
			acks++
		}(conn)
	}
	wg.Wait()

	if acks < c.cfg.WriteQuorum {
		return fmt.Errorf("write quorum not met for %q (%d/%d acks): %w",
			key, acks, c.cfg.WriteQuorum, lastErr)
	}
	return nil
}

// Get tries each replica in ring order and returns the first hit.
//
// Trying replicas in order rather than in parallel keeps the common case to a
// single round trip; the fallback cost is only paid when a node is actually down.
func (c *ClusterClient) Get(key string) (string, bool, error) {
	replicas, ok := c.replicasFor(key)
	if !ok {
		return "", false, ErrNoReplicas
	}

	var (
		missed  []string // replicas that answered but did not have the key
		lastErr error
	)

	for _, addr := range replicas {
		conn := c.conn(addr)
		if conn == nil {
			continue
		}

		resp, err := conn.send(fmt.Sprintf("GET %s\n", key))
		if err != nil {
			lastErr = err
			continue // node unreachable — fail over to the next replica
		}

		value, found, perr := parseValue(resp)
		if perr != nil {
			lastErr = perr
			continue
		}
		if !found {
			missed = append(missed, addr)
			continue
		}

		if c.cfg.ReadRepair && len(missed) > 0 {
			go c.repair(key, value, addr, missed)
		}
		return value, true, nil
	}

	// Every reachable replica answered "no such key" — a genuine miss.
	if len(missed) > 0 {
		return "", false, nil
	}
	return "", false, fmt.Errorf("all replicas for %q failed: %w", key, lastErr)
}

// Del removes key from every replica. It reports success if any replica
// acknowledged the delete.
func (c *ClusterClient) Del(key string) (bool, error) {
	replicas, ok := c.replicasFor(key)
	if !ok {
		return false, ErrNoReplicas
	}

	deleted := false
	var lastErr error

	for _, addr := range replicas {
		conn := c.conn(addr)
		if conn == nil {
			continue
		}
		resp, err := conn.send(fmt.Sprintf("DEL %s\n", key))
		if err != nil {
			lastErr = err
			continue
		}
		if strings.HasPrefix(resp, "+OK") {
			deleted = true
		}
	}

	if !deleted && lastErr != nil {
		return false, fmt.Errorf("delete %q: %w", key, lastErr)
	}
	return deleted, nil
}

// HealthyNodes returns the addresses currently considered reachable.
func (c *ClusterClient) HealthyNodes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	healthy := make([]string, 0, len(c.conns))
	for addr, conn := range c.conns {
		if conn.isHealthy() {
			healthy = append(healthy, addr)
		}
	}
	return healthy
}

// ReplicasFor exposes the replica set for a key, for demos and debugging.
func (c *ClusterClient) ReplicasFor(key string) []string {
	replicas, _ := c.replicasFor(key)
	return replicas
}

func (c *ClusterClient) Close() {
	c.stopOnce.Do(func() {
		close(c.stopProbe)
		<-c.probeDone

		c.mu.Lock()
		defer c.mu.Unlock()
		for _, conn := range c.conns {
			conn.close()
		}
	})
}

func (c *ClusterClient) replicasFor(key string) ([]string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ring.GetNodes(key, c.cfg.ReplicationFactor)
}

func (c *ClusterClient) conn(addr string) *nodeConn {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.conns[addr]
}

// repair copies a value to replicas that missed it, preserving the remaining TTL.
//
// Reading the TTL from the replica that had the key costs an extra round trip,
// but repairing without it would resurrect the key as immortal on the replicas —
// a repair that quietly breaks expiry is worse than no repair.
func (c *ClusterClient) repair(key, value, sourceAddr string, targets []string) {
	ttlSeconds := 0

	if src := c.conn(sourceAddr); src != nil {
		if resp, err := src.send(fmt.Sprintf("TTL %s\n", key)); err == nil {
			if secs, ok := parseInt(resp); ok && secs > 0 {
				ttlSeconds = secs
			}
		}
	}

	cmd := fmt.Sprintf("SET %s %s %d\n", key, value, ttlSeconds)
	for _, addr := range targets {
		if conn := c.conn(addr); conn != nil {
			_, _ = conn.send(cmd) // best effort: a failed repair retries on the next read
		}
	}
}

// probeLoop re-checks unhealthy nodes so a recovered node rejoins the healthy
// set without restarting the client.
func (c *ClusterClient) probeLoop() {
	defer close(c.probeDone)

	ticker := time.NewTicker(c.cfg.ProbeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopProbe:
			return
		case <-ticker.C:
			c.mu.RLock()
			conns := make([]*nodeConn, 0, len(c.conns))
			for _, conn := range c.conns {
				if !conn.isHealthy() {
					conns = append(conns, conn)
				}
			}
			c.mu.RUnlock()

			for _, conn := range conns {
				_ = conn.ping()
			}
		}
	}
}

// parseValue decodes a GET reply: "$<value>" is a hit, "(nil)" is a miss.
func parseValue(resp string) (string, bool, error) {
	switch {
	case strings.HasPrefix(resp, "$"):
		return strings.TrimPrefix(resp, "$"), true, nil
	case strings.HasPrefix(resp, "(nil)"):
		return "", false, nil
	case strings.HasPrefix(resp, "-ERR"):
		return "", false, fmt.Errorf("server error: %s", resp)
	default:
		return "", false, fmt.Errorf("unparseable reply: %q", resp)
	}
}

// parseInt decodes an integer reply of the form "*<n>".
func parseInt(resp string) (int, bool) {
	if !strings.HasPrefix(resp, "*") {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimPrefix(resp, "*"))
	if err != nil {
		return 0, false
	}
	return n, true
}
