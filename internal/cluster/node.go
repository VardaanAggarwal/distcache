package cluster

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	dialTimeout = 2 * time.Second
	ioTimeout   = 2 * time.Second
)

// nodeConn owns the single TCP connection to one distcache server and tracks
// whether that server is currently reachable.
//
// The mutex guards a whole request/response pair, not just the write. The wire
// protocol is line-oriented with no request IDs, so two goroutines sharing one
// connection could interleave commands and each read back the other's reply.
// Serialising per node is the simplest correct answer; adding request IDs would
// allow pipelining and is the obvious next step if a single node's throughput
// ever became the bottleneck.
type nodeConn struct {
	addr string

	mu     sync.Mutex
	conn   net.Conn
	reader *bufio.Reader

	healthMu sync.RWMutex
	healthy  bool
	lastErr  error
}

func newNodeConn(addr string) *nodeConn {
	return &nodeConn{addr: addr}
}

// send performs one request/response round trip, dialing or re-dialing as needed.
func (n *nodeConn) send(cmd string) (string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.conn == nil {
		if err := n.dialLocked(); err != nil {
			n.setHealth(false, err)
			return "", err
		}
	}

	resp, err := n.roundTripLocked(cmd)
	if err == nil {
		n.setHealth(true, nil)
		return resp, nil
	}

	// A pooled connection can be closed by the peer while idle, and that only
	// surfaces as an error on the next use. Retry once on a fresh connection
	// before declaring the node down — otherwise every idle timeout would look
	// like a node failure and trigger a pointless failover.
	n.closeLocked()
	if dialErr := n.dialLocked(); dialErr != nil {
		n.setHealth(false, dialErr)
		return "", dialErr
	}

	resp, err = n.roundTripLocked(cmd)
	if err != nil {
		n.closeLocked()
		n.setHealth(false, err)
		return "", err
	}

	n.setHealth(true, nil)
	return resp, nil
}

// ping checks liveness and, on success, restores the node to the healthy set.
func (n *nodeConn) ping() error {
	resp, err := n.send("PING\n")
	if err != nil {
		return err
	}
	if !strings.HasPrefix(resp, "+PONG") {
		err := fmt.Errorf("unexpected PING reply from %s: %q", n.addr, resp)
		n.setHealth(false, err)
		return err
	}
	return nil
}

func (n *nodeConn) isHealthy() bool {
	n.healthMu.RLock()
	defer n.healthMu.RUnlock()
	return n.healthy
}

func (n *nodeConn) lastError() error {
	n.healthMu.RLock()
	defer n.healthMu.RUnlock()
	return n.lastErr
}

func (n *nodeConn) close() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.closeLocked()
}

func (n *nodeConn) dialLocked() error {
	conn, err := net.DialTimeout("tcp", n.addr, dialTimeout)
	if err != nil {
		return fmt.Errorf("dial %s: %w", n.addr, err)
	}
	n.conn = conn
	n.reader = bufio.NewReader(conn)
	return nil
}

// roundTripLocked writes one command and reads exactly one reply line.
//
// The bufio.Reader is created once per connection and reused. Creating a fresh
// reader per call — the obvious-looking version — is a real bug: bufio reads
// ahead, so any bytes it buffered beyond the current line are discarded with the
// reader, and the next call reads from the middle of a reply.
func (n *nodeConn) roundTripLocked(cmd string) (string, error) {
	if err := n.conn.SetDeadline(time.Now().Add(ioTimeout)); err != nil {
		return "", err
	}
	if _, err := n.conn.Write([]byte(cmd)); err != nil {
		return "", fmt.Errorf("write to %s: %w", n.addr, err)
	}
	line, err := n.reader.ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("read from %s: %w", n.addr, err)
	}
	return strings.TrimSpace(line), nil
}

func (n *nodeConn) closeLocked() {
	if n.conn != nil {
		n.conn.Close()
		n.conn = nil
		n.reader = nil
	}
}

func (n *nodeConn) setHealth(healthy bool, err error) {
	n.healthMu.Lock()
	defer n.healthMu.Unlock()
	n.healthy = healthy
	n.lastErr = err
}
