package cluster

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"
)

// ClusterClient routes cache requests across a cluster of distcache nodes
// using consistent hashing.
type ClusterClient struct {
	mu          sync.RWMutex
	ring        *HashRing
	connections map[string]net.Conn
}

func NewClusterClient(nodes []string, vnodes int) (*ClusterClient, error) {
	ring := NewHashRing(vnodes)
	client := &ClusterClient{
		ring:        ring,
		connections: make(map[string]net.Conn),
	}

	for _, node := range nodes {
		if err := client.AddNode(node); err != nil {
			return nil, fmt.Errorf("failed to add node %s: %w", node, err)
		}
	}

	return client, nil
}

func (c *ClusterClient) AddNode(node string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn, err := net.DialTimeout("tcp", node, 2*time.Second)
	if err != nil {
		return err
	}

	c.ring.AddNode(node)
	c.connections[node] = conn
	return nil
}

func (c *ClusterClient) Set(key, value string, ttlSeconds int) (string, error) {
	node, found := c.ring.GetNode(key)
	if !found {
		return "", fmt.Errorf("no nodes available in cluster")
	}

	cmd := fmt.Sprintf("SET %s %s %d\n", key, value, ttlSeconds)
	return c.sendToNode(node, cmd)
}

func (c *ClusterClient) Get(key string) (string, error) {
	node, found := c.ring.GetNode(key)
	if !found {
		return "", fmt.Errorf("no nodes available in cluster")
	}

	cmd := fmt.Sprintf("GET %s\n", key)
	return c.sendToNode(node, cmd)
}

func (c *ClusterClient) Del(key string) (string, error) {
	node, found := c.ring.GetNode(key)
	if !found {
		return "", fmt.Errorf("no nodes available in cluster")
	}

	cmd := fmt.Sprintf("DEL %s\n", key)
	return c.sendToNode(node, cmd)
}

func (c *ClusterClient) sendToNode(node string, cmd string) (string, error) {
	c.mu.RLock()
	conn, exists := c.connections[node]
	c.mu.RUnlock()

	if !exists {
		return "", fmt.Errorf("no connection to node %s", node)
	}

	if _, err := conn.Write([]byte(cmd)); err != nil {
		return "", fmt.Errorf("write to node %s failed: %w", node, err)
	}

	reader := bufio.NewReader(conn)
	resp, err := reader.ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("read from node %s failed: %w", node, err)
	}

	return strings.TrimSpace(resp), nil
}

func (c *ClusterClient) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, conn := range c.connections {
		conn.Close()
	}
}
