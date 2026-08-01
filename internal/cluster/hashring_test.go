package cluster

import (
	"fmt"
	"testing"
)

func TestHashRing_BasicLookup(t *testing.T) {
	ring := NewHashRing(100)
	ring.AddNode("192.168.1.1:7171")
	ring.AddNode("192.168.1.2:7171")
	ring.AddNode("192.168.1.3:7171")

	node, found := ring.GetNode("user:1001")
	if !found || node == "" {
		t.Fatalf("expected node found, got node=%s found=%v", node, found)
	}

	// Same key must always map to the exact same node
	node2, _ := ring.GetNode("user:1001")
	if node != node2 {
		t.Errorf("expected deterministic node mapping: got %s vs %s", node, node2)
	}
}

func TestHashRing_DistributionUniformity(t *testing.T) {
	ring := NewHashRing(150)
	nodes := []string{"node1:7171", "node2:7171", "node3:7171"}
	for _, n := range nodes {
		ring.AddNode(n)
	}

	counts := make(map[string]int)
	numKeys := 10000

	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		n, _ := ring.GetNode(key)
		counts[n]++
	}

	// Each node should handle roughly 33.3% +/- 5% of keys with 150 vnodes
	expectedAvg := numKeys / len(nodes)
	for n, count := range counts {
		diff := float64(count-expectedAvg) / float64(expectedAvg)
		if diff < -0.15 || diff > 0.15 {
			t.Errorf("node %s has uneven distribution: %d keys (diff: %.2f%%)", n, count, diff*100)
		}
	}
}

func TestHashRing_MinimalKeyRedistribution(t *testing.T) {
	ring := NewHashRing(150)
	nodes := []string{"node1:7171", "node2:7171", "node3:7171"}
	for _, n := range nodes {
		ring.AddNode(n)
	}

	// Map initial 10,000 keys
	initialMapping := make(map[string]string)
	for i := 0; i < 10000; i++ {
		key := fmt.Sprintf("key-%d", i)
		node, _ := ring.GetNode(key)
		initialMapping[key] = node
	}

	// Add 4th node
	ring.AddNode("node4:7171")

	// Check how many keys moved
	movedKeys := 0
	for key, oldNode := range initialMapping {
		newNode, _ := ring.GetNode(key)
		if oldNode != newNode {
			movedKeys++
		}
	}

	// Ideal movement when adding 4th node to 3 nodes is ~25% (1/4 of total keys)
	movementRatio := float64(movedKeys) / 10000.0
	if movementRatio > 0.35 {
		t.Errorf("too many keys moved on node addition: %.2f%% moved", movementRatio*100)
	}
	t.Logf("Key movement ratio on 4th node addition: %.2f%% (ideal ~25%%)", movementRatio*100)
}
