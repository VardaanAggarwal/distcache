package cluster

import (
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

// HashRing implements consistent hashing with virtual nodes to distribute keys
// evenly across nodes and minimize key redistribution on node topology changes.
type HashRing struct {
	mu      sync.RWMutex
	vnodes  int               // number of virtual nodes per physical node
	ring    []uint32          // sorted slice of virtual node hashes
	nodeMap map[uint32]string // mapping from vnode hash -> physical node address
	nodes   map[string]bool   // set of physical nodes
}

func NewHashRing(vnodes int) *HashRing {
	if vnodes <= 0 {
		vnodes = 150 // industry default for uniform key distribution
	}
	return &HashRing{
		vnodes:  vnodes,
		nodeMap: make(map[uint32]string),
		nodes:   make(map[string]bool),
	}
}

func (h *HashRing) AddNode(node string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.nodes[node] {
		return
	}
	h.nodes[node] = true

	for i := 0; i < h.vnodes; i++ {
		vnodeKey := node + "#" + strconv.Itoa(i)
		hash := h.hash(vnodeKey)
		h.ring = append(h.ring, hash)
		h.nodeMap[hash] = node
	}

	sort.Slice(h.ring, func(i, j int) bool {
		return h.ring[i] < h.ring[j]
	})
}

func (h *HashRing) RemoveNode(node string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	if !h.nodes[node] {
		return
	}
	delete(h.nodes, node)

	newRing := make([]uint32, 0, len(h.ring)-h.vnodes)
	for i := 0; i < h.vnodes; i++ {
		vnodeKey := node + "#" + strconv.Itoa(i)
		hash := h.hash(vnodeKey)
		delete(h.nodeMap, hash)
	}

	for _, hash := range h.ring {
		if _, exists := h.nodeMap[hash]; exists {
			newRing = append(newRing, hash)
		}
	}
	h.ring = newRing
}

func (h *HashRing) GetNode(key string) (string, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if len(h.ring) == 0 {
		return "", false
	}

	hash := h.hash(key)
	// Binary search for first virtual node with hash >= key hash
	idx := sort.Search(len(h.ring), func(i int) bool {
		return h.ring[i] >= hash
	})

	// If key hash is greater than all virtual nodes, wrap around to first node on ring
	if idx == len(h.ring) {
		idx = 0
	}

	return h.nodeMap[h.ring[idx]], true
}

func (h *HashRing) Nodes() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	nodeList := make([]string, 0, len(h.nodes))
	for n := range h.nodes {
		nodeList = append(nodeList, n)
	}
	return nodeList
}

func (h *HashRing) hash(key string) uint32 {
	return crc32.ChecksumIEEE([]byte(key))
}
