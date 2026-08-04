package cache

// LRU implements a Least Recently Used eviction cache using a doubly-linked
// list and a hashmap for O(1) get, put, and eviction.
type LRU struct {
	capacity int
	items    map[string]*node
	head     *node // most recently used
	tail     *node // least recently used
}

type node struct {
	key   string
	value []byte
	prev  *node
	next  *node
}

func NewLRU(capacity int) *LRU {
	head := &node{}
	tail := &node{}
	head.next = tail
	tail.prev = head

	return &LRU{
		capacity: capacity,
		items:    make(map[string]*node),
		head:     head,
		tail:     tail,
	}
}

func (l *LRU) Get(key string) ([]byte, bool) {
	n, exists := l.items[key]
	if !exists {
		return nil, false
	}
	l.moveToFront(n)
	return n.value, true
}

func (l *LRU) Put(key string, value []byte) (evictedKey string, evicted bool) {
	if n, exists := l.items[key]; exists {
		n.value = value
		l.moveToFront(n)
		return "", false
	}

	if len(l.items) >= l.capacity {
		evictedKey, evicted = l.evict()
	}

	n := &node{key: key, value: value}
	l.items[key] = n
	l.addToFront(n)
	return evictedKey, evicted
}

// Peek reports whether key is present without promoting it to the front of the
// recency list. Used by callers that need to inspect a key without counting it
// as an access.
func (l *LRU) Peek(key string) ([]byte, bool) {
	n, exists := l.items[key]
	if !exists {
		return nil, false
	}
	return n.value, true
}

func (l *LRU) Delete(key string) bool {
	n, exists := l.items[key]
	if !exists {
		return false
	}
	l.removeNode(n)
	delete(l.items, key)
	return true
}

func (l *LRU) Len() int {
	return len(l.items)
}

func (l *LRU) Keys() []string {
	keys := make([]string, 0, len(l.items))
	curr := l.head.next
	for curr != l.tail {
		keys = append(keys, curr.key)
		curr = curr.next
	}
	return keys
}

func (l *LRU) evict() (string, bool) {
	if l.tail.prev == l.head {
		return "", false
	}
	victim := l.tail.prev
	l.removeNode(victim)
	delete(l.items, victim.key)
	return victim.key, true
}

func (l *LRU) addToFront(n *node) {
	n.prev = l.head
	n.next = l.head.next
	l.head.next.prev = n
	l.head.next = n
}

func (l *LRU) removeNode(n *node) {
	n.prev.next = n.next
	n.next.prev = n.prev
}

func (l *LRU) moveToFront(n *node) {
	l.removeNode(n)
	l.addToFront(n)
}
