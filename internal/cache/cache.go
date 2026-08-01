package cache

import (
	"sync"
	"time"
)

// Cache is a thread-safe key-value store with LRU eviction and TTL support.
type Cache struct {
	mu         sync.RWMutex
	lru        *LRU
	ttls       map[string]time.Time
	defaultTTL time.Duration
	stats      Stats
	stopReaper chan struct{}
}

type Stats struct {
	Hits      uint64
	Misses    uint64
	Evictions uint64
	Expired   uint64
	TotalSets uint64
	TotalDels uint64
}

type Config struct {
	MaxKeys      int
	DefaultTTL   time.Duration
	ReapInterval time.Duration
}

func DefaultConfig() Config {
	return Config{
		MaxKeys:      10000,
		DefaultTTL:   0, // no expiry by default
		ReapInterval: 5 * time.Second,
	}
}

func New(cfg Config) *Cache {
	if cfg.MaxKeys <= 0 {
		cfg.MaxKeys = 10000
	}
	if cfg.ReapInterval <= 0 {
		cfg.ReapInterval = 5 * time.Second
	}

	c := &Cache{
		lru:        NewLRU(cfg.MaxKeys),
		ttls:       make(map[string]time.Time),
		defaultTTL: cfg.DefaultTTL,
		stopReaper: make(chan struct{}),
	}

	go c.reapExpired(cfg.ReapInterval)
	return c
}

func (c *Cache) Get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.isExpired(key) {
		c.deleteInternal(key)
		c.stats.Misses++
		c.stats.Expired++
		return nil, false
	}

	val, ok := c.lru.Get(key)
	if !ok {
		c.stats.Misses++
		return nil, false
	}

	c.stats.Hits++
	return val, true
}

func (c *Cache) Set(key string, value []byte, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	evictedKey, evicted := c.lru.Put(key, value)
	if evicted {
		delete(c.ttls, evictedKey)
		c.stats.Evictions++
	}

	effectiveTTL := ttl
	if effectiveTTL == 0 {
		effectiveTTL = c.defaultTTL
	}

	if effectiveTTL > 0 {
		c.ttls[key] = time.Now().Add(effectiveTTL)
	} else {
		delete(c.ttls, key)
	}

	c.stats.TotalSets++
}

func (c *Cache) Delete(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	ok := c.deleteInternal(key)
	if ok {
		c.stats.TotalDels++
	}
	return ok
}

func (c *Cache) Keys() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	allKeys := c.lru.Keys()
	valid := make([]string, 0, len(allKeys))
	now := time.Now()
	for _, k := range allKeys {
		if exp, has := c.ttls[k]; has && now.After(exp) {
			continue
		}
		valid = append(valid, k)
	}
	return valid
}

func (c *Cache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lru.Len()
}

func (c *Cache) GetStats() Stats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stats
}

func (c *Cache) Close() {
	close(c.stopReaper)
}

func (c *Cache) deleteInternal(key string) bool {
	delete(c.ttls, key)
	return c.lru.Delete(key)
}

func (c *Cache) isExpired(key string) bool {
	exp, has := c.ttls[key]
	if !has {
		return false
	}
	return time.Now().After(exp)
}

// reapExpired runs in a background goroutine and periodically sweeps
// for expired keys to prevent memory leaks.
func (c *Cache) reapExpired(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopReaper:
			return
		case <-ticker.C:
			c.mu.Lock()
			now := time.Now()
			for key, exp := range c.ttls {
				if now.After(exp) {
					c.lru.Delete(key)
					delete(c.ttls, key)
					c.stats.Expired++
				}
			}
			c.mu.Unlock()
		}
	}
}
