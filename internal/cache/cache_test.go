package cache

import (
	"testing"
	"time"
)

func TestLRU_BasicOperations(t *testing.T) {
	l := NewLRU(3)

	l.Put("a", []byte("1"))
	l.Put("b", []byte("2"))
	l.Put("c", []byte("3"))

	val, ok := l.Get("a")
	if !ok || string(val) != "1" {
		t.Errorf("expected '1', got '%s' (ok=%v)", val, ok)
	}

	if l.Len() != 3 {
		t.Errorf("expected len 3, got %d", l.Len())
	}
}

func TestLRU_Eviction(t *testing.T) {
	l := NewLRU(2)

	l.Put("a", []byte("1"))
	l.Put("b", []byte("2"))

	evicted, ok := l.Put("c", []byte("3"))
	if !ok || evicted != "a" {
		t.Errorf("expected eviction of 'a', got evicted='%s' ok=%v", evicted, ok)
	}

	_, found := l.Get("a")
	if found {
		t.Error("expected 'a' to be evicted")
	}
}

func TestLRU_AccessOrder(t *testing.T) {
	l := NewLRU(3)

	l.Put("a", []byte("1"))
	l.Put("b", []byte("2"))
	l.Put("c", []byte("3"))

	// Access 'a' to move it to front
	l.Get("a")

	// 'b' should be evicted (least recently used)
	evicted, ok := l.Put("d", []byte("4"))
	if !ok || evicted != "b" {
		t.Errorf("expected eviction of 'b', got evicted='%s' ok=%v", evicted, ok)
	}
}

func TestLRU_Update(t *testing.T) {
	l := NewLRU(2)

	l.Put("a", []byte("1"))
	l.Put("a", []byte("updated"))

	val, ok := l.Get("a")
	if !ok || string(val) != "updated" {
		t.Errorf("expected 'updated', got '%s'", val)
	}

	if l.Len() != 1 {
		t.Errorf("expected len 1 after update, got %d", l.Len())
	}
}

func TestLRU_Delete(t *testing.T) {
	l := NewLRU(3)

	l.Put("a", []byte("1"))
	l.Put("b", []byte("2"))

	ok := l.Delete("a")
	if !ok {
		t.Error("expected delete to return true")
	}

	_, found := l.Get("a")
	if found {
		t.Error("expected 'a' to be deleted")
	}

	if l.Len() != 1 {
		t.Errorf("expected len 1, got %d", l.Len())
	}
}

func TestCache_TTLExpiry(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxKeys = 100
	cfg.ReapInterval = 100 * time.Millisecond
	c := New(cfg)
	defer c.Close()

	c.Set("temp", []byte("value"), 200*time.Millisecond)

	val, ok := c.Get("temp")
	if !ok || string(val) != "value" {
		t.Errorf("expected 'value' before expiry, got '%s' ok=%v", val, ok)
	}

	time.Sleep(300 * time.Millisecond)

	_, ok = c.Get("temp")
	if ok {
		t.Error("expected key to be expired")
	}
}

func TestCache_Stats(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxKeys = 2
	c := New(cfg)
	defer c.Close()

	c.Set("a", []byte("1"), 0)
	c.Set("b", []byte("2"), 0)
	c.Get("a")
	c.Get("missing")

	// Trigger eviction
	c.Set("c", []byte("3"), 0)

	stats := c.GetStats()
	if stats.Hits != 1 {
		t.Errorf("expected 1 hit, got %d", stats.Hits)
	}
	if stats.Misses != 1 {
		t.Errorf("expected 1 miss, got %d", stats.Misses)
	}
	if stats.Evictions != 1 {
		t.Errorf("expected 1 eviction, got %d", stats.Evictions)
	}
	if stats.TotalSets != 3 {
		t.Errorf("expected 3 sets, got %d", stats.TotalSets)
	}
}

func TestCache_ConcurrentAccess(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxKeys = 1000
	c := New(cfg)
	defer c.Close()

	done := make(chan struct{})

	// Concurrent writers
	for i := 0; i < 10; i++ {
		go func(id int) {
			for j := 0; j < 100; j++ {
				key := string(rune('A'+id)) + string(rune('0'+j%10))
				c.Set(key, []byte("val"), 0)
			}
			done <- struct{}{}
		}(i)
	}

	// Concurrent readers
	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < 100; j++ {
				c.Get("A0")
				c.Keys()
			}
			done <- struct{}{}
		}()
	}

	for i := 0; i < 20; i++ {
		<-done
	}
}

func BenchmarkCache_Set(b *testing.B) {
	cfg := DefaultConfig()
	cfg.MaxKeys = 10000
	c := New(cfg)
	defer c.Close()

	val := []byte("benchmark-value")
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := "key-" + string(rune(i%10000))
		c.Set(key, val, 0)
	}
}

func BenchmarkCache_Get(b *testing.B) {
	cfg := DefaultConfig()
	cfg.MaxKeys = 10000
	c := New(cfg)
	defer c.Close()

	for i := 0; i < 10000; i++ {
		key := "key-" + string(rune(i))
		c.Set(key, []byte("val"), 0)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := "key-" + string(rune(i%10000))
		c.Get(key)
	}
}
