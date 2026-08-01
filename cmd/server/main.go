package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/VardaanAggarwal/distcache/internal/cache"
	"github.com/VardaanAggarwal/distcache/internal/server"
)

func main() {
	port := flag.Int("port", 7171, "TCP port to listen on")
	maxKeys := flag.Int("max-keys", 10000, "Maximum number of keys before LRU eviction")
	defaultTTL := flag.Int("default-ttl", 0, "Default TTL in seconds (0 = no expiry)")
	flag.Parse()

	cfg := cache.Config{
		MaxKeys:      *maxKeys,
		DefaultTTL:   time.Duration(*defaultTTL) * time.Second,
		ReapInterval: 5 * time.Second,
	}

	c := cache.New(cfg)
	srv := server.New(c, *port)

	// Graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("shutting down...")
		srv.Stop()
		os.Exit(0)
	}()

	log.Printf("distcache v0.1.0 | max-keys=%d | default-ttl=%ds", *maxKeys, *defaultTTL)

	if err := srv.Start(); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
