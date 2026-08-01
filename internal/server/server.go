package server

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/VardaanAggarwal/distcache/internal/cache"
)

type Server struct {
	cache    *cache.Cache
	listener net.Listener
	port     int
	quit     chan struct{}
}

func New(c *cache.Cache, port int) *Server {
	return &Server{
		cache: c,
		port:  port,
		quit:  make(chan struct{}),
	}
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", s.port))
	if err != nil {
		return fmt.Errorf("failed to listen on port %d: %w", s.port, err)
	}
	s.listener = ln

	log.Printf("distcache server listening on :%d", s.port)

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return nil
			default:
				log.Printf("accept error: %v", err)
				continue
			}
		}
		go s.handleConnection(conn)
	}
}

func (s *Server) Stop() {
	close(s.quit)
	if s.listener != nil {
		s.listener.Close()
	}
	s.cache.Close()
}

func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		line := scanner.Text()
		response := s.execute(line)
		conn.Write([]byte(response))
	}
}

func (s *Server) execute(raw string) string {
	cmd, err := ParseCommand(raw)
	if err != nil {
		return ErrorResponse(err.Error())
	}

	switch cmd.Type {
	case CmdPing:
		return FormatResponse("+", "PONG")

	case CmdSet:
		ttl := time.Duration(cmd.TTL) * time.Second
		s.cache.Set(cmd.Key, cmd.Value, ttl)
		return OKResponse()

	case CmdGet:
		val, ok := s.cache.Get(cmd.Key)
		if !ok {
			return NilResponse()
		}
		return DataResponse(string(val))

	case CmdDel:
		ok := s.cache.Delete(cmd.Key)
		if !ok {
			return ErrorResponse("key not found")
		}
		return OKResponse()

	case CmdKeys:
		keys := s.cache.Keys()
		if len(keys) == 0 {
			return "(empty)\n"
		}
		var sb strings.Builder
		for i, k := range keys {
			sb.WriteString(fmt.Sprintf("%d) %s\n", i+1, k))
		}
		return sb.String()

	case CmdInfo:
		stats := s.cache.GetStats()
		var sb strings.Builder
		sb.WriteString("# Stats\n")
		sb.WriteString(fmt.Sprintf("keys: %d\n", s.cache.Len()))
		sb.WriteString(fmt.Sprintf("hits: %d\n", stats.Hits))
		sb.WriteString(fmt.Sprintf("misses: %d\n", stats.Misses))
		sb.WriteString(fmt.Sprintf("evictions: %d\n", stats.Evictions))
		sb.WriteString(fmt.Sprintf("expired: %d\n", stats.Expired))
		sb.WriteString(fmt.Sprintf("total_sets: %d\n", stats.TotalSets))
		sb.WriteString(fmt.Sprintf("total_dels: %d\n", stats.TotalDels))

		hitRate := float64(0)
		total := stats.Hits + stats.Misses
		if total > 0 {
			hitRate = float64(stats.Hits) / float64(total) * 100
		}
		sb.WriteString(fmt.Sprintf("hit_rate: %.1f%%\n", hitRate))
		return sb.String()

	default:
		return ErrorResponse("unknown command")
	}
}
