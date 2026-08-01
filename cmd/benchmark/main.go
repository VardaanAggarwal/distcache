package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"sort"
	"sync"
	"time"
)

func main() {
	host := flag.String("host", "127.0.0.1", "Server host")
	port := flag.Int("port", 7171, "Server port")
	totalOps := flag.Int("n", 10000, "Total number of operations")
	concurrency := flag.Int("c", 50, "Number of concurrent goroutines")
	flag.Parse()

	addr := fmt.Sprintf("%s:%d", *host, *port)
	fmt.Printf("=== Running distcache Benchmark ===\n")
	fmt.Printf("Target: %s | Operations: %d | Concurrency: %d\n\n", addr, *totalOps, *concurrency)

	latencies := make([]time.Duration, *totalOps)
	opsPerWorker := *totalOps / *concurrency

	var wg sync.WaitGroup
	start := time.Now()

	for i := 0; i < *concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			conn, err := net.Dial("tcp", addr)
			if err != nil {
				fmt.Printf("Worker %d failed to connect: %v\n", workerID, err)
				return
			}
			defer conn.Close()

			reader := bufio.NewReader(conn)
			offset := workerID * opsPerWorker

			for j := 0; j < opsPerWorker; j++ {
				opStart := time.Now()
				key := fmt.Sprintf("bench:key:%d:%d", workerID, j)
				cmd := fmt.Sprintf("SET %s value_%d\n", key, j)

				conn.Write([]byte(cmd))
				reader.ReadString('\n')

				latencies[offset+j] = time.Since(opStart)
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(start)

	// Filter out zero latencies if any
	validLatencies := make([]time.Duration, 0, len(latencies))
	for _, l := range latencies {
		if l > 0 {
			validLatencies = append(validLatencies, l)
		}
	}

	sort.Slice(validLatencies, func(i, j int) bool {
		return validLatencies[i] < validLatencies[j]
	})

	opsPerSec := float64(len(validLatencies)) / duration.Seconds()
	p50 := validLatencies[len(validLatencies)*50/100]
	p95 := validLatencies[len(validLatencies)*95/100]
	p99 := validLatencies[len(validLatencies)*99/100]

	fmt.Printf("=== Benchmark Results ===\n")
	fmt.Printf("Total Time:     %.3f sec\n", duration.Seconds())
	fmt.Printf("Throughput:     %.2f ops/sec\n", opsPerSec)
	fmt.Printf("p50 Latency:    %v\n", p50)
	fmt.Printf("p95 Latency:    %v\n", p95)
	fmt.Printf("p99 Latency:    %v\n", p99)
}
