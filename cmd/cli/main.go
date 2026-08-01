package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"os"
	"strings"
)

func main() {
	host := flag.String("host", "localhost", "Server host")
	port := flag.Int("port", 7171, "Server port")
	flag.Parse()

	addr := fmt.Sprintf("%s:%d", *host, *port)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to connect to %s: %v\n", addr, err)
		os.Exit(1)
	}
	defer conn.Close()

	fmt.Printf("Connected to distcache at %s\n", addr)
	fmt.Println("Type commands (SET, GET, DEL, KEYS, PING, INFO). Ctrl+C to exit.")

	serverReader := bufio.NewReader(conn)
	stdinScanner := bufio.NewScanner(os.Stdin)

	for {
		fmt.Print("distcache> ")
		if !stdinScanner.Scan() {
			break
		}

		input := strings.TrimSpace(stdinScanner.Text())
		if input == "" {
			continue
		}

		if strings.ToLower(input) == "exit" || strings.ToLower(input) == "quit" {
			fmt.Println("Bye!")
			break
		}

		_, err := fmt.Fprintf(conn, "%s\n", input)
		if err != nil {
			fmt.Fprintf(os.Stderr, "write error: %v\n", err)
			break
		}

		for {
			line, err := serverReader.ReadString('\n')
			if err != nil {
				fmt.Fprintf(os.Stderr, "read error: %v\n", err)
				os.Exit(1)
			}
			fmt.Print(line)

			if serverReader.Buffered() == 0 {
				break
			}
		}
	}
}
