package server

import (
	"fmt"
	"strconv"
	"strings"
)

type CommandType int

const (
	CmdSet CommandType = iota
	CmdGet
	CmdDel
	CmdKeys
	CmdPing
	CmdInfo
	CmdTTL
	CmdUnknown
)

type Command struct {
	Type  CommandType
	Key   string
	Value []byte
	TTL   int // seconds, 0 means no TTL
}

func ParseCommand(raw string) (Command, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Command{Type: CmdUnknown}, fmt.Errorf("empty command")
	}

	parts := strings.Fields(raw)
	cmd := strings.ToUpper(parts[0])

	switch cmd {
	case "PING":
		return Command{Type: CmdPing}, nil

	case "INFO":
		return Command{Type: CmdInfo}, nil

	case "KEYS":
		return Command{Type: CmdKeys}, nil

	case "GET":
		if len(parts) < 2 {
			return Command{Type: CmdUnknown}, fmt.Errorf("GET requires a key")
		}
		return Command{Type: CmdGet, Key: parts[1]}, nil

	case "DEL":
		if len(parts) < 2 {
			return Command{Type: CmdUnknown}, fmt.Errorf("DEL requires a key")
		}
		return Command{Type: CmdDel, Key: parts[1]}, nil

	case "TTL":
		if len(parts) < 2 {
			return Command{Type: CmdUnknown}, fmt.Errorf("TTL requires a key")
		}
		return Command{Type: CmdTTL, Key: parts[1]}, nil

	case "SET":
		if len(parts) < 3 {
			return Command{Type: CmdUnknown}, fmt.Errorf("SET requires key and value")
		}
		c := Command{
			Type:  CmdSet,
			Key:   parts[1],
			Value: []byte(strings.Join(parts[2:], " ")),
		}

		// Check for TTL as last argument (if numeric).
		//
		// The bound is >= 0, not > 0: a TTL of 0 is the documented way to say
		// "no expiry", so `SET k v 0` must strip the 0 rather than fold it into
		// the value. Requiring > 0 here silently stored "v 0" as the value.
		if len(parts) >= 4 {
			if ttl, err := strconv.Atoi(parts[len(parts)-1]); err == nil && ttl >= 0 {
				c.TTL = ttl
				c.Value = []byte(strings.Join(parts[2:len(parts)-1], " "))
			}
		}
		return c, nil

	default:
		return Command{Type: CmdUnknown}, fmt.Errorf("unknown command: %s", cmd)
	}
}

func FormatResponse(prefix string, body string) string {
	return prefix + body + "\n"
}

func OKResponse() string {
	return FormatResponse("+", "OK")
}

func ErrorResponse(msg string) string {
	return FormatResponse("-ERR ", msg)
}

func DataResponse(val string) string {
	return FormatResponse("$", val)
}

func NilResponse() string {
	return "(nil)\n"
}

func IntResponse(n int) string {
	return FormatResponse("*", strconv.Itoa(n))
}
