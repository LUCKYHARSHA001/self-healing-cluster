package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"self-healing-cluster/backend/internal/client"
	"self-healing-cluster/backend/internal/models"
	"strings"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	urls := flag.String("nodes", "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003", "comma-separated HTTP endpoints")
	target := flag.String("target", "", "transfer destination ID (empty selects automatically)")
	timeout := flag.Duration("timeout", 10*time.Second, "overall deadline")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		return fmt.Errorf("usage: client [flags] status | set KEY VALUE | get KEY | delete KEY | transfer")
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	c := client.New(strings.Split(*urls, ","))
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	switch args[0] {
	case "status":
		failed := false
		for _, url := range c.URLs {
			s, err := c.Status(ctx, url)
			if err != nil {
				failed = true
				_ = enc.Encode(map[string]string{"url": url, "error": err.Error()})
			} else {
				_ = enc.Encode(s)
			}
		}
		if failed {
			return fmt.Errorf("some nodes unreachable")
		}
		return nil
	case "transfer":
		url, err := c.Leader(ctx)
		if err != nil {
			return err
		}
		var out map[string]any
		if err = c.Post(ctx, url, "/api/transfer", map[string]string{"target": *target}, &out); err != nil {
			return err
		}
		return enc.Encode(out)
	case "set", "get", "delete":
		want := 2
		if args[0] == "set" {
			want = 3
		}
		if len(args) != want {
			return fmt.Errorf("invalid arguments for %s", args[0])
		}
		cmd := models.Command{Op: args[0], Key: args[1]}
		if want == 3 {
			cmd.Value = args[2]
		}
		r, err := c.Submit(ctx, cmd)
		if err != nil {
			return err
		}
		return enc.Encode(r)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
