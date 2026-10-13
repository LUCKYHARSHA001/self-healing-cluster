package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"self-healing-cluster/backend/internal/consensus"
	"self-healing-cluster/backend/internal/models"
	transport "self-healing-cluster/backend/internal/rpc"
	"self-healing-cluster/backend/internal/telemetry"
	pb "self-healing-cluster/backend/proto"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}
func run() error {
	id := flag.String("id", "", "unique node ID")
	peers := flag.String("peers", "", "complete membership: n1=host:5001,n2=host:5002")
	config := flag.String("config", "", "optional JSON object mapping peer IDs to gRPC addresses")
	bind := flag.String("grpc", "127.0.0.1:5001", "gRPC bind address")
	api := flag.String("http", "127.0.0.1:8001", "HTTP bind address")
	data := flag.String("data", "", "exclusive node data directory (required)")
	dashboard := flag.String("dashboard", "", "absolute dashboard directory to serve")
	healing := flag.Bool("self-healing", true, "enable automatic health-driven transfer")
	chaos := flag.Bool("allow-chaos", false, "enable synthetic degradation endpoint; local experiments only")
	heap := flag.Uint64("max-heap-mb", 256, "heap degradation threshold in MiB")
	flag.Parse()
	membership := make(map[string]string)
	if *config != "" {
		b, err := os.ReadFile(*config)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(b, &membership); err != nil {
			return err
		}
	}
	if *peers != "" {
		membership = make(map[string]string)
		for _, p := range strings.Split(*peers, ",") {
			parts := strings.SplitN(strings.TrimSpace(p), "=", 2)
			if len(parts) != 2 || parts[0] == "" || membership[parts[0]] != "" {
				return fmt.Errorf("invalid/duplicate peer %q", p)
			}
			if _, _, err := net.SplitHostPort(parts[1]); err != nil {
				return err
			}
			membership[parts[0]] = parts[1]
		}
	}
	cfg := models.Config{ID: *id, Peers: membership, DataDir: *data}
	cfg.Defaults()
	if err := cfg.Validate(); err != nil {
		return err
	}
	if *heap == 0 || *heap > 1048576 {
		return errors.New("max-heap-mb must be between 1 and 1048576")
	}
	t, err := transport.NewTransport(membership, *id)
	if err != nil {
		return err
	}
	defer t.Close()
	n, err := consensus.New(cfg, t)
	if err != nil {
		return err
	}
	defer n.Stop() // Also release directory ownership on listener/startup errors.
	listener, err := net.Listen("tcp", *bind)
	if err != nil {
		return err
	}
	defer listener.Close()
	httpListener, err := net.Listen("tcp", *api)
	if err != nil {
		return err
	}
	defer httpListener.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	monitor := telemetry.New(n, telemetry.Config{Enabled: *healing, MaxHeap: *heap << 20})
	server := grpc.NewServer()
	pb.RegisterRaftServiceServer(server, &transport.Server{Node: n})
	httpServer := &http.Server{Handler: transport.Handler(n, monitor, *dashboard, *chaos), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 6 * time.Second, WriteTimeout: 8 * time.Second, IdleTimeout: 30 * time.Second}
	n.Start()
	monitorDone := make(chan struct{})
	go func() { defer close(monitorDone); monitor.Run(ctx) }()
	errs := make(chan error, 2)
	go func() { errs <- server.Serve(listener) }()
	go func() { errs <- httpServer.Serve(httpListener) }()
	log.Printf("node %s grpc=%s http=%s self-healing=%t; trusted-network prototype, no authentication", *id, *bind, *api, *healing)
	select {
	case <-ctx.Done():
	case err = <-errs:
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	_ = httpServer.Shutdown(shutdown)
	server.Stop()
	<-monitorDone
	n.Stop()
	if err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}
