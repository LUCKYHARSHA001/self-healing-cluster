// benchmark records client-observed latency; it does not invent failover results.
package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"os"
	"self-healing-cluster/backend/internal/client"
	"self-healing-cluster/backend/internal/models"
	"sort"
	"strconv"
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
	urls := flag.String("nodes", "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003", "HTTP node endpoints")
	duration := flag.Duration("duration", 30*time.Second, "measurement duration")
	interval := flag.Duration("interval", 20*time.Millisecond, "minimum spacing of sequential attempts")
	timeout := flag.Duration("timeout", 2*time.Second, "per-operation timeout")
	mode := flag.String("mode", "observe", "observe, transfer, or degrade")
	triggerAfter := flag.Duration("trigger-after", 5*time.Second, "time to trigger transfer/degradation")
	output := flag.String("out", "benchmark.csv", "CSV output path")
	flag.Parse()
	if *duration <= 0 || *timeout <= 0 || *interval < 0 || *triggerAfter < 0 {
		return fmt.Errorf("invalid duration")
	}
	if *mode != "observe" && *mode != "transfer" && *mode != "degrade" {
		return fmt.Errorf("invalid mode")
	}
	f, err := os.Create(*output)
	if err != nil {
		return err
	}
	defer f.Close()
	writer := csv.NewWriter(f)
	defer writer.Flush()
	if err = writer.Write([]string{"elapsed_ms", "kind", "latency_ms", "success", "leader_url", "detail"}); err != nil {
		return err
	}
	c := client.New(strings.Split(*urls, ","))
	c.HTTP.Timeout = *timeout
	start := time.Now()
	runID := strconv.FormatInt(start.UnixNano(), 10)
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()
	ticker := time.NewTicker(max(*interval, time.Millisecond))
	defer ticker.Stop()
	successes, failures := 0, 0
	latencies := []float64{}
	triggered := false
	sequence := 0
	var triggerTime time.Time
	oldLeader := ""
	replacementObserved := false
	record := func(kind string, latency time.Duration, ok bool, leader, detail string) {
		_ = writer.Write([]string{fmt.Sprintf("%.3f", float64(time.Since(start))/float64(time.Millisecond)), kind, fmt.Sprintf("%.3f", float64(latency)/float64(time.Millisecond)), strconv.FormatBool(ok), leader, detail})
		writer.Flush()
	}
	for ctx.Err() == nil {
		if !triggered && *mode != "observe" && time.Since(start) >= *triggerAfter {
			triggered = true
			triggerStart := time.Now()
			call, stop := context.WithTimeout(ctx, *timeout)
			url, e := c.Leader(call)
			if e == nil {
				oldLeader = url
				triggerTime = time.Now()
				var out map[string]any
				path := "/api/transfer"
				var body any = map[string]string{"target": ""}
				if *mode == "degrade" {
					path = "/api/chaos"
					body = map[string]bool{"degraded": true}
				}
				e = c.Post(call, url, path, body, &out)
			}
			stop()
			detail := *mode
			if e != nil {
				detail = e.Error()
			}
			record("trigger", time.Since(triggerStart), e == nil, url, detail)
		}
		call, stop := context.WithTimeout(ctx, *timeout)
		opStart := time.Now()
		url, e := c.Leader(call)
		var result models.Result
		if e == nil {
			e = c.Post(call, url, "/api/command", models.Command{Op: "set", Key: "benchmark-" + runID, Value: strconv.Itoa(sequence)}, &result)
		}
		stop()
		sequence++
		latency := time.Since(opStart)
		detail := ""
		if e != nil {
			failures++
			detail = e.Error()
		} else {
			successes++
			latencies = append(latencies, float64(latency)/float64(time.Millisecond))
			if !triggerTime.IsZero() && url != oldLeader && !replacementObserved {
				replacementObserved = true
				record("replacement_commit", time.Since(triggerTime), true, url, "trigger to first successful command on a different leader")
			}
		}
		record("command", latency, e == nil, url, detail)
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
	writer.Flush()
	if err = writer.Error(); err != nil {
		return err
	}
	sort.Float64s(latencies)
	percentile := func(p float64) float64 {
		if len(latencies) == 0 {
			return 0
		}
		return latencies[int(float64(len(latencies)-1)*p)]
	}
	fmt.Printf("success=%d failures=%d throughput=%.2f successful ops/s p50=%.2fms p95=%.2fms p99=%.2fms\n", successes, failures, float64(successes)/time.Since(start).Seconds(), percentile(.5), percentile(.95), percentile(.99))
	fmt.Printf("CSV: %s. Sequential client, includes leader discovery. Degrade mode leaves the fault enabled; explicitly recover it.\n", *output)
	if triggered && !replacementObserved {
		fmt.Println("No committed operation on a replacement leader was observed within the measurement window.")
	}
	if successes == 0 {
		return fmt.Errorf("no successful commands")
	}
	return nil
}
