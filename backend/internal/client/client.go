package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"self-healing-cluster/backend/internal/models"
	"strings"
	"time"
)

type Client struct {
	URLs []string
	HTTP *http.Client
}
type Status struct {
	Node models.Status `json:"node"`
}

func New(urls []string) *Client {
	return &Client{URLs: urls, HTTP: &http.Client{Timeout: 6 * time.Second}}
}
func (c *Client) Status(ctx context.Context, url string) (Status, error) {
	var s Status
	req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(url, "/")+"/api/status", nil)
	if err != nil {
		return s, err
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return s, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return s, fmt.Errorf("status HTTP %d", res.StatusCode)
	}
	err = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&s)
	return s, err
}
func (c *Client) Leader(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Buffer every result so canceled/late probes never block after we return.
	results := make(chan string, len(c.URLs))
	for _, url := range c.URLs {
		go func(url string) {
			s, err := c.Status(ctx, url)
			if err == nil && s.Node.Role == "leader" && s.Node.StorageError == "" {
				results <- strings.TrimRight(url, "/")
			} else {
				results <- ""
			}
		}(strings.TrimSpace(url))
	}
	for range c.URLs {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case url := <-results:
			if url != "" {
				return url, nil
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return "", fmt.Errorf("no reachable leader")
}
func (c *Client) Post(ctx context.Context, url, path string, body any, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(url, "/")+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.HTTP.Do(req)
	if err != nil {
		return fmt.Errorf("request outcome unknown: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return fmt.Errorf("HTTP %d: %s", res.StatusCode, b)
	}
	return json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(out)
}

// No automatic mutation retries: a failed response may hide a committed command.
func (c *Client) Submit(ctx context.Context, command models.Command) (models.Result, error) {
	var r models.Result
	url, err := c.Leader(ctx)
	if err != nil {
		return r, err
	}
	err = c.Post(ctx, url, "/api/command", command, &r)
	return r, err
}
