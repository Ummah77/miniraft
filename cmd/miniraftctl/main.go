// Command miniraftctl is the CLI client for a MiniRaft cluster. It routes
// requests to any node and follows the leader hint when it hits a follower.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	var (
		nodesFlag = flag.String("nodes", "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003", "comma list of node host:port")
		timeout   = flag.Duration("timeout", 5*time.Second, "request timeout")
	)
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}

	nodes := strings.Split(*nodesFlag, ",")
	for i := range nodes {
		nodes[i] = "http://" + strings.TrimSpace(nodes[i])
	}

	client := &http.Client{Timeout: *timeout}
	switch args[0] {
	case "set":
		if len(args) != 3 {
			usage()
		}
		body, _ := json.Marshal(map[string]string{"key": args[1], "value": args[2]})
		res, err := roundTrip(client, nodes, http.MethodPut, "/kv", body)
		exitOn(err)
		fmt.Println("OK")
		_ = res
	case "get":
		if len(args) != 2 {
			usage()
		}
		res, err := roundTrip(client, nodes, http.MethodGet, "/kv/"+args[1], nil)
		exitOn(err)
		var out struct {
			Value *string `json:"value"`
			Found bool    `json:"found"`
		}
		_ = json.Unmarshal(res, &out)
		if !out.Found {
			fmt.Println("(not found)")
			os.Exit(1)
		}
		fmt.Println(*out.Value)
	case "delete":
		if len(args) != 2 {
			usage()
		}
		_, err := roundTrip(client, nodes, http.MethodDelete, "/kv/"+args[1], nil)
		exitOn(err)
		fmt.Println("OK")
	case "status":
		for _, n := range nodes {
			resp, err := client.Get(n + "/status")
			if err != nil {
				fmt.Printf("%s  OFFLINE\n", n)
				continue
			}
			var raw map[string]any
			_ = json.NewDecoder(resp.Body).Decode(&raw)
			resp.Body.Close()
			st, _ := raw["status"].(map[string]any)
			fmt.Printf("%s  id=%v state=%v term=%v leader=%v commit=%v keys=%v\n",
				n, st["id"], st["state"], st["term"], st["leader_id"], st["commit_index"], raw["kv_count"])
		}
	default:
		usage()
	}
}

// roundTrip tries each node in turn, following "leader" hints until it lands
// on the leader or runs out of attempts.
func roundTrip(client *http.Client, nodes []string, method, path string, body []byte) (json.RawMessage, error) {
	var leaderHint string
	for attempt := 0; attempt < 2*len(nodes); attempt++ {
		order := orderedNodes(nodes, leaderHint)
		for _, n := range order {
			url := n + path
			var rd io.Reader
			if body != nil {
				rd = bytes.NewReader(body)
			}
			req, err := http.NewRequest(method, url, rd)
			if err != nil {
				return nil, err
			}
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			switch {
			case resp.StatusCode == http.StatusOK:
				return json.RawMessage(data), nil
			case resp.StatusCode == http.StatusServiceUnavailable:
				var hint struct{ Leader string }
				_ = json.Unmarshal(data, &hint)
				if hint.Leader != "" {
					leaderHint = hint.Leader
				}
				continue
			default:
				return nil, fmt.Errorf("%s %s: %s (%s)", method, path, resp.Status, strings.TrimSpace(string(data)))
			}
		}
	}
	return nil, fmt.Errorf("no reachable leader in cluster")
}

func orderedNodes(nodes []string, leader string) []string {
	if leader == "" {
		return nodes
	}
	out := []string{leader}
	for _, n := range nodes {
		if n != leader {
			out = append(out, n)
		}
	}
	return out
}

func exitOn(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  miniraftctl [-nodes h1,h2,h3] set <key> <value>
  miniraftctl [-nodes h1,h2,h3] get <key>
  miniraftctl [-nodes h1,h2,h3] delete <key>
  miniraftctl [-nodes h1,h2,h3] status`)
	os.Exit(2)
}
