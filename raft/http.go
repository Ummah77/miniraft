package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
)

// HTTPTransport implements Transport over HTTP/JSON. It is shared by all
// nodes in one process (tests, multi-node demo) or used per node.
type HTTPTransport struct {
	addrs  map[string]string
	client *http.Client
}

// NewHTTPTransport builds a transport from peer id -> base URL
// (e.g. "http://127.0.0.1:7001").
func NewHTTPTransport(addrs map[string]string) *HTTPTransport {
	return &HTTPTransport{
		addrs:  addrs,
		client: &http.Client{Timeout: rpcTimeout},
	}
}

func postJSON[T any](c *http.Client, url string, args any) (*T, error) {
	body, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	resp, err := c.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("rpc %s: status %d", url, resp.StatusCode)
	}
	var reply T
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

func (t *HTTPTransport) RequestVote(peerID string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	addr, ok := t.addrs[peerID]
	if !ok {
		return nil, fmt.Errorf("unknown peer %q", peerID)
	}
	return postJSON[RequestVoteReply](t.client, addr+"/raft/vote", args)
}

func (t *HTTPTransport) AppendEntries(peerID string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	addr, ok := t.addrs[peerID]
	if !ok {
		return nil, fmt.Errorf("unknown peer %q", peerID)
	}
	return postJSON[AppendEntriesReply](t.client, addr+"/raft/append", args)
}

// RegisterRPC mounts the receiver-side RPC endpoints on mux.
func RegisterRPC(mux *http.ServeMux, n *Node) {
	mux.HandleFunc("/raft/vote", func(w http.ResponseWriter, r *http.Request) {
		var args RequestVoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, n.handleRequestVote(&args))
	})
	mux.HandleFunc("/raft/append", func(w http.ResponseWriter, r *http.Request) {
		var args AppendEntriesArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, n.handleAppendEntries(&args))
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
