// Command node runs one MiniRaft peer: raft + replicated KV + HTTP API.
package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Ummah77/miniraft/raft"
	"github.com/Ummah77/miniraft/store"
)

func main() {
	var (
		id      = flag.String("id", "", "this node's id (must appear in -peers)")
		peers   = flag.String("peers", "", "comma list id=host:port for every node, e.g. n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003")
		dataDir = flag.String("data", "./data", "directory for write-ahead logs")
	)
	flag.Parse()
	if *id == "" || *peers == "" {
		flag.Usage()
		os.Exit(2)
	}
	addrByPeer := map[string]string{}
	selfAddr := ""
	for _, kv := range strings.Split(*peers, ",") {
		parts := strings.SplitN(strings.TrimSpace(kv), "=", 2)
		if len(parts) != 2 {
			log.Fatalf("bad -peers entry %q (want id=host:port)", kv)
		}
		addrByPeer[parts[0]] = "http://" + parts[1]
		if parts[0] == *id {
			selfAddr = parts[1]
		}
	}
	if selfAddr == "" {
		log.Fatalf("id %q not present in -peers", *id)
	}

	wal, err := raft.OpenWAL(filepath.Join(*dataDir, *id+".wal"))
	if err != nil {
		log.Fatalf("open wal: %v", err)
	}
	defer wal.Close()

	kv := store.New()
	node := raft.NewNode(*id, peerIDs(addrByPeer, *id), raft.NewHTTPTransport(addrByPeer), wal, kv)
	raft.RegisterRPC(http.DefaultServeMux, node)

	registerKV(http.DefaultServeMux, node)
	registerStatus(http.DefaultServeMux, node, kv, addrByPeer)
	http.DefaultServeMux.HandleFunc("/", dashboard(selfAddr, allAddrs(addrByPeer)))

	log.Printf("node %s listening on %s (wal: %s)", *id, selfAddr, filepath.Join(*dataDir, *id+".wal"))
	node.Start()
	log.Fatal(http.ListenAndServe(selfAddr, nil))
}

func peerIDs(all map[string]string, self string) []string {
	var ids []string
	for id := range all {
		if id != self {
			ids = append(ids, id)
		}
	}
	return ids
}

func allAddrs(all map[string]string) []string {
	var out []string
	for _, a := range all {
		out = append(out, a)
	}
	return out
}

// notLeader replies 503 with the leader hint so clients can retry elsewhere.
func notLeader(w http.ResponseWriter, err error) {
	leader := ""
	var nl raft.ErrNotLeader
	if errorsAs(err, &nl) {
		leader = nl.Leader
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": "not leader", "leader": leader})
}

func errorsAs(err error, target *raft.ErrNotLeader) bool {
	nl, ok := err.(raft.ErrNotLeader)
	if ok {
		*target = nl
	}
	return ok
}

func registerKV(mux *http.ServeMux, node *raft.Node) {
	submit := func(cmd store.Command, w http.ResponseWriter) {
		raw, _ := json.Marshal(cmd)
		result, err := node.SubmitAndWait(raw, 4*time.Second)
		if err != nil {
			if _, ok := err.(raft.ErrNotLeader); ok {
				notLeader(w, err)
				return
			}
			http.Error(w, err.Error(), http.StatusGatewayTimeout)
			return
		}
		var res store.Result
		if err := json.Unmarshal(result, &res); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if res.Error != "" {
			http.Error(w, res.Error, http.StatusBadRequest)
			return
		}
		writeJSON(w, res)
	}

	mux.HandleFunc("/kv", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut && r.Method != http.MethodPost {
			http.Error(w, "use PUT /kv with {\"key\",\"value\"}", http.StatusMethodNotAllowed)
			return
		}
		var body struct{ Key, Value string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Key == "" {
			http.Error(w, "body must be {\"key\":\"...\",\"value\":\"...\"}", http.StatusBadRequest)
			return
		}
		submit(store.Command{Op: "set", Key: body.Key, Value: body.Value}, w)
	})

	mux.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodGet:
			submit(store.Command{Op: "get", Key: key}, w)
		case http.MethodDelete:
			submit(store.Command{Op: "delete", Key: key}, w)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

func registerStatus(mux *http.ServeMux, node *raft.Node, kv *store.KV, addrs map[string]string) {
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		st := node.Status()
		st.ID = node.ID()
		if l, ok := addrs[st.LeaderID]; ok {
			st.LeaderID = l
		}
		writeJSON(w, map[string]any{
			"status":   st,
			"kv_count": kv.Len(),
		})
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
