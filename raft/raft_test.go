package raft

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Ummah77/miniraft/store"
)

type clusterNode struct {
	node    *Node
	wal     *WAL
	walPath string
	addr    string
	srv     *http.Server
	ln      net.Listener
}

type cluster struct {
	t     *testing.T
	nodes map[string]*clusterNode
	addrs map[string]string
}

// startCluster spins up n live nodes over real HTTP on ephemeral ports, each
// with its own WAL in a temp dir.
func startCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t, nodes: map[string]*clusterNode{}, addrs: map[string]string{}}

	var listeners []net.Listener
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		listeners = append(listeners, ln)
		id := fmt.Sprintf("n%d", i)
		c.addrs[id] = "http://" + ln.Addr().String()
	}

	for i, ln := range listeners {
		id := fmt.Sprintf("n%d", i+1)
		walPath := filepath.Join(t.TempDir(), id+".wal")
		wal, err := OpenWAL(walPath)
		if err != nil {
			t.Fatalf("open wal: %v", err)
		}
		node := NewNode(id, peerIDsForTest(c.addrs, id), NewHTTPTransport(c.addrs), wal, store.New())
		mux := http.NewServeMux()
		RegisterRPC(mux, node)
		srv := &http.Server{Handler: mux}
		go srv.Serve(ln)
		c.nodes[id] = &clusterNode{node: node, wal: wal, walPath: walPath, addr: c.addrs[id], srv: srv, ln: ln}
	}

	for _, cn := range c.nodes {
		cn.node.Start()
	}
	t.Cleanup(c.stopAll)
	return c
}

func peerIDsForTest(addrs map[string]string, self string) []string {
	var ids []string
	for id := range addrs {
		if id != self {
			ids = append(ids, id)
		}
	}
	return ids
}

func (c *cluster) stopAll() {
	for _, cn := range c.nodes {
		cn.srv.Close()
		cn.node.Stop()
		cn.wal.Close()
	}
}

// stopOne shuts down a single node, simulating a crash (the WAL stays on disk).
func (c *cluster) stopOne(id string) {
	cn := c.nodes[id]
	cn.srv.Close()
	cn.node.Stop()
	cn.wal.Close()
	cn.ln.Close()
}

// restartOne restarts a node on the same port with its existing WAL, exactly
// like relaunching the process.
func (c *cluster) restartOne(id string) {
	c.t.Helper()
	cn := c.nodes[id]
	wal, err := OpenWAL(cn.walPath)
	if err != nil {
		c.t.Fatalf("reopen wal: %v", err)
	}
	node := NewNode(id, peerIDsForTest(c.addrs, id), NewHTTPTransport(c.addrs), wal, store.New())
	ln, err := net.Listen("tcp", cn.ln.Addr().String())
	if err != nil {
		c.t.Fatalf("relisten: %v", err)
	}
	mux := http.NewServeMux()
	RegisterRPC(mux, node)
	cn.srv = &http.Server{Handler: mux}
	go cn.srv.Serve(ln)
	cn.node = node
	cn.wal = wal
	cn.ln = ln
	node.Start()
}

// waitLeader polls until exactly one node reports leadership and returns it.
func (c *cluster) waitLeader(timeout time.Duration) *Node {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders := 0
		var out *Node
		for _, cn := range c.nodes {
			if st := cn.node.Status(); st.State == "leader" {
				leaders++
				out = cn.node
			}
		}
		if leaders == 1 {
			return out
		}
		time.Sleep(30 * time.Millisecond)
	}
	c.t.Fatal("no leader elected in time")
	return nil
}

func (c *cluster) setVia(leader *Node, k, v string) {
	c.t.Helper()
	cmd, _ := json.Marshal(store.Command{Op: "set", Key: k, Value: v})
	if _, err := leader.SubmitAndWait(cmd, commitTimeout); err != nil {
		c.t.Fatalf("set %s=%s: %v", k, v, err)
	}
}

func (c *cluster) getVia(n *Node, k string) (string, bool, error) {
	cmd, _ := json.Marshal(store.Command{Op: "get", Key: k})
	raw, err := n.SubmitAndWait(cmd, commitTimeout)
	if err != nil {
		return "", false, err
	}
	var res store.Result
	if err := json.Unmarshal(raw, &res); err != nil {
		return "", false, err
	}
	if res.Value == nil {
		return "", false, nil
	}
	return *res.Value, true, nil
}

func TestLeaderElection(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.waitLeader(5 * time.Second)
	leaderTerm := leader.Status().Term
	for _, cn := range c.nodes {
		if st := cn.node.Status(); st.Term < leaderTerm {
			t.Fatalf("node %s term %d behind leader term %d", st.ID, st.Term, leaderTerm)
		}
	}
}

func TestReplicationAndNotLeader(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.waitLeader(5 * time.Second)

	for i := 0; i < 10; i++ {
		c.setVia(leader, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}

	var follower *Node
	for _, cn := range c.nodes {
		if cn.node != leader {
			follower = cn.node
		}
	}
	cmd, _ := json.Marshal(store.Command{Op: "set", Key: "x", Value: "1"})
	_, err := follower.Submit(cmd)
	if nl, ok := err.(ErrNotLeader); !ok || nl.Leader != leader.ID() {
		t.Fatalf("follower Submit error = %v, want ErrNotLeader pointing at %s", err, leader.ID())
	}

	for i := 0; i < 10; i++ {
		v, ok, err := c.getVia(leader, fmt.Sprintf("k%d", i))
		if err != nil || !ok || v != fmt.Sprintf("v%d", i) {
			t.Fatalf("get k%d = (%q,%v,%v)", i, v, ok, err)
		}
	}
}

func TestLeaderFailover(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.waitLeader(5 * time.Second)
	c.setVia(leader, "before", "crash")

	c.stopOne(leader.ID())

	var newLeader *Node
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) && newLeader == nil {
		for _, cn := range c.nodes {
			if cn.node == leader {
				continue
			}
			if st := cn.node.Status(); st.State == "leader" {
				newLeader = cn.node
			}
		}
		if newLeader == nil {
			time.Sleep(30 * time.Millisecond)
		}
	}
	if newLeader == nil {
		t.Fatal("no new leader after crash")
	}

	c.setVia(newLeader, "after", "failover")
	v, ok, err := c.getVia(newLeader, "before")
	if err != nil || !ok || v != "crash" {
		t.Fatalf("data lost across failover: (%q,%v,%v)", v, ok, err)
	}
	if v, _, _ := c.getVia(newLeader, "after"); v != "failover" {
		t.Fatal("post-failover write missing")
	}
}

func TestRestartRestoresPersistedState(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.waitLeader(5 * time.Second)
	c.setVia(leader, "durable", "yes")

	var followerID string
	for id, cn := range c.nodes {
		if cn.node != leader {
			followerID = id
		}
	}
	c.stopOne(followerID)
	c.setVia(leader, "while-down", "written")

	c.restartOne(followerID)

	// the restarted node carries its persisted term, so a re-election is
	// legitimate; re-acquire whoever is leader now.
	newLeader := c.waitLeader(8 * time.Second)
	v, ok, err := c.getVia(newLeader, "while-down")
	if err != nil || !ok || v != "written" {
		t.Fatalf("cluster broken after restart: (%q,%v,%v)", v, ok, err)
	}
}

func TestConcurrentWritesAllApplied(t *testing.T) {
	c := startCluster(t, 3)
	leader := c.waitLeader(5 * time.Second)

	const writers, per = 5, 20
	var wg sync.WaitGroup
	errs := make(chan error, writers*per)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				cmd, _ := json.Marshal(store.Command{Op: "set", Key: fmt.Sprintf("w%d", w), Value: fmt.Sprintf("i%d", i)})
				if _, err := leader.SubmitAndWait(cmd, commitTimeout); err != nil {
					errs <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent write failed: %v", err)
	}
	for w := 0; w < writers; w++ {
		v, ok, err := c.getVia(leader, fmt.Sprintf("w%d", w))
		if err != nil || !ok || v == "" {
			t.Fatalf("missing key w%d after concurrent writes (%q,%v,%v)", w, v, ok, err)
		}
	}
}
