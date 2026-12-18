package main

import (
	"encoding/json"
	"html/template"
	"net/http"
	"sort"
	"time"
)

// dashboard serves a single-page cluster monitor. On each request the node
// fans out to every peer's /status (short timeout) and renders the rows, so
// the page works with plain HTML + meta refresh and no client-side JS.
func dashboard(selfAddr string, addrs []string) http.HandlerFunc {
	client := &http.Client{Timeout: 300 * time.Millisecond}
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		sort.Strings(addrs)
		rows := make([]row, 0, len(addrs))
		for _, addr := range addrs {
			rows = append(rows, fetchRow(client, addr))
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = tpl.Execute(w, page{Self: selfAddr, Nodes: rows})
	}
}

type rowStatus struct {
	ID          string `json:"id"`
	State       string `json:"state"`
	Term        int64  `json:"term"`
	LeaderID    string `json:"leader_id"`
	CommitIndex int64  `json:"commit_index"`
	LastApplied int64  `json:"last_applied"`
	LogLength   int64  `json:"log_length"`
}

type row struct {
	Addr   string
	S      rowStatus
	Keys   int64
	Online bool
}

type page struct {
	Self  string
	Nodes []row
}

func fetchRow(c *http.Client, addr string) row {
	r := row{Addr: addr}
	resp, err := c.Get(addr + "/status")
	if err != nil {
		return r
	}
	defer resp.Body.Close()
	var body struct {
		Status  rowStatus `json:"status"`
		KVCount int64     `json:"kv_count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return r
	}
	r.S = body.Status
	r.Keys = body.KVCount
	r.Online = true
	return r
}

var tpl = template.Must(template.New("dash").Parse(`<!doctype html>
<html><head><meta charset="utf-8"><title>MiniRaft cluster</title>
<meta http-equiv="refresh" content="2">
<style>
 body{font-family:ui-monospace,Menlo,Consolas,monospace;background:#0d1117;color:#c9d1d9;margin:2rem}
 h1{color:#58a6ff;font-weight:600}
 table{border-collapse:collapse;margin-top:1rem}
 td,th{border:1px solid #30363d;padding:.45rem .9rem;text-align:left}
 th{color:#8b949e;font-weight:600}
 .leader{color:#3fb950;font-weight:700}
 .follower{color:#d29922}
 .candidate{color:#f85149}
 .offline{color:#8b949e;font-style:italic}
 small{color:#8b949e}
</style></head><body>
<h1>MiniRaft cluster</h1>
<small>auto-refreshes every 2s &middot; you are viewing {{.Self}}</small>
<table>
<tr><th>node</th><th>state</th><th>term</th><th>leader</th><th>commit</th><th>applied</th><th>log</th><th>keys</th></tr>
{{range .Nodes}}
 {{if .Online}}<tr><td>{{.Addr}}</td><td class="{{.S.State}}">{{.S.State}}</td><td>{{.S.Term}}</td><td>{{.S.LeaderID}}</td><td>{{.S.CommitIndex}}</td><td>{{.S.LastApplied}}</td><td>{{.S.LogLength}}</td><td>{{.Keys}}</td></tr>
 {{else}}<tr><td>{{.Addr}}</td><td class="offline" colspan="7">offline</td></tr>{{end}}
{{end}}
</table>
</body></html>`))
