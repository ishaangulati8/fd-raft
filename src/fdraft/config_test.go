package fdraft

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/sasha-s/go-deadlock"
)

// chdir switches into dir for the duration of the test.
func chdir(t *testing.T, dir string) {
	t.Helper()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(old) })
}

func TestBuildConfigLoadsShippedFiles(t *testing.T) {
	chdir(t, "..") // BuildConfig reads ./files relative to the binary's working dir (src/)
	for _, n := range []int{5, 7, 9} {
		cfg := BuildConfig(n)
		if len(cfg.Nodes) != n {
			t.Errorf("config-%d.json has %d nodes", n, len(cfg.Nodes))
		}
	}
}

// Every shipped config must be usable by getNearestNodes and by the RPC layer.
func TestShippedConfigsAreValid(t *testing.T) {
	files, err := filepath.Glob("../files/config-*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no config files found: %v", err)
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		var cfg Config
		if err := json.Unmarshal(data, &cfg); err != nil {
			t.Errorf("%s: %v", f, err)
			continue
		}
		seenAddr := map[string]bool{}
		for i, node := range cfg.Nodes {
			if node.Id != i {
				t.Errorf("%s: node at position %d has id %d (ids are used as indexes)", f, i, node.Id)
			}
			if node.Address == "" || seenAddr[node.Address] {
				t.Errorf("%s: node %d has empty or duplicate address %q", f, i, node.Address)
			}
			seenAddr[node.Address] = true
			if len(node.NearByNodes) < COMMIT_QUORUM_SIZE {
				t.Errorf("%s: node %d has %d nearByNodes, need >= %d", f, i, len(node.NearByNodes), COMMIT_QUORUM_SIZE)
			}
			for _, nb := range node.NearByNodes {
				if nb == i || nb < 0 || nb >= len(cfg.Nodes) {
					t.Errorf("%s: node %d has invalid nearByNode %d", f, i, nb)
				}
			}
		}
	}
}

func TestConfigJSONFieldNames(t *testing.T) {
	var cfg Config
	raw := `{"nodes":[{"id":0,"address":"a:1","zone":2,"name":"n0","nearByNodes":[1,2]}]}`
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatal(err)
	}
	n := cfg.Nodes[0]
	if n.Address != "a:1" || n.Zone != 2 || n.Name != "n0" || len(n.NearByNodes) != 2 {
		t.Fatalf("decoded node = %+v", n)
	}
}

func TestGetAtIndex(t *testing.T) {
	cfg := Config{Nodes: testNodes(3)}
	if n, err := cfg.GetAtIndex(2); err != nil || n.Id != 2 {
		t.Fatalf("GetAtIndex(2) = %+v, %v", n, err)
	}
	if _, err := cfg.GetAtIndex(-1); err == nil {
		t.Error("GetAtIndex(-1) returned no error")
	}
}

// GetAtIndex(len) should return an error, not panic with index out of range.
func TestGetAtIndexOutOfRange(t *testing.T) {
	cfg := Config{Nodes: testNodes(3)}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("GetAtIndex(len) panicked: %v", r)
		}
	}()
	if _, err := cfg.GetAtIndex(3); err == nil {
		t.Error("GetAtIndex(len) returned no error")
	}
}

func mustPanicWith(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", what)
		}
	}()
	f()
}

func TestBuildConfigBadFiles(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "files"), 0o755)
	chdir(t, dir)
	mustPanicWith(t, "missing config", func() { BuildConfig(5) })
	os.WriteFile(filepath.Join(dir, "files", "config-7.json"), []byte(`{"nodes": [`), 0o644)
	mustPanicWith(t, "truncated JSON", func() { BuildConfig(7) })
	os.WriteFile(filepath.Join(dir, "files", "config-9.json"), []byte(`{"nodes": 3}`), 0o644)
	mustPanicWith(t, "wrong JSON type", func() { BuildConfig(9) })
}

// Any count other than 5, 7 or 9 reads files/config.json.
func TestBuildConfigDefaultFile(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "files"), 0o755)
	os.WriteFile(filepath.Join(dir, "files", "config.json"), []byte(`{"nodes":[{"id":0,"address":"a:1"}]}`), 0o644)
	chdir(t, dir)
	if cfg := BuildConfig(3); len(cfg.Nodes) != 1 || cfg.Nodes[0].Address != "a:1" {
		t.Fatalf("config = %+v", cfg)
	}
}

// writeLocalConfig writes files/config-5.json in dir with five free loopback ports.
func writeLocalConfig(t *testing.T, dir string) Config {
	t.Helper()
	nodes := testNodes(5)
	for i := range nodes {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		nodes[i].Address = ln.Addr().String()
		ln.Close()
	}
	cfg := Config{Nodes: nodes}
	data, _ := json.Marshal(cfg)
	os.MkdirAll(filepath.Join(dir, "files"), 0o755)
	if err := os.WriteFile(filepath.Join(dir, "files", "config-5.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestMakeClerkLoadsConfig(t *testing.T) {
	dir := t.TempDir()
	cfg := writeLocalConfig(t, dir)
	chdir(t, dir)
	ck := MakeClerk(5)
	if !reflect.DeepEqual(ck.config, cfg) || ck.opId != 1 || len(ck.servers) != 0 {
		t.Fatalf("clerk = %+v", ck)
	}
}

// MakeServer starts node id from the config on its configured port, with its
// files under ./files; wg is released once Kill stops it.
func TestMakeServerServesAndStops(t *testing.T) {
	dir := t.TempDir()
	cfg := writeLocalConfig(t, dir)
	chdir(t, dir)
	var wg deadlock.WaitGroup
	wg.Add(1)
	s := MakeServer(2, 0, 5, &wg)
	killed := false
	defer func() {
		if !killed {
			s.Kill()
		}
	}()
	wd, _ := os.Getwd() // dir with symlinks resolved (/var -> /private/var on macOS)
	if got := s.Proxy.kvServer.rf.persister.raftFile; got != filepath.Join(wd, "files", "raft_2") {
		t.Fatalf("persister file %q, want it under %s", got, wd)
	}
	conn, err := net.Dial("tcp", cfg.Nodes[2].Address)
	if err != nil {
		t.Fatalf("server not listening on %s: %v", cfg.Nodes[2].Address, err)
	}
	conn.Close()
	s.Proxy.PrintRfLogs()
	s.Kill()
	killed = true
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("wg not released after Kill")
	}
}

func TestMakeServerRejectsBadAddress(t *testing.T) {
	dir := t.TempDir()
	os.MkdirAll(filepath.Join(dir, "files"), 0o755)
	data, _ := json.Marshal(Config{Nodes: []Node{{Id: 0, Address: "no-port"}}})
	os.WriteFile(filepath.Join(dir, "files", "config-5.json"), data, 0o644)
	chdir(t, dir)
	var wg deadlock.WaitGroup
	mustPanicWith(t, "address without a port", func() { MakeServer(0, 0, 5, &wg) })
}
