package fdraft

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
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
