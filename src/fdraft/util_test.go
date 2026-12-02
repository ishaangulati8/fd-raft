package fdraft

import (
	"testing"

	ewma "fd-raft/fdraft/ewma"
)

func TestMinMax(t *testing.T) {
	if Min(1, 2) != 1 || Min(2, 1) != 1 || Max(1, 2) != 2 || Max(2, 1) != 2 {
		t.Fatal("Min/Max wrong")
	}
	if min(-1, 3) != -1 || max(-1, 3) != 3 {
		t.Fatal("min/max wrong")
	}
}

func TestRandRange(t *testing.T) {
	for i := 0; i < 1000; i++ {
		if v := RandRange(5, 8); v < 5 || v >= 8 {
			t.Fatalf("RandRange(5,8) = %d", v)
		}
	}
}

func TestNrand(t *testing.T) {
	seen := map[int64]bool{}
	for i := 0; i < 100; i++ {
		v := Nrand()
		if v < 0 || v >= 1<<62 {
			t.Fatalf("Nrand out of range: %d", v)
		}
		seen[v] = true
	}
	if len(seen) < 99 {
		t.Fatalf("Nrand produced %d unique values out of 100", len(seen))
	}
}

func TestToSubscript(t *testing.T) {
	cases := map[int]string{0: "₀", 7: "₇", 12: "₁₂", 305: "₃₀₅"}
	for in, want := range cases {
		if got := ToSubscript(in); got != want {
			t.Errorf("ToSubscript(%d) = %q, want %q", in, got, want)
		}
	}
}

func TestSuffix(t *testing.T) {
	if Suffix("abcdef", 3) != "def" || Suffix("ab", 5) != "ab" || Suffix("abc", 0) != "" {
		t.Fatal("Suffix wrong")
	}
}

func TestEwmaHeapOrdersByAverage(t *testing.T) {
	mk := func(id int, v float64) EwmaEntry {
		e := EwmaEntry{id: id, avg: ewma.NewEWMA(0.5)}
		e.addValue(v)
		return e
	}
	h := EwmaHeap{mk(1, 30), mk(2, 10)}
	if !h.Less(1, 0) || h.Less(0, 1) {
		t.Fatal("Less does not order by average")
	}
	h.Swap(0, 1)
	if h[0].id != 2 {
		t.Fatal("Swap failed")
	}
	h.Push(mk(3, 5))
	if h.Len() != 3 {
		t.Fatalf("Len = %d", h.Len())
	}
	if e := h.Pop(); e.id != 3 || h.Len() != 2 {
		t.Fatalf("Pop = %v, len %d", e, h.Len())
	}
}
