package ewma

import (
	"math"
	"testing"
)

func TestEmptyReturnsZero(t *testing.T) {
	if got := NewEWMA(0.5).GetEWMA(); got != 0 {
		t.Fatalf("empty EWMA = %v, want 0", got)
	}
}

func TestFirstValueIsAverage(t *testing.T) {
	e := NewEWMA(0.5)
	e.AddValue(42)
	if got := e.GetEWMA(); got != 42 {
		t.Fatalf("EWMA after one value = %v, want 42", got)
	}
}

func TestWeightedUpdate(t *testing.T) {
	e := NewEWMA(0.75)
	e.AddValue(100)
	e.AddValue(0)  // 0.75*100 + 0.25*0 = 75
	e.AddValue(20) // 0.75*75 + 0.25*20 = 61.25
	if got := e.GetEWMA(); math.Abs(got-61.25) > 1e-9 {
		t.Fatalf("EWMA = %v, want 61.25", got)
	}
}

func TestInvalidWeightFallsBackToDefault(t *testing.T) {
	for _, wf := range []float64{-0.1, 1.5} {
		e := NewEWMA(wf)
		if e.weightingFactor != DefaultWeightingFactor {
			t.Errorf("NewEWMA(%v) weight = %v, want default", wf, e.weightingFactor)
		}
	}
}

func TestSize(t *testing.T) {
	if NewEWMA(0.5).Size() != 1 {
		t.Fatal("Size != 1")
	}
}
