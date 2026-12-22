package bench

import (
	"bytes"
	"encoding/csv"
	"testing"
)

func TestRoundTripAndSummary(t *testing.T) {
	pts := []Point{
		{T: 0, Produce: 100, Replicas: 1, Ready: 1},
		{T: 1, Produce: 100, Replicas: 4, Ready: 1, LagSeconds: 7},
		{T: 2, Produce: 100, Replicas: 4, Ready: 4, LagSeconds: 3},
		{T: 3, Produce: 100, Replicas: 2, Ready: 2},
		{T: 4, Produce: 100, Replicas: 6, Ready: 2},
		{T: 104, Produce: 100, Replicas: 3, Ready: 3},
	}
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	_ = w.Write(Header)
	for _, p := range pts {
		_ = w.Write(p.Row())
	}
	w.Flush()
	got, err := Read(&buf)
	if err != nil || len(got) != len(pts) || got[1] != pts[1] {
		t.Fatalf("round trip: %v %+v", err, got)
	}
	s := Summarize(got, 5, 60)
	if s.ScaleEvents != 4 || s.Flaps != 2 || s.MaxReplicas != 6 || s.MaxLagSeconds != 7 || s.SecondsOverSLO != 1 {
		t.Fatalf("%+v", s)
	}
	// (1 + 4 + 4 + 2 + 6*100) / 104
	if want := 611.0 / 104; s.AvgReplicas != want {
		t.Fatalf("avg %v want %v", s.AvgReplicas, want)
	}
}
