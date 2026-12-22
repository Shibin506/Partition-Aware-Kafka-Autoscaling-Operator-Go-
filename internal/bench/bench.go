// Package bench turns benchmark recordings into the numbers in the README.
package bench

import (
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
)

// Point is one recorded second.
type Point struct {
	T          float64 // seconds since the start of the run
	Produce    float64 // messages/s
	Consume    float64 // messages/s
	Lag        int64   // messages
	LagSeconds float64 // age of the oldest unconsumed message
	Replicas   int32   // desired replicas of the consumer Deployment
	Ready      int32
}

// Header is the CSV header the recorder writes.
var Header = []string{"t", "produce_rate", "consume_rate", "lag", "lag_seconds", "replicas", "ready"}

// Row formats a point for CSV.
func (p Point) Row() []string {
	return []string{
		strconv.FormatFloat(p.T, 'f', 1, 64), strconv.FormatFloat(p.Produce, 'f', 0, 64),
		strconv.FormatFloat(p.Consume, 'f', 0, 64), strconv.FormatInt(p.Lag, 10),
		strconv.FormatFloat(p.LagSeconds, 'f', 1, 64), strconv.Itoa(int(p.Replicas)), strconv.Itoa(int(p.Ready)),
	}
}

// Read parses a recorder CSV.
func Read(r io.Reader) ([]Point, error) {
	rows, err := csv.NewReader(r).ReadAll()
	if err != nil {
		return nil, err
	}
	out := make([]Point, 0, len(rows))
	for i, row := range rows {
		if i == 0 && row[0] == "t" {
			continue
		}
		if len(row) < 7 {
			return nil, fmt.Errorf("row %d: %d fields", i+1, len(row))
		}
		var p Point
		var errs [7]error
		p.T, errs[0] = strconv.ParseFloat(row[0], 64)
		p.Produce, errs[1] = strconv.ParseFloat(row[1], 64)
		p.Consume, errs[2] = strconv.ParseFloat(row[2], 64)
		p.Lag, errs[3] = strconv.ParseInt(row[3], 10, 64)
		p.LagSeconds, errs[4] = strconv.ParseFloat(row[4], 64)
		var n int64
		n, errs[5] = strconv.ParseInt(row[5], 10, 32)
		p.Replicas = int32(n)
		n, errs[6] = strconv.ParseInt(row[6], 10, 32)
		p.Ready = int32(n)
		for _, e := range errs {
			if e != nil {
				return nil, fmt.Errorf("row %d: %w", i+1, e)
			}
		}
		out = append(out, p)
	}
	return out, nil
}

// Summary of one run.
type Summary struct {
	Seconds        float64
	Messages       float64
	PeakProduce    float64
	AvgReplicas    float64 // time-weighted
	MaxReplicas    int32
	MaxLagSeconds  float64
	P99LagSeconds  float64
	SecondsOverSLO float64
	ScaleEvents    int
	Flaps          int
}

// Summarize computes the summary. A flap is a change of scaling direction
// within flapWindow seconds of the previous change; sloSeconds is the lag
// target.
func Summarize(pts []Point, sloSeconds, flapWindow float64) Summary {
	var s Summary
	if len(pts) < 2 {
		return s
	}
	s.Seconds = pts[len(pts)-1].T - pts[0].T
	lags := make([]float64, 0, len(pts))
	lastDir, lastT := 0, math.Inf(-1)
	for i, p := range pts {
		lags = append(lags, p.LagSeconds)
		if p.Replicas > s.MaxReplicas {
			s.MaxReplicas = p.Replicas
		}
		if p.Produce > s.PeakProduce {
			s.PeakProduce = p.Produce
		}
		if i == 0 {
			continue
		}
		dt := p.T - pts[i-1].T
		s.AvgReplicas += float64(pts[i-1].Replicas) * dt
		s.Messages += pts[i-1].Produce * dt
		if pts[i-1].LagSeconds > sloSeconds {
			s.SecondsOverSLO += dt
		}
		if p.Replicas != pts[i-1].Replicas {
			dir := 1
			if p.Replicas < pts[i-1].Replicas {
				dir = -1
			}
			s.ScaleEvents++
			if lastDir != 0 && dir != lastDir && p.T-lastT < flapWindow {
				s.Flaps++
			}
			lastDir, lastT = dir, p.T
		}
	}
	s.AvgReplicas /= s.Seconds
	sort.Float64s(lags)
	s.MaxLagSeconds = lags[len(lags)-1]
	s.P99LagSeconds = lags[int(math.Ceil(0.99*float64(len(lags))))-1]
	return s
}
