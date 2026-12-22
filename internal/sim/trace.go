package sim

import (
	"math"
	"math/rand"
)

// BurstTrace is a steady base rate with short bursts: every 90-180 s the
// rate jumps to peak for 10-45 s. noise is the relative jitter of each
// second (0.05 = +/-5%). Seeded, so runs repeat exactly.
func BurstTrace(seconds int, base, peak, noise float64, seed int64) []float64 {
	r := rand.New(rand.NewSource(seed))
	out := make([]float64, seconds)
	next := 60 + r.Intn(60)
	burstEnd := -1
	for t := range out {
		if t == next {
			burstEnd = t + 10 + r.Intn(36)
			next = burstEnd + 90 + r.Intn(91)
		}
		rate := base
		if t < burstEnd {
			rate = peak
		}
		out[t] = rate * (1 + noise*(2*r.Float64()-1))
	}
	return out
}

// DiurnalTrace is a daily traffic curve compressed into period seconds
// (low at the start, high in the middle) with short bursts to peak on top:
// every gapMin-gapMax seconds the rate jumps to peak for 10-45 s.
func DiurnalTrace(seconds, period int, low, high, peak float64, gapMin, gapMax int, noise float64, seed int64) []float64 {
	r := rand.New(rand.NewSource(seed))
	out := make([]float64, seconds)
	next := gapMin + r.Intn(gapMax-gapMin+1)
	burstEnd := -1
	for t := range out {
		if t == next {
			burstEnd = t + 10 + r.Intn(36)
			next = burstEnd + gapMin + r.Intn(gapMax-gapMin+1)
		}
		phase := 2 * math.Pi * float64(t) / float64(period)
		rate := low + (high-low)*(0.5-0.5*math.Cos(phase))
		if t < burstEnd {
			rate = peak
		}
		out[t] = rate * (1 + noise*(2*r.Float64()-1))
	}
	return out
}
