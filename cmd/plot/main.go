// Command plot draws replicas and lag-seconds over time for several runs as
// one SVG, from recorder CSVs (bench) or the simulator's -csv output.
//
//	plot -o docs/bench.svg operator=bench/results/operator.csv keda=...
//	plot -sim sim.csv -o docs/sim.svg
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"

	"github.com/Shibin506/kafka-lag-autoscaler/internal/bench"
)

type series struct {
	name string
	pts  []bench.Point
}

var colors = []string{"#2563eb", "#dc2626", "#d97706", "#059669", "#7c3aed"}

func main() {
	out := flag.String("o", "plot.svg", "output SVG")
	simCSV := flag.String("sim", "",
		"simulator CSV (policy,t,produce,lag,lag_seconds,pods,ready) instead of name=file args")
	title := flag.String("title", "", "chart title")
	maxLag := flag.Float64("max-lag", 40, "top of the lag-seconds axis")
	flag.Parse()

	var all []series
	var err error
	if *simCSV != "" {
		all, err = readSim(*simCSV)
	} else {
		all, err = readBench(flag.Args())
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for i := range all {
		all[i].pts = downsample(all[i].pts, 700)
	}
	if err := os.WriteFile(*out, []byte(render(all, *title, *maxLag)), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func readBench(args []string) ([]series, error) {
	out := make([]series, 0, len(args))
	for _, a := range args {
		name, path, ok := strings.Cut(a, "=")
		if !ok {
			return nil, fmt.Errorf("want name=file.csv, got %q", a)
		}
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		pts, err := bench.Read(f)
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		out = append(out, series{name, pts})
	}
	return out, nil
}

func readSim(path string) ([]series, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	idx := map[string]int{}
	var out []series
	for _, r := range rows[1:] {
		i, ok := idx[r[0]]
		if !ok {
			i = len(out)
			idx[r[0]] = i
			out = append(out, series{name: r[0]})
		}
		t, _ := strconv.ParseFloat(r[1], 64)
		prod, _ := strconv.ParseFloat(r[2], 64)
		ls, _ := strconv.ParseFloat(r[4], 64)
		pods, _ := strconv.Atoi(r[5])
		out[i].pts = append(out[i].pts, bench.Point{T: t, Produce: prod, LagSeconds: ls, Replicas: int32(pods)})
	}
	return out, nil
}

// render draws three stacked panels sharing the time axis: produce rate,
// replicas, lag seconds.
func render(all []series, title string, maxLag float64) string {
	const w, left, right, top, panelH, gap = 1000.0, 60.0, 20.0, 58.0, 150.0, 30.0
	h := top + 3*panelH + 2*gap + 50
	var tMax, pMax, rMax float64
	for _, s := range all {
		for _, p := range s.pts {
			tMax = math.Max(tMax, p.T)
			pMax = math.Max(pMax, p.Produce)
			rMax = math.Max(rMax, float64(p.Replicas))
		}
	}
	rMax = math.Ceil(rMax + 1)
	x := func(t float64) float64 { return left + (w-left-right)*t/math.Max(tMax, 1) }
	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" `+
		`font-family="sans-serif" font-size="12">`, w, h)
	fmt.Fprintf(&b, `<rect width="100%%" height="100%%" fill="white"/>`+
		`<text x="%.0f" y="22" font-size="15" font-weight="bold">%s</text>`, left, title)

	panel := func(i int, label string, yMax float64, val func(bench.Point) float64, only int) {
		y0 := top + float64(i)*(panelH+gap)
		y := func(v float64) float64 { return y0 + panelH - panelH*math.Min(v, yMax)/yMax }
		fmt.Fprintf(&b, `<text x="%.0f" y="%.0f" fill="#374151">%s</text>`, left, y0-6, label)
		for k := 0; k <= 4; k++ {
			v := yMax * float64(k) / 4
			fmt.Fprintf(&b, `<line x1="%.0f" x2="%.0f" y1="%.1f" y2="%.1f" stroke="#e5e7eb"/>`, left, w-right, y(v), y(v))
			fmt.Fprintf(&b, `<text x="%.0f" y="%.1f" text-anchor="end" fill="#6b7280">%s</text>`, left-6, y(v)+4, short(v))
		}
		for si, s := range all {
			if only >= 0 && si != only {
				continue
			}
			var d strings.Builder
			for j, p := range s.pts {
				cmd := "L"
				if j == 0 {
					cmd = "M"
				}
				fmt.Fprintf(&d, "%s%.1f,%.1f", cmd, x(p.T), y(val(p)))
			}
			fmt.Fprintf(&b, `<path d="%s" fill="none" stroke="%s" stroke-width="1.4"/>`, d.String(), colors[si%len(colors)])
		}
	}
	panel(0, "produce rate (msg/s)", math.Max(pMax*1.05, 1), func(p bench.Point) float64 { return p.Produce }, 0)
	panel(1, "consumer pods", rMax, func(p bench.Point) float64 { return float64(p.Replicas) }, -1)
	panel(2, fmt.Sprintf("lag (seconds, clipped at %.0f)", maxLag), maxLag,
		func(p bench.Point) float64 { return p.LagSeconds }, -1)

	yAxis := top + 3*panelH + 2*gap
	for k := 0; k <= 6; k++ {
		t := tMax * float64(k) / 6
		fmt.Fprintf(&b, `<text x="%.1f" y="%.0f" text-anchor="middle" fill="#6b7280">%.0f min</text>`, x(t), yAxis+16, t/60)
	}
	for si, s := range all {
		lx := left + float64(si)*170
		fmt.Fprintf(&b, `<rect x="%.0f" y="%.0f" width="14" height="4" fill="%s"/><text x="%.0f" y="%.0f">%s</text>`,
			lx, yAxis+33, colors[si%len(colors)], lx+20, yAxis+38, s.name)
	}
	b.WriteString(`</svg>`)
	return b.String()
}

// downsample keeps at most n points, taking the maximum of each bucket so
// short spikes stay visible.
func downsample(pts []bench.Point, n int) []bench.Point {
	if len(pts) <= n {
		return pts
	}
	step := (len(pts) + n - 1) / n
	out := make([]bench.Point, 0, n)
	for i := 0; i < len(pts); i += step {
		m := pts[i]
		for _, p := range pts[i:min(i+step, len(pts))] {
			m.Produce = math.Max(m.Produce, p.Produce)
			m.LagSeconds = math.Max(m.LagSeconds, p.LagSeconds)
			m.Replicas = max(m.Replicas, p.Replicas)
		}
		out = append(out, m)
	}
	return out
}

func short(v float64) string {
	if v >= 1000 {
		return strconv.FormatFloat(v/1000, 'f', 0, 64) + "k"
	}
	return strconv.FormatFloat(v, 'f', 0, 64)
}
