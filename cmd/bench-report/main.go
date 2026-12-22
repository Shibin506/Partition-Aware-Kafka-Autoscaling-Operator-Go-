// Command bench-report summarises recorder CSVs into a Markdown table.
//
//	bench-report -slo 5 operator=operator.csv keda=keda.csv fixed=fixed.csv
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/Shibin506/kafka-lag-autoscaler/internal/bench"
)

func main() {
	slo := flag.Float64("slo", 5, "lag target in seconds")
	flapWindow := flag.Float64("flap-window", 60, "a reversal of scaling direction within this many seconds is a flap")
	baseline := flag.String("baseline", "fixed", "run to compare pod counts against")
	flag.Parse()

	type run struct {
		name string
		s    bench.Summary
	}
	runs := make([]run, 0, flag.NArg())
	var base float64
	for _, arg := range flag.Args() {
		name, path, ok := strings.Cut(arg, "=")
		if !ok {
			fmt.Fprintln(os.Stderr, "arguments are name=file.csv")
			os.Exit(2)
		}
		f, err := os.Open(path)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		pts, err := bench.Read(f)
		_ = f.Close()
		if err != nil {
			fmt.Fprintln(os.Stderr, path+":", err)
			os.Exit(1)
		}
		s := bench.Summarize(pts, *slo, *flapWindow)
		if name == *baseline {
			base = s.AvgReplicas
		}
		runs = append(runs, run{name, s})
	}

	fmt.Printf("| run | minutes | messages | peak msg/s | avg pods | max pods | pods vs %s "+
		"| max lag s | p99 lag s | s over %gs | scale events | flaps |\n", *baseline, *slo)
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	for _, r := range runs {
		vs := "n/a"
		if base > 0 {
			vs = fmt.Sprintf("%+.0f%%", 100*(r.s.AvgReplicas/base-1))
		}
		fmt.Printf("| %s | %.1f | %.2fM | %.0f | %.2f | %d | %s | %.1f | %.1f | %.0f | %d | %d |\n",
			r.name, r.s.Seconds/60, r.s.Messages/1e6, r.s.PeakProduce, r.s.AvgReplicas, r.s.MaxReplicas, vs,
			r.s.MaxLagSeconds, r.s.P99LagSeconds, r.s.SecondsOverSLO, r.s.ScaleEvents, r.s.Flaps)
	}
}
