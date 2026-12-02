// Command chart reads the lines bench/run.sh prints, one a run, and writes the README's chart of each bridge's median
// time a call, in each direction, for light and dark pages. It prints every row's medians and ranges, and the chart's
// alternative text.
package main

import (
	"bufio"
	"cmp"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
)

type theme struct{ page, ink, muted, grid, own, others string }

var themes = map[string]theme{
	"light": {"#ffffff", "#1f2328", "#59636e", "#d1d9e0", "#2a78d6", "#818b98"},
	"dark":  {"#0d1117", "#f0f6fc", "#9198a1", "#3d444d", "#3987e5", "#656c76"},
}

const (
	width, left, right     = 760, 232, 112
	top, heading, row, bar = 4, 30, 38, 20
	gap                    = 10
	plot                   = width - left - right
	own                    = "holon-sh/mcp-bridge"
)

// The chart's groups: the directions bench/run.sh measures with an MCP 2025-06-18 client, which every bridge speaks.
var groups = []struct{ direction, title string }{
	{"serve", "stdio to HTTP"},
	{"connect", "HTTP to stdio"},
}

type result struct {
	direction, name string
	ms, calls       []float64
	failed          int
}

func main() {
	var results []*result
	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		fields := strings.Split(lines.Text(), "\t")
		if len(fields) != 5 || fields[4] == "failed" {
			fmt.Fprintln(os.Stderr, "chart: a run that failed:", lines.Text())
			os.Exit(1)
		}
		ms, err1 := strconv.ParseFloat(fields[2], 64)
		calls, err2 := strconv.ParseFloat(fields[3], 64)
		failed, err3 := strconv.Atoi(fields[4])
		if err1 != nil || err2 != nil || err3 != nil {
			fmt.Fprintln(os.Stderr, "chart: not a line bench prints:", lines.Text())
			os.Exit(1)
		}
		i := slices.IndexFunc(results, func(r *result) bool { return r.direction == fields[0] && r.name == fields[1] })
		if i < 0 {
			results = append(results, &result{direction: fields[0], name: fields[1]})
			i = len(results) - 1
		}
		r := results[i]
		r.ms, r.calls, r.failed = append(r.ms, ms), append(r.calls, calls), r.failed+failed
	}
	for _, r := range results {
		slices.Sort(r.ms)
		slices.Sort(r.calls)
		fmt.Printf("%-18s %-28s %s (%s to %s)  %6.0f calls/s (%.0f to %.0f)  %d runs, %d calls failed\n", r.direction, r.name,
			written(median(r.ms)), written(r.ms[0]), written(r.ms[len(r.ms)-1]),
			median(r.calls), r.calls[0], r.calls[len(r.calls)-1], len(r.ms), r.failed)
	}

	var charted [][]*result
	longest := 0.0
	var alt []string
	for _, group := range groups {
		var bars []*result
		for _, r := range results {
			if r.direction == group.direction && !strings.HasPrefix(r.name, "none") {
				bars = append(bars, r)
				longest = max(longest, median(r.ms))
			}
		}
		slices.SortStableFunc(bars, func(a, b *result) int { return cmp.Compare(median(a.ms), median(b.ms)) })
		charted = append(charted, bars)
		var times []string
		for _, r := range bars {
			times = append(times, r.name+" "+written(median(r.ms)))
		}
		alt = append(alt, group.title+": "+strings.Join(times, ", ")+".")
	}
	fmt.Println("alt: A bar chart of the median time of a tool call through each bridge. " + strings.Join(alt, " "))

	step := math.Pow(10, math.Floor(math.Log10(longest)))
	for _, finer := range []float64{step / 5, step / 2} {
		if longest/finer <= 5 {
			step = finer
			break
		}
	}
	end := math.Ceil(longest/step) * step

	for mode, t := range themes {
		var svg strings.Builder
		var body strings.Builder
		y := top
		for g, bars := range charted {
			if g > 0 {
				y += gap
			}
			fmt.Fprintf(&body, `<text x="%d" y="%d" font-size="13" font-weight="600" fill="%s">%s</text>`+"\n", left, y+heading-10, t.muted, groups[g].title)
			y += heading
			for tick := 0.0; tick <= end+step/2; tick += step {
				x := left + tick/end*plot
				fmt.Fprintf(&body, `<line x1="%.1f" y1="%d" x2="%.1f" y2="%d" stroke="%s"/>`+"\n", x, y, x, y+row*len(bars), t.grid)
			}
			for i, r := range bars {
				at, fill, weight := float64(y+row*i+(row-bar)/2), t.others, 400
				if r.name == own {
					fill, weight = t.own, 600
				}
				length := max(median(r.ms)/end*plot, 2)
				radius := min(4, length/2)
				fmt.Fprintf(&body, `<path d="M%d %.0fh%.1fa%.1f %.1f 0 0 1 %.1f %.1fv%.1fa%.1f %.1f 0 0 1 -%.1f %.1fh-%.1fz" fill="%s"/>`+"\n",
					left, at, length-radius, radius, radius, radius, radius, bar-2*radius, radius, radius, radius, radius, length-radius, fill)
				fmt.Fprintf(&body, `<text x="%d" y="%.1f" font-size="14" font-weight="%d" fill="%s" text-anchor="end">%s</text>`+"\n", left-12, at+bar/2+4.5, weight, t.ink, r.name)
				// The page's colour around the figure keeps a grid line from running through it.
				fmt.Fprintf(&body, `<text x="%.1f" y="%.1f" font-size="13" font-weight="%d" fill="%s" stroke="%s" stroke-width="4" paint-order="stroke">%s</text>`+"\n",
					left+length+8, at+bar/2+4.5, weight, t.ink, t.page, written(median(r.ms)))
			}
			y += row * len(bars)
		}
		for tick := 0.0; tick <= end+step/2; tick += step {
			label := "0"
			if tick > 0 {
				label = fmt.Sprintf("%g ms", tick)
			}
			fmt.Fprintf(&body, `<text x="%.1f" y="%d" font-size="12" fill="%s" text-anchor="middle">%s</text>`+"\n", left+tick/end*plot, y+18, t.muted, label)
		}
		height := y + 34
		fmt.Fprintf(&svg, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="%d" height="%d" role="img" font-family="-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, sans-serif">`+"\n",
			width, height, width, height)
		svg.WriteString(body.String())
		svg.WriteString("</svg>\n")
		if err := os.WriteFile(".github/benchmark-"+mode+".svg", []byte(svg.String()), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "chart:", err)
			os.Exit(1)
		}
	}
}

func median(sorted []float64) float64 { return sorted[len(sorted)/2] }

// written is a time to three figures or more, in microseconds under a millisecond.
func written(ms float64) string {
	value, unit := ms, "ms"
	if ms < 1 {
		value, unit = ms*1000, "µs"
	}
	switch {
	case value < 10:
		return fmt.Sprintf("%.2f %s", value, unit)
	case value < 100:
		return fmt.Sprintf("%.1f %s", value, unit)
	}
	return fmt.Sprintf("%.0f %s", value, unit)
}
