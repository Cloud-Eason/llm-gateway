package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
)

// Curves: rates against the threshold on the test split, as small-multiple SVG charts (one panel per
// source) plus a CSV with the same numbers. The y axis is logarithmic so hit rates (tens of percent)
// and false-hit rates (around the 1% limit) are readable in one panel; zero is drawn at the floor.

const plotFrom = 0.95 // the interesting range; everything below is far from any usable threshold

type series struct {
	name  string
	slot  string // CSS class: s1 (hits), s2 (wrong hits), s3 (false hits), ref (bad hits / all)
	rates []rate // one per threshold in thresholds()
}

type panel struct {
	title  string
	chosen float64
	series []series
}

const svgStyle = `<style>
.bg{fill:#fcfcfb}.t1{fill:#0b0b0b}.t2{fill:#52514e}.mu{fill:#898781}.grid{stroke:#e1e0d9}.axis{stroke:#c3c2b7}
.s1{stroke:#2a78d6}.s2{stroke:#eb6834}.s3{stroke:#1baf7a}.ref{stroke:#52514e;stroke-dasharray:4 3}.lim{stroke:#898781;stroke-dasharray:2 3}
.f1{fill:#2a78d6}.f2{fill:#eb6834}.f3{fill:#1baf7a}.fref{fill:#52514e}
@media (prefers-color-scheme: dark){.bg{fill:#1a1a19}.t1{fill:#f0efec}.t2{fill:#c3c2b7}.grid{stroke:#2c2c2a}.axis{stroke:#383835}
.s1{stroke:#3987e5}.s2{stroke:#d95926}.s3{stroke:#199e70}.ref{stroke:#c3c2b7}.f1{fill:#3987e5}.f2{fill:#d95926}.f3{fill:#199e70}.fref{fill:#c3c2b7}}
text{font-family:system-ui,-apple-system,"Segoe UI",sans-serif;font-size:12px}
</style>`

func writePlot(path, title, note string, panels []panel) error {
	const (
		pw, ph   = 360.0, 220.0 // plot area of one panel
		ml, mr   = 52.0, 20.0
		mt, mb   = 34.0, 40.0
		top      = 84.0 // title, note and legend
		cols     = 2
		yLo, yHi = -3.0, 0.0 // log10 of 0.1% and 100%
	)
	rows := (len(panels) + cols - 1) / cols
	w := cols * (ml + pw + mr)
	h := top + float64(rows)*(mt+ph+mb)
	ts := thresholds()
	x := func(t float64) float64 { return (t - plotFrom) / (1 - plotFrom) * pw }
	y := func(p float64) float64 { return (yHi - math.Log10(math.Max(p, 0.001))) / (yHi - yLo) * ph }

	var b strings.Builder
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" width="%.0f" height="%.0f">`+"\n%s\n", w, h, w, h, svgStyle)
	fmt.Fprintf(&b, `<rect class="bg" width="%.0f" height="%.0f"/>`+"\n", w, h)
	fmt.Fprintf(&b, `<text class="t1" x="16" y="24" style="font-size:15px;font-weight:600">%s</text>`+"\n", title)
	fmt.Fprintf(&b, `<text class="t2" x="16" y="44">%s</text>`+"\n", note)
	// Legend: every series name that appears, in slot order.
	lx := 16.0
	seen := map[string]bool{}
	for _, p := range panels {
		for _, s := range p.series {
			if seen[s.name] {
				continue
			}
			seen[s.name] = true
			fmt.Fprintf(&b, `<line class="%s" x1="%.0f" y1="64" x2="%.0f" y2="64" stroke-width="2"/><text class="t2" x="%.0f" y="68">%s</text>`+"\n", s.slot, lx, lx+20, lx+26, s.name)
			lx += 34 + 7*float64(len(s.name))
		}
	}
	fmt.Fprintf(&b, `<line class="lim" x1="%.0f" y1="64" x2="%.0f" y2="64" stroke-width="1"/><text class="t2" x="%.0f" y="68">1%% limit</text>`+"\n", lx, lx+20, lx+26)

	for i, p := range panels {
		ox := float64(i%cols)*(ml+pw+mr) + ml
		oy := top + float64(i/cols)*(mt+ph+mb) + mt
		fmt.Fprintf(&b, `<g transform="translate(%.0f,%.0f)">`+"\n", ox, oy)
		fmt.Fprintf(&b, `<text class="t1" x="0" y="-12" style="font-weight:600">%s</text>`+"\n", p.title)
		for _, d := range []float64{0.001, 0.01, 0.1, 1} {
			fmt.Fprintf(&b, `<line class="grid" x1="0" x2="%.0f" y1="%.1f" y2="%.1f"/><text class="mu" x="-6" y="%.1f" text-anchor="end">%s</text>`+"\n",
				pw, y(d), y(d), y(d)+4, strings.TrimSuffix(fmt.Sprintf("%g%%", 100*d), ".0%"))
		}
		for t := plotFrom; t <= 1.0001; t += 0.01 {
			fmt.Fprintf(&b, `<text class="mu" x="%.1f" y="%.0f" text-anchor="middle">%.2f</text>`+"\n", x(t), ph+16, t)
		}
		fmt.Fprintf(&b, `<line class="axis" x1="0" x2="%.0f" y1="%.0f" y2="%.0f"/>`+"\n", pw, ph, ph)
		fmt.Fprintf(&b, `<line class="lim" x1="0" x2="%.0f" y1="%.1f" y2="%.1f"/>`+"\n", pw, y(maxFalse), y(maxFalse))
		fmt.Fprintf(&b, `<line class="axis" x1="%.1f" x2="%.1f" y1="0" y2="%.0f"/><text class="t2" x="%.1f" y="-2" text-anchor="end">chosen %.3f</text>`+"\n",
			x(p.chosen), x(p.chosen), ph, x(p.chosen)-3, p.chosen)
		for _, s := range p.series {
			var pts []string
			for j, t := range ts {
				if t >= plotFrom-1e-9 {
					pts = append(pts, fmt.Sprintf("%.1f,%.1f", x(t), y(s.rates[j].P())))
				}
			}
			fmt.Fprintf(&b, `<polyline class="%s" fill="none" stroke-width="2" stroke-linejoin="round" points="%s"/>`+"\n", s.slot, strings.Join(pts, " "))
		}
		fmt.Fprintf(&b, `<text class="mu" x="%.0f" y="%.0f" text-anchor="middle">threshold (cosine similarity)</text>`+"\n", pw/2, ph+32)
		b.WriteString("</g>\n")
	}
	b.WriteString("</svg>\n")
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

// writeCurves writes the pairwise and retrieval curves (test split) as SVG and CSV next to the report.
func (r *report) writeCurves(name string) error {
	ts := thresholds()
	var csv strings.Builder
	csv.WriteString("evaluation,set,index_size,threshold,hit_rate,false_hit_rate,wrong_hit_rate,bad_hits_over_all\n")

	var pp []panel
	for _, p := range r.pairwise {
		if p.Name == "en: qqp + selfbuilt" {
			continue
		}
		hit, fh := make([]rate, len(ts)), make([]rate, len(ts))
		for i, t := range ts {
			hit[i], fh[i] = pairRates(p.Test, t)
			fmt.Fprintf(&csv, "pairwise,%s,,%.3f,%.5f,%.5f,,\n", p.Name, t, hit[i].P(), fh[i].P())
		}
		pp = append(pp, panel{title: p.Name, chosen: p.Threshold, series: []series{
			{"hit rate (paraphrases)", "s1", hit}, {"false-hit rate (hard negatives)", "s3", fh}}})
	}
	if err := writePlot(filepath.Join(r.cfg.out, name+"_pairwise.svg"), "Pairwise: rates against the threshold (test split, "+r.cfg.model+")",
		"Log scale; 0 is drawn at 0.1%. The chosen threshold comes from the tune split.", pp); err != nil {
		return err
	}

	var rp []panel
	best := map[string]retrievalResult{}
	for _, x := range r.retrieval {
		if x.Split == "test" && x.Size > best[x.Source].Size {
			best[x.Source] = x
		}
	}
	for _, src := range []string{"qqp", "paws", "selfbuilt", "pawsx_zh"} {
		x, ok := best[src]
		if !ok {
			continue
		}
		chosen, _ := pickRetrieval(r.find(src, "tune", x.Size))
		var c, wr, f, bad []rate
		for _, t := range ts {
			rr := ratesAt(x.Queries, t)
			c, wr, f, bad = append(c, rr.Correct), append(wr, rr.Wrong), append(f, rr.False), append(bad, rr.Bad)
			fmt.Fprintf(&csv, "retrieval,%s,%d,%.3f,%.5f,%.5f,%.5f,%.5f\n", src, x.Size, t, rr.Correct.P(), rr.False.P(), rr.Wrong.P(), rr.Bad.P())
		}
		rp = append(rp, panel{title: fmt.Sprintf("%s (index %d)", src, x.Size), chosen: chosen, series: []series{
			{"correct hits", "s1", c}, {"wrong hits", "s2", wr}, {"false hits", "s3", f}, {"bad hits / all queries", "ref", bad}}})
	}
	if err := writePlot(filepath.Join(r.cfg.out, name+"_retrieval.svg"), "Retrieval: rates against the threshold (test split, "+r.cfg.model+")",
		"Log scale; 0 is drawn at 0.1%. Largest index size per source; the chosen threshold comes from the tune split.", rp); err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(r.cfg.out, name+"_curves.csv"), []byte(csv.String()), 0o644)
}
