package report_test

import (
	"bytes"
	"regexp"
	"strings"
	"testing"

	"github.com/StanislavSizhuk/crdtsim/metrics"
	"github.com/StanislavSizhuk/crdtsim/report"
)

func section() report.Section {
	stats := grid("star", "gossip")
	conv := func(mode, topo string, mean float64) metrics.Stat {
		s := stat("orset", mode, topo, "4", "converged", mean, 0)
		s.Seeds = 3
		return s
	}
	stats = append(stats, conv("state", "star", 1), conv("op", "gossip", 2.0/3))
	return report.Section{
		Dir: "e2", Name: "e2-traffic", Description: "Трафік <і> розмір.", Config: "name: e2-traffic\n",
		Spec:    report.Spec{Table: []string{"traffic_bytes"}, Charts: []report.Chart{trafficChart}},
		Summary: stats,
	}
}

// T5.2 criterion: the report opens without network. It is one file with
// no scripts, links, external images, fonts or styles; the only URLs are
// the XML namespaces of the inline SVG, which a browser never fetches.
func TestWriteHTMLSelfContained(t *testing.T) {
	var buf bytes.Buffer
	if err := report.WriteHTML(&buf, nil, []report.Section{section()}); err != nil {
		t.Fatal(err)
	}
	html := buf.String()
	for _, banned := range []string{"<script", "<link", "<img", "<iframe", "<object", "src=", "@import", "url(", "@font-face"} {
		if strings.Contains(strings.ToLower(html), banned) {
			t.Errorf("html contains %q", banned)
		}
	}
	for _, u := range regexp.MustCompile(`[a-z]+://[^"' <>]*`).FindAllString(html, -1) {
		if u != "http://www.w3.org/2000/svg" && u != "http://www.w3.org/1999/xlink" {
			t.Errorf("html refers to %s", u)
		}
	}
	if got := strings.Count(html, "<svg"); got != 1 {
		t.Errorf("%d inline svg elements, want 1", got)
	}
	for _, want := range []string{
		`<html lang="uk">`, `<meta charset="utf-8">`,
		"e2-traffic", "Трафік &lt;і&gt; розмір.", "name: e2-traffic", // escaped text
		"Дані не заморожено",
		`<td class="ok">3/3</td>`, `<td class="bad">2/3</td>`, // convergence
		"Трафік від кількості реплік", // figure caption
	} {
		if !strings.Contains(html, want) {
			t.Errorf("html has no %q", want)
		}
	}
}

// §12.2: the summary table shows mean ± ci95 rounded, with the exact
// numbers in the title, and only the label columns that differ.
func TestWriteHTMLSummaryTable(t *testing.T) {
	sec := section()
	sec.Summary = []metrics.Stat{
		stat("orset", "state", "star", "4", "traffic_bytes", 1234.5678, 12.3456),
		stat("orset", "delta", "star", "4", "traffic_bytes", 99, 0),
	}
	sec.Summary[1].Seeds = 1
	sec.Spec.Charts = nil
	meta := &report.Meta{Commit: "abc1234", GoVersion: "go1.26.10", Date: "2026-11-12T10:00:00Z", RAMBytes: 8 << 30}
	var buf bytes.Buffer
	if err := report.WriteHTML(&buf, meta, []report.Section{sec}); err != nil {
		t.Fatal(err)
	}
	html := buf.String()
	for _, want := range []string{
		"<th>режим</th><th>traffic_bytes</th>", // only mode differs
		`title="mean 1234.5678, ci95 12.3456, seeds 10">1235 ± 12.35</td>`,
		`title="mean 99, ci95 0, seeds 1">99.00</td>`,
		"<td>стан</td>", "<td>дельта</td>",
		"abc1234", "go1.26.10", "8.0 ГіБ",
	} {
		if !strings.Contains(html, want) {
			t.Errorf("html has no %q", want)
		}
	}
	if strings.Index(html, "<td>стан</td>") > strings.Index(html, "<td>дельта</td>") {
		t.Error("state row after delta row")
	}
	if strings.Contains(html, "<th>тип</th>") || strings.Contains(html, "не заморожено") {
		t.Error("html shows a column that does not differ, or says frozen data is not frozen")
	}
}
