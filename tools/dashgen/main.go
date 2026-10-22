// Command dashgen generates the Grafana dashboard JSON (configuration as code, DESIGN.md §15.6) and provides two checks:
//
//	go run ./tools/dashgen                        # generate deploy/grafana/dashboards/llm-gateway.json
//	go run ./tools/dashgen -rules out.yml         # write each panel's expression as a recording rule, so promtool check rules can validate the PromQL
//	go run ./tools/dashgen -check http://localhost:9090   # query each panel against a running Prometheus and report panels with no data
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const defaultOut = "deploy/grafana/dashboards/llm-gateway.json"

func main() {
	out := flag.String("out", defaultOut, "where to write the dashboard JSON")
	rules := flag.String("rules", "", "write every panel expression as a recording rule to this file (for promtool check rules)")
	check := flag.String("check", "", "Prometheus base URL: query every panel and report panels without data")
	flag.Parse()

	var err error
	switch {
	case *rules != "":
		err = os.WriteFile(*rules, rulesFile(), 0o644)
	case *check != "":
		err = checkData(*check)
	default:
		var b []byte
		if b, err = render(); err == nil {
			err = os.WriteFile(*out, b, 0o644)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "dashgen:", err)
		os.Exit(1)
	}
}

// ---- Panel descriptions ----

type query struct{ Expr, Legend string }

type panel struct {
	Title, Type, Unit, Description string
	Width, Height                  int
	Queries                        []query
	Exempt                         string // non-empty: reason for exemption from the "must return data" check
}

type row struct {
	Title  string
	Panels []panel
}

type variable struct{ Name, Query string }

func q(expr, legend string) query { return query{Expr: expr, Legend: legend} }

func ts(title, unit string, width int, qs ...query) panel {
	return panel{Title: title, Type: "timeseries", Unit: unit, Width: width, Height: 8, Queries: qs}
}

func stat(title, unit string, width int, desc string, qs ...query) panel {
	return panel{Title: title, Type: "stat", Unit: unit, Width: width, Height: 8, Description: desc, Queries: qs}
}

func breakerTimeline(title string, width int, qs ...query) panel {
	return panel{Title: title, Type: "state-timeline", Width: width, Height: 8, Queries: qs}
}

func exempt(p panel, reason string) panel {
	p.Exempt = reason
	p.Description = strings.TrimSpace(p.Description + " " + reason)
	return p
}

func quantileAs(phi float64, metric, selector, by, legend string) query {
	groups := "le"
	if by != "" {
		groups = "le, " + by
	}
	if legend == "" {
		legend = fmt.Sprintf("p%g", phi*100)
		if by != "" {
			legend = "{{" + by + "}} " + legend
		}
	}
	return q(fmt.Sprintf(`histogram_quantile(%g, sum by (%s) (rate(%s_bucket{%s}%s)))`, phi, groups, metric, selector, rate), legend)
}

func quantile(phi float64, metric, selector, by string) query {
	return quantileAs(phi, metric, selector, by, "")
}

// ---- Grafana JSON ----

type gridPos struct {
	H int `json:"h"`
	W int `json:"w"`
	X int `json:"x"`
	Y int `json:"y"`
}

type datasource struct {
	Type string `json:"type"`
	UID  string `json:"uid"`
}

var prometheus = datasource{Type: "prometheus", UID: "prometheus"} // matches the fixed data source uid in provisioning

type target struct {
	RefID        string     `json:"refId"`
	Datasource   datasource `json:"datasource"`
	Expr         string     `json:"expr"`
	LegendFormat string     `json:"legendFormat"`
}

type panelJSON struct {
	ID          int            `json:"id"`
	Type        string         `json:"type"`
	Title       string         `json:"title"`
	Description string         `json:"description,omitempty"`
	GridPos     gridPos        `json:"gridPos"`
	Datasource  *datasource    `json:"datasource,omitempty"`
	Targets     []target       `json:"targets,omitempty"`
	FieldConfig map[string]any `json:"fieldConfig,omitempty"`
	Options     map[string]any `json:"options,omitempty"`
	Collapsed   *bool          `json:"collapsed,omitempty"`
	Panels      []panelJSON    `json:"panels,omitempty"`
}

func render() ([]byte, error) {
	var panels []panelJSON
	id, y := 1, 0
	for _, r := range dashboardSpec() {
		collapsed := false
		panels = append(panels, panelJSON{ID: id, Type: "row", Title: r.Title, GridPos: gridPos{H: 1, W: 24, Y: y}, Collapsed: &collapsed})
		id, y = id+1, y+1
		x, rowH := 0, 0
		for _, p := range r.Panels {
			if x+p.Width > 24 {
				x, y, rowH = 0, y+rowH, 0
			}
			pj := panelJSON{ID: id, Type: p.Type, Title: p.Title, Description: p.Description,
				GridPos: gridPos{H: p.Height, W: p.Width, X: x, Y: y}, Datasource: &prometheus,
				FieldConfig: fieldConfig(p), Options: options(p)}
			for i, qq := range p.Queries {
				pj.Targets = append(pj.Targets, target{RefID: string(rune('A' + i)), Datasource: prometheus, Expr: qq.Expr, LegendFormat: qq.Legend})
			}
			panels = append(panels, pj)
			id, x, rowH = id+1, x+p.Width, max(rowH, p.Height)
		}
		y += rowH
	}

	var vars []map[string]any
	for _, v := range variables {
		vars = append(vars, map[string]any{
			"name": v.Name, "label": v.Name, "type": "query", "datasource": prometheus,
			"definition": v.Query, "query": map[string]any{"query": v.Query, "refId": "PrometheusVariableQueryEditor-VariableQuery"},
			"refresh": 2, "includeAll": true, "multi": true, "allValue": ".*", "sort": 1,
			"current": map[string]any{"text": "All", "value": []string{"$__all"}},
		})
	}
	dash := map[string]any{
		"uid": "llm-gateway", "title": "LLM Gateway", "tags": []string{"llm-gateway"},
		"timezone": "browser", "schemaVersion": 39, "version": 1, "editable": false,
		"refresh": "10s", "time": map[string]string{"from": "now-1h", "to": "now"},
		"templating": map[string]any{"list": vars},
		"panels":     panels,
		"description": "Generated by tools/dashgen — edit tools/dashgen/dashboard.go and run make dashboards. " +
			"See docs/DESIGN.md §15.",
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	if err := enc.Encode(dash); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func fieldConfig(p panel) map[string]any {
	defaults := map[string]any{}
	if p.Unit != "" {
		defaults["unit"] = p.Unit
	}
	if p.Type == "state-timeline" {
		defaults["mappings"] = []any{map[string]any{"type": "value", "options": map[string]any{
			"0": map[string]any{"text": "closed", "color": "green", "index": 0},
			"1": map[string]any{"text": "half_open", "color": "yellow", "index": 1},
			"2": map[string]any{"text": "open", "color": "red", "index": 2},
		}}}
	}
	return map[string]any{"defaults": defaults, "overrides": []any{}}
}

func options(p panel) map[string]any {
	switch p.Type {
	case "stat":
		return map[string]any{"reduceOptions": map[string]any{"calcs": []string{"lastNotNull"}}, "colorMode": "value"}
	case "timeseries":
		return map[string]any{"legend": map[string]any{"displayMode": "list", "placement": "bottom"}, "tooltip": map[string]any{"mode": "multi"}}
	default:
		return nil
	}
}

// ---- Checks ----

// concrete replaces Grafana variables with concrete values, yielding an expression that can be sent directly to Prometheus.
func concrete(expr string) string {
	return strings.NewReplacer(`$__rate_interval`, "5m", `$model`, ".*", `$provider`, ".*", `$tenant`, ".*").Replace(expr)
}

type namedExpr struct {
	Panel, Expr, Exempt string
}

func allExprs() []namedExpr {
	var out []namedExpr
	for _, r := range dashboardSpec() {
		for _, p := range r.Panels {
			for _, qq := range p.Queries {
				out = append(out, namedExpr{Panel: r.Title + " / " + p.Title, Expr: concrete(qq.Expr), Exempt: p.Exempt})
			}
		}
	}
	return out
}

func rulesFile() []byte {
	var b strings.Builder
	b.WriteString("# Generated by tools/dashgen -rules: every dashboard expression as a recording rule, for promtool check rules.\ngroups:\n  - name: dashboard-expressions\n    rules:\n")
	for i, e := range allExprs() {
		expr, _ := json.Marshal(e.Expr) // a JSON string is also a valid YAML double-quoted string
		fmt.Fprintf(&b, "      - record: dashboard:expr_%d\n        expr: %s\n", i, expr)
	}
	return []byte(b.String())
}

func checkData(base string) error {
	client := &http.Client{Timeout: 10 * time.Second}
	var missing []string
	for _, e := range allExprs() {
		resp, err := client.Get(strings.TrimRight(base, "/") + "/api/v1/query?query=" + url.QueryEscape(e.Expr))
		if err != nil {
			return err
		}
		var body struct {
			Status string `json:"status"`
			Error  string `json:"error"`
			Data   struct {
				Result []json.RawMessage `json:"result"`
			} `json:"data"`
		}
		err = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", e.Panel, err)
		}
		state := "ok"
		switch {
		case body.Status != "success":
			state = "ERROR " + body.Error
			missing = append(missing, e.Panel)
		case len(body.Data.Result) > 0:
		case e.Exempt != "":
			state = "exempt (" + e.Exempt + ")"
		default:
			state = "NO DATA"
			missing = append(missing, e.Panel)
		}
		fmt.Printf("%-70s %s\n", e.Panel, state)
	}
	if len(missing) > 0 {
		return fmt.Errorf("%d expression(s) without data: %s", len(missing), strings.Join(missing, "; "))
	}
	return nil
}
