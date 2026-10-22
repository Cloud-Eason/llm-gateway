package router

import (
	"encoding/json"
	"slices"

	"github.com/Cloud-Eason/llm-gateway/internal/openai"
)

// RequiredCapabilities derives the capabilities a request needs from its body (DESIGN.md §14.5).
func RequiredCapabilities(req *openai.ChatCompletionRequest) []string {
	var need []string
	for _, k := range []string{"tools", "tool_choice", "functions", "function_call"} {
		if v, ok := req.Extra[k]; ok && string(v) != "null" {
			need = append(need, "tools")
			break
		}
	}
	if rf, ok := req.Extra["response_format"]; ok {
		var f struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(rf, &f) == nil {
			switch f.Type {
			case "json_schema":
				need = append(need, "json_schema")
			case "json_object":
				need = append(need, "json_mode")
			}
		}
	}
	for _, m := range req.Messages {
		if hasImage(m.Content) {
			need = append(need, "vision")
			break
		}
	}
	return need
}

func hasImage(content json.RawMessage) bool {
	if len(content) == 0 || content[0] != '[' {
		return false
	}
	var parts []struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(content, &parts) != nil {
		return false
	}
	return slices.ContainsFunc(parts, func(p struct {
		Type string `json:"type"`
	}) bool {
		return p.Type == "image_url"
	})
}

// supports reports whether a target has all required capabilities. A target that declares no capabilities is treated as unrestricted.
func (t Target) supports(need []string) bool {
	if len(t.Capabilities) == 0 {
		return true
	}
	for _, n := range need {
		if !slices.Contains(t.Capabilities, n) {
			return false
		}
	}
	return true
}

// missing returns the capabilities that no target under the alias supports.
func missing(targets []Target, need []string) []string {
	var out []string
	for _, n := range need {
		if !slices.ContainsFunc(targets, func(t Target) bool { return t.supports([]string{n}) }) {
			out = append(out, n)
		}
	}
	return out
}
