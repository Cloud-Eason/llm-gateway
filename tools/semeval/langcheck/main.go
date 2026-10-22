// Command langcheck measures cache.Language, the detector behind cache.embedding.semantic_languages (DESIGN.md §16.9):
// how many English evaluation questions it recognizes as English (a miss only loses the semantic cache), and how many
// German, Spanish and French sentences it wrongly accepts as English (those would use the English threshold).
//
// English texts come from the evaluation data (run tools/semeval/fetch first); the other languages are PAWS-X sentences
// from both splits, downloaded on first use into the git-ignored public directory.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Cloud-Eason/llm-gateway/internal/cache"
)

const rowsAPI = "https://datasets-server.huggingface.co/rows"

func main() {
	data := flag.String("data", "tools/semeval/data", "dataset directory")
	rows := flag.Int("rows", 1000, "PAWS-X rows per language and split (two sentences each)")
	show := flag.Int("show", 0, "print up to this many misclassified texts per set")
	flag.Parse()
	if err := run(*data, *rows, *show); err != nil {
		fmt.Fprintln(os.Stderr, "langcheck:", err)
		os.Exit(1)
	}
}

type set struct {
	name    string
	english bool
	texts   []string
}

func run(data string, rows, show int) error {
	pub := filepath.Join(data, "public")
	self, err := readJSONL(filepath.Join(data, "anchors.jsonl"), "anchor", "paraphrases", "hard_negatives")
	if err != nil {
		return err
	}
	sets := []set{{"en: self-built questions", true, self}}
	for _, src := range []string{"qqp", "paws"} {
		var texts []string
		for _, split := range []string{"tune", "test"} {
			t, err := readJSONL(filepath.Join(pub, src+"_"+split+".jsonl"), "a", "b")
			if err != nil {
				return fmt.Errorf("%w (run tools/semeval/fetch first)", err)
			}
			texts = append(texts, t...)
		}
		sets = append(sets, set{"en: " + src, true, dedupe(texts)})
	}
	for _, lang := range []string{"de", "es", "fr"} {
		var texts []string
		for _, split := range []string{"validation", "test"} {
			t, err := pawsx(pub, lang, split, rows)
			if err != nil {
				return err
			}
			texts = append(texts, t...)
		}
		sets = append(sets, set{lang + ": PAWS-X", false, dedupe(texts)})
	}

	fmt.Println("| Set | Texts | Detected as English |\n|---|---:|---:|")
	for _, s := range sets {
		en := 0
		var wrong []string
		for _, t := range s.texts {
			isEN := cache.Language(t) == cache.LangEN
			if isEN {
				en++
			}
			if isEN != s.english && len(wrong) < show {
				wrong = append(wrong, t)
			}
		}
		fmt.Printf("| %s | %d | %.2f%% (%d) |\n", s.name, len(s.texts), 100*float64(en)/float64(len(s.texts)), en)
		for _, t := range wrong {
			fmt.Fprintln(os.Stderr, "  ", s.name, "|", t)
		}
	}
	return nil
}

func dedupe(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range in {
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	return out
}

// readJSONL collects string fields, string-list fields, and the "text" of object-list fields.
func readJSONL(path string, fields ...string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []string
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			return nil, err
		}
		for _, k := range fields {
			switch v := m[k].(type) {
			case string:
				out = append(out, v)
			case []any:
				for _, x := range v {
					switch y := x.(type) {
					case string:
						out = append(out, y)
					case map[string]any:
						if t, ok := y["text"].(string); ok {
							out = append(out, t)
						}
					}
				}
			}
		}
	}
	return out, sc.Err()
}

// pawsx returns both sentences of the first n rows of a PAWS-X split, cached in pub/pawsx_<lang>_<split>.txt.
func pawsx(pub, lang, split string, n int) ([]string, error) {
	path := filepath.Join(pub, fmt.Sprintf("pawsx_%s_%s.txt", lang, split))
	if b, err := os.ReadFile(path); err == nil {
		return strings.Split(strings.TrimRight(string(b), "\n"), "\n"), nil
	}
	var out []string
	for off := 0; off < n; off += 100 {
		url := fmt.Sprintf("%s?dataset=google-research-datasets/paws-x&config=%s&split=%s&offset=%d&length=%d", rowsAPI, lang, split, off, min(100, n-off))
		page, err := fetchPage(url)
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		time.Sleep(1500 * time.Millisecond) // the datasets-server rate-limits aggressive clients (HTTP 429)
	}
	if err := os.MkdirAll(pub, 0o755); err != nil {
		return nil, err
	}
	return out, os.WriteFile(path, []byte(strings.Join(out, "\n")+"\n"), 0o644)
}

func fetchPage(url string) ([]string, error) {
	var lastErr error
	for try := 0; try < 6; try++ {
		if try > 0 {
			time.Sleep(time.Duration(try) * 5 * time.Second)
		}
		resp, err := http.Get(url)
		if err != nil {
			lastErr = err
			continue
		}
		var r struct {
			Rows []struct {
				Row struct{ Sentence1, Sentence2 string }
			}
		}
		err = json.NewDecoder(resp.Body).Decode(&r)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || err != nil {
			lastErr = fmt.Errorf("%s: status %d: %v", url, resp.StatusCode, err)
			continue
		}
		var out []string
		for _, x := range r.Rows {
			for _, s := range []string{x.Row.Sentence1, x.Row.Sentence2} {
				if s = strings.TrimSpace(s); s != "" {
					out = append(out, s)
				}
			}
		}
		return out, nil
	}
	return nil, lastErr
}
