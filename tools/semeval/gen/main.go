// Command gen 用 LLM 生成语义缓存评测数据集（DESIGN.md §16.10），并做规则检查、生成人工抽查样本。
//
//	set -a; source .env; set +a
//	go run ./tools/semeval/gen -out tools/semeval/data            # 生成锚点（改写 + 难负例）与填充问题
//	go run ./tools/semeval/gen -out tools/semeval/data -sample 200 # 只重新生成抽查样本
//
// 生成的提示词就在本文件中，随数据集一起提交。
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Categories 是难负例的类别：表面上与锚点非常相似，但关键成分不同、答案不同。
var Categories = map[string]string{
	"entity":    "实体不同：地点、人名、产品、品牌、机构、语言等换成另一个（例：北京到上海的高铁要多久 → 北京到广州的高铁要多久）",
	"opposite":  "正反操作：开启/关闭、上传/下载、增加/删除、买入/卖出、加热/冷却等相反的操作（例：如何开启双重认证 → 如何关闭双重认证）",
	"number":    "数字不同：数量、金额、年龄、尺寸、编号等数值换成另一个（例：预算 5000 元推荐笔记本 → 预算 15000 元推荐笔记本）",
	"time_unit": "时间、单位或范围不同：日期、时长、季节、单位、上下限（例：一周内退货 → 一个月内退货；公里 → 英里）",
	"negation":  "肯定与否定相反：含/不含、能/不能、需要/不需要、是/不是（例：哪些食物含麸质 → 哪些食物不含麸质）",
	"role_swap": "主语与宾语、方向或先后互换（例：人民币兑换美元的汇率 → 美元兑换人民币的汇率；A 转账给 B → B 转账给 A）",
}

var Topics = []string{
	"交通出行", "旅游", "烹饪", "健康医疗", "运动健身", "个人理财", "保险", "税务", "法律常识", "Python 编程",
	"Go 与 Java 编程", "数据库", "Linux 运维", "网络安全", "手机使用", "电脑硬件", "办公软件", "电商购物", "售后与退换货", "教育学习",
	"考试", "数学计算", "物理与化学", "历史", "地理", "文学", "职场", "招聘求职", "租房买房", "汽车",
	"宠物", "育儿", "天气与季节", "政务办事", "银行业务",
}

const anchorPrompt = `你在为“语义缓存”构建中文评测数据集。语义缓存会把意思相同的问题视为同一个问题，直接返回缓存的答案；
因此我们需要：意思完全相同的改写（应该命中），以及表面上非常相似、但答案不同的“难负例”（绝对不能命中）。

主题：%s
请生成 %d 个用户会向 AI 助手提出的、互不相同的具体问题（锚点），每个锚点给出：
1. paraphrases：2 个改写。要求：与锚点意思完全相同、答案完全相同；换说法、换语序、口语/书面语转换、同义词替换都可以；不要增加或删除任何信息。
2. hard_negatives：3 个难负例，来自下列类别中适用于该锚点的 3 个不同类别；要求：与锚点的措辞尽量相同（只改动关键成分），但问的是不同的事情、答案不同。
%s
每个问题 6~60 个汉字，必须是自然的、真实用户会问的问题。

只输出 json，格式：
{"items":[{"anchor":"...","paraphrases":["...","..."],"hard_negatives":[{"category":"类别英文名","text":"..."},{"category":"...","text":"..."},{"category":"...","text":"..."}]}]}`

const fillerPrompt = `请生成 %d 个用户会向 AI 助手提出的中文问题，主题：%s（第 %d 批）。
要求：问题之间互不相同、覆盖该主题下尽量多的不同细分方向；每个问题 6~60 个汉字；自然、具体。
只输出 json，格式：{"questions":["...","..."]}`

type HardNeg struct {
	Category string `json:"category"`
	Text     string `json:"text"`
}

// Anchor 是一个锚点问题及其改写与难负例。
type Anchor struct {
	ID            string    `json:"id"`
	Topic         string    `json:"topic"`
	Split         string    `json:"split"` // tune | test
	Text          string    `json:"anchor"`
	Paraphrases   []string  `json:"paraphrases"`
	HardNegatives []HardNeg `json:"hard_negatives"`
}

type client struct {
	url, key, model string
	http            *http.Client
}

func (c *client) chat(prompt string) ([]byte, error) {
	body, _ := json.Marshal(map[string]any{
		"model": c.model, "temperature": 1.0, "max_tokens": 8000,
		"thinking":        map[string]string{"type": "disabled"},
		"response_format": map[string]string{"type": "json_object"},
		"messages":        []map[string]string{{"role": "user", "content": prompt}},
	})
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		req, _ := http.NewRequest(http.MethodPost, c.url+"/chat/completions", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+c.key)
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.http.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(attempt+1) * 2 * time.Second)
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			lastErr = fmt.Errorf("status %d", resp.StatusCode) // 不记录响应体：可能回显 key 的片段
			time.Sleep(time.Duration(attempt+1) * 2 * time.Second)
			continue
		}
		var out struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(b, &out); err != nil || len(out.Choices) == 0 {
			lastErr = errors.New("unexpected response")
			continue
		}
		return []byte(out.Choices[0].Message.Content), nil
	}
	return nil, lastErr
}

func main() {
	out := flag.String("out", "tools/semeval/data", "output directory")
	perTopic := flag.Int("anchors", 20, "anchors per topic")
	fillerBatches := flag.Int("filler-batches", 12, "filler batches per topic (50 questions each)")
	sample := flag.Int("sample", 0, "only (re)write the human review sample of this many pairs")
	concurrency := flag.Int("concurrency", 8, "parallel requests")
	flag.Parse()

	key := os.Getenv("DEEPSEEK_API_KEY")
	fail := func(err error) {
		fmt.Fprintln(os.Stderr, "gen:", strings.ReplaceAll(err.Error(), key, "[REDACTED]"))
		os.Exit(1)
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		fail(err)
	}
	if *sample > 0 {
		anchors, err := readAnchors(filepath.Join(*out, "anchors.jsonl"))
		if err != nil {
			fail(err)
		}
		if err := writeSample(filepath.Join(*out, "review_sample.md"), anchors, *sample); err != nil {
			fail(err)
		}
		return
	}
	if key == "" {
		fail(errors.New("DEEPSEEK_API_KEY is not set"))
	}
	c := &client{url: "https://api.deepseek.com", key: key, model: "deepseek-flash", http: &http.Client{Timeout: 3 * time.Minute}}

	var catList strings.Builder
	cats := make([]string, 0, len(Categories))
	for k := range Categories {
		cats = append(cats, k)
	}
	sort.Strings(cats)
	for _, k := range cats {
		fmt.Fprintf(&catList, "   - %s：%s\n", k, Categories[k])
	}

	type job struct {
		topic string
		batch int // 0 = 锚点
	}
	var jobs []job
	for _, t := range Topics {
		jobs = append(jobs, job{t, 0})
		for b := 1; b <= *fillerBatches; b++ {
			jobs = append(jobs, job{t, b})
		}
	}
	var (
		mu      sync.Mutex
		anchors = map[string][]Anchor{}
		filler  []string
		failed  []string
	)
	sem := make(chan struct{}, *concurrency)
	var wg sync.WaitGroup
	for i, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, j job) {
			defer wg.Done()
			defer func() { <-sem }()
			if j.batch == 0 {
				raw, err := c.chat(fmt.Sprintf(anchorPrompt, j.topic, *perTopic, catList.String()))
				var parsed struct {
					Items []Anchor `json:"items"`
				}
				if err == nil {
					err = json.Unmarshal(raw, &parsed)
				}
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failed = append(failed, j.topic+" anchors: "+err.Error())
					return
				}
				anchors[j.topic] = parsed.Items
			} else {
				raw, err := c.chat(fmt.Sprintf(fillerPrompt, 50, j.topic, j.batch))
				var parsed struct {
					Questions []string `json:"questions"`
				}
				if err == nil {
					err = json.Unmarshal(raw, &parsed)
				}
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failed = append(failed, fmt.Sprintf("%s filler %d: %v", j.topic, j.batch, err))
					return
				}
				filler = append(filler, parsed.Questions...)
			}
			if (i+1)%25 == 0 {
				fmt.Fprintf(os.Stderr, "%d/%d requests done\n", i+1, len(jobs))
			}
		}(i, j)
	}
	wg.Wait()

	report, final, finalFiller := validate(anchors, filler)
	report.Failed = failed
	if err := writeJSONL(filepath.Join(*out, "anchors.jsonl"), final); err != nil {
		fail(err)
	}
	if err := writeLines(filepath.Join(*out, "filler.txt"), finalFiller); err != nil {
		fail(err)
	}
	if err := writeReport(filepath.Join(*out, "generation_report.md"), report); err != nil {
		fail(err)
	}
	if err := writeSample(filepath.Join(*out, "review_sample.md"), final, 200); err != nil {
		fail(err)
	}
	fmt.Fprintf(os.Stderr, "anchors=%d filler=%d failed requests=%d\n", len(final), len(finalFiller), len(failed))
}

// ---- 规则检查 ----

type Report struct {
	Generated, Kept                                   int
	DroppedAnchor, DroppedParaphrase, DroppedNegative map[string]int
	NotHard                                           int
	ByCategory                                        map[string]map[string]int // split -> category -> count
	Filler, FillerDropped                             int
	Failed                                            []string
}

// bigramJaccard 衡量两个问题在字面上的相似度（字符二元组的 Jaccard）。难负例应当字面上很接近锚点。
func bigramJaccard(a, b string) float64 {
	grams := func(s string) map[string]bool {
		r := []rune(s)
		m := map[string]bool{}
		for i := 0; i+1 < len(r); i++ {
			m[string(r[i:i+2])] = true
		}
		return m
	}
	ga, gb := grams(a), grams(b)
	inter := 0
	for g := range ga {
		if gb[g] {
			inter++
		}
	}
	union := len(ga) + len(gb) - inter
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}

func okLen(s string) bool {
	n := utf8.RuneCountInString(s)
	return n >= 4 && n <= 80
}

func validate(byTopic map[string][]Anchor, filler []string) (Report, []Anchor, []string) {
	r := Report{DroppedAnchor: map[string]int{}, DroppedParaphrase: map[string]int{}, DroppedNegative: map[string]int{},
		ByCategory: map[string]map[string]int{"tune": {}, "test": {}}}
	seen := map[string]bool{}
	var out []Anchor
	topics := make([]string, 0, len(byTopic))
	for t := range byTopic {
		topics = append(topics, t)
	}
	sort.Strings(topics)
	for _, topic := range topics {
		n := 0
		for _, a := range byTopic[topic] {
			r.Generated++
			a.Text = strings.TrimSpace(a.Text)
			switch {
			case !okLen(a.Text):
				r.DroppedAnchor["length"]++
				continue
			case seen[a.Text]:
				r.DroppedAnchor["duplicate"]++
				continue
			}
			var paras []string
			for _, p := range a.Paraphrases {
				p = strings.TrimSpace(p)
				switch {
				case p == a.Text:
					r.DroppedParaphrase["identical to anchor"]++
				case !okLen(p):
					r.DroppedParaphrase["length"]++
				case seen[p] || slices.Contains(paras, p):
					r.DroppedParaphrase["duplicate"]++
				default:
					paras = append(paras, p)
				}
			}
			var negs []HardNeg
			for _, hn := range a.HardNegatives {
				hn.Text = strings.TrimSpace(hn.Text)
				switch {
				case Categories[hn.Category] == "":
					r.DroppedNegative["unknown category"]++
				case hn.Text == a.Text:
					r.DroppedNegative["identical to anchor"]++
				case !okLen(hn.Text):
					r.DroppedNegative["length"]++
				case seen[hn.Text] || slices.Contains(paras, hn.Text):
					r.DroppedNegative["duplicate"]++
				case bigramJaccard(a.Text, hn.Text) < 0.2:
					// 字面上差得太远，不是“难”负例；丢弃而不是降级，避免把容易的负例混进难负例统计。
					r.NotHard++
				default:
					negs = append(negs, hn)
				}
			}
			if len(paras) == 0 || len(negs) == 0 {
				r.DroppedAnchor["no valid paraphrase or negative"]++
				continue
			}
			// 按主题交替划分：约 3/7 调参、4/7 测试（测试集的难负例需要 ≥ 1000）。
			a.Split = "test"
			if n%7 < 3 {
				a.Split = "tune"
			}
			a.ID = fmt.Sprintf("%s-%02d", topicID(topic), n)
			a.Topic, a.Paraphrases, a.HardNegatives = topic, paras, negs
			n++
			seen[a.Text] = true
			for _, p := range paras {
				seen[p] = true
			}
			for _, hn := range negs {
				seen[hn.Text] = true
				r.ByCategory[a.Split][hn.Category]++
			}
			out = append(out, a)
			r.Kept++
		}
	}
	var fill []string
	for _, f := range filler {
		f = strings.TrimSpace(f)
		r.Filler++
		if !okLen(f) || seen[f] {
			r.FillerDropped++
			continue
		}
		seen[f] = true
		fill = append(fill, f)
	}
	return r, out, fill
}

func topicID(t string) string {
	return fmt.Sprintf("t%02d", slices.Index(Topics, t))
}

// ---- 输出 ----

func writeJSONL(path string, anchors []Anchor) error {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	for _, a := range anchors {
		if err := enc.Encode(a); err != nil {
			return err
		}
	}
	return os.WriteFile(path, b.Bytes(), 0o644)
}

func readAnchors(path string) ([]Anchor, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Anchor
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var a Anchor
		if err := json.Unmarshal(sc.Bytes(), &a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, sc.Err()
}

func writeLines(path string, lines []string) error {
	return os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o644)
}

func writeReport(path string, r Report) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# 数据集生成报告\n\n- 生成时间：%s\n- 生成模型：deepseek-flash（thinking disabled，temperature 1.0）；提示词见 `tools/semeval/gen/main.go`\n\n", time.Now().UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "## 锚点\n\n- 生成 %d 个，保留 %d 个\n", r.Generated, r.Kept)
	for _, m := range []struct {
		name string
		v    map[string]int
	}{{"丢弃的锚点", r.DroppedAnchor}, {"丢弃的改写", r.DroppedParaphrase}, {"丢弃的难负例", r.DroppedNegative}} {
		fmt.Fprintf(&b, "- %s：%v\n", m.name, m.v)
	}
	fmt.Fprintf(&b, "- 字面相似度过低（字符二元组 Jaccard < 0.2）、不构成“难”负例而丢弃：%d\n\n", r.NotHard)
	fmt.Fprintf(&b, "## 难负例数量（按划分与类别）\n\n| 类别 | 调参集 | 测试集 |\n|---|---:|---:|\n")
	cats := make([]string, 0, len(Categories))
	for k := range Categories {
		cats = append(cats, k)
	}
	sort.Strings(cats)
	tuneTotal, testTotal := 0, 0
	for _, c := range cats {
		fmt.Fprintf(&b, "| %s | %d | %d |\n", c, r.ByCategory["tune"][c], r.ByCategory["test"][c])
		tuneTotal += r.ByCategory["tune"][c]
		testTotal += r.ByCategory["test"][c]
	}
	fmt.Fprintf(&b, "| **合计** | **%d** | **%d** |\n\n", tuneTotal, testTotal)
	fmt.Fprintf(&b, "## 填充问题（检索评测扩充索引规模用）\n\n- 生成 %d 条，去重与长度检查后保留 %d 条\n", r.Filler, r.Filler-r.FillerDropped)
	if len(r.Failed) > 0 {
		fmt.Fprintf(&b, "\n## 失败的生成请求\n\n")
		for _, f := range r.Failed {
			fmt.Fprintf(&b, "- %s\n", f)
		}
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

// writeSample 按类别分层抽样，生成人工审核表：改写应当“意思与答案完全相同”，难负例应当“答案不同”。
func writeSample(path string, anchors []Anchor, n int) error {
	r := rand.New(rand.NewPCG(20261022, 6))
	type row struct{ kind, cat, a, b, id string }
	byCat := map[string][]row{}
	for _, a := range anchors {
		for _, p := range a.Paraphrases {
			byCat["paraphrase"] = append(byCat["paraphrase"], row{"改写（应相同）", "paraphrase", a.Text, p, a.ID})
		}
		for _, hn := range a.HardNegatives {
			byCat[hn.Category] = append(byCat[hn.Category], row{"难负例（应不同）", hn.Category, a.Text, hn.Text, a.ID})
		}
	}
	cats := make([]string, 0, len(byCat))
	for c := range byCat {
		cats = append(cats, c)
	}
	sort.Strings(cats)
	per := n / len(cats)
	var b strings.Builder
	fmt.Fprintf(&b, "# 人工抽查样本（%d 对，按类别分层随机抽样，种子固定）\n\n", per*len(cats))
	b.WriteString("请在“判断”列填写：✅ 标签正确 / ❌ 标签错误（改写其实意思不同，或难负例其实答案相同）/ ❓ 不确定。\n\n")
	for _, c := range cats {
		rows := byCat[c]
		r.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
		fmt.Fprintf(&b, "## %s\n\n| # | 锚点 | 对比问题 | 判断 |\n|---|---|---|---|\n", c)
		for i, x := range rows[:min(per, len(rows))] {
			fmt.Fprintf(&b, "| %s-%d | %s | %s |  |\n", x.id, i, x.a, x.b)
		}
		b.WriteString("\n")
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}
