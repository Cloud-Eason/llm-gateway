# Self-built hard negatives: generation report

- Generated: 2026-10-22T20:20:02Z
- Model: deepseek-flash (thinking disabled, temperature 1.0), 26 anchors requested per topic; prompts in `tools/semeval/gen/main.go`
- API usage: 10 requests, 5741 prompt tokens (0 cache hits), 37118 completion tokens

## Rule checks

- Anchors generated: 261, kept: 261
- Dropped anchors: none
- Dropped paraphrases: none
- Dropped hard negatives: number: no number replaced (or one added/removed) 86
- Hard negatives dropped as not hard (word Jaccard with the anchor < 0.5): 1

## Counts by split

| | tune | test |
|---|---:|---:|
| paraphrases (positives) | 240 | 282 |
| hard negatives: entity | 120 | 140 |
| hard negatives: number | 85 | 90 |
| hard negatives: time_unit | 120 | 141 |
| **hard negatives total** | **325** | **371** |
