# Self-built hard negatives: generation report

- Generated: 2026-10-22T08:58:04Z
- Model: deepseek-flash (thinking disabled, temperature 1.0), 26 anchors requested per topic; prompts in `tools/semeval/gen/main.go`
- API usage: 30 requests, 16719 prompt tokens (0 cache hits), 116109 completion tokens

## Rule checks

- Anchors generated: 793, kept: 792
- Dropped anchors: duplicate 1
- Dropped paraphrases: length 1
- Dropped hard negatives: identical to anchor, paraphrase or another negative 58, number: no number replaced (or one added/removed) 135
- Hard negatives dropped as not hard (word Jaccard with the anchor < 0.5): 0

## Counts by split

| | tune | test |
|---|---:|---:|
| paraphrases (positives) | 719 | 864 |
| hard negatives: entity | 359 | 431 |
| hard negatives: number | 287 | 333 |
| hard negatives: time_unit | 351 | 422 |
| **hard negatives total** | **997** | **1186** |
