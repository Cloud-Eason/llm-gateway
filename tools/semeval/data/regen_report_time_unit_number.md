# Hard-negative regeneration report

- Generated: 2026-10-22T20:20:26Z
- Why: the first LLM review found label error rates above the 10% limit for these categories (`human_check.md`); prompt `regenPrompt` in `tools/semeval/gen/regen.go`
- API usage: 20 requests, 21798 prompt tokens (5120 cache hits), 28624 completion tokens
- Raw responses are committed in `regen_cache/`; rerunning with them reproduces this dataset without calling the API (API usage above is 0 for cached topics)
- The model's two short answers (anchor and negative) are used only to filter out negatives whose answer does not change and as an audit trail; they do not guarantee that a label is correct. Label correctness rests on the blind LLM review and the human spot check (`human_check.md`).
- Anchors dropped because no hard negative was left: 0

| Category | Anchors | Returned null | Dropped by rules | Kept (tune / test) | Drop reasons |
|---|---:|---:|---:|---|---|
| time_unit | 1053 | 5 | 216 | 832 (391 / 441) | added or removed words (length differs by more than 2 words) 18, identical to an existing question 60, nothing replaced (only words added) 17, same answer as the anchor 121 |
| number | 1053 | 12 | 672 | 369 (173 / 196) | added or removed words (length differs by more than 2 words) 15, identical to an existing question 435, nothing replaced (only words added) 15, number: no number replaced (or one added/removed) 78, same answer as the anchor 129 |
