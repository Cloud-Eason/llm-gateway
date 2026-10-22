# Dataset filter report

- Generated: 2026-10-22T21:50:14Z
- Labels follow one rule (DESIGN.md §16.10): a hard negative is removed only if B's answer is *necessarily* the same as A's (the changed element cannot affect the answer by the nature of the question). A changed object (entity, product, version, year, place) is kept even when the facts happen to coincide.
- Step 2 is an LLM judgment (deepseek-flash, `checkPrompt` in `tools/semeval/gen/filter.go`); it only removes ill-formed questions and never judges labels. Its accuracy was checked on a blind sample (`check_audit.md`).
- API usage: 0 requests, 0 prompt tokens (0 cache hits), 0 completion tokens (0 when replayed from the cache)

## Removed

| Step | paraphrase | entity | number | time_unit | anchors |
|---|---|---|---|---|---|
| 1. cross-checked review (`review_decisions.tsv`) | anchor is ill-formed 1 | unusable 4 | necessarily same 8, unusable 5 | necessarily same 2, unusable 5 | anchor ill-formed 1 |
| 2. LLM well-formedness check (`check_cache/v3/`), flags confirmed in `check_adjudication.tsv` | none | false_premise 38, nonexistent 69, unanswerable 3 | false_premise 4, nonexistent 13 | false_premise 14 | false_premise 9, no hard negative left 21, nonexistent 3, unanswerable 7 |
| 3. full blind review of number and time_unit (`full_review.tsv`) | unusable 1 | none | necessarily same 27, unsure 7, unusable 22 | necessarily same 32, unsure 10, unusable 38 | anchor ill-formed 30, no hard negative left 8 |

Anchors: 1053 before, 974 after.

Removing the 17 pairs the review could not decide (`unsure`) may make the test set slightly easier; the effect is limited.

## Pairs by split

| Category | tune before | tune after | test before | test after |
|---|---:|---:|---:|---:|
| paraphrase | 959 | 881 | 1146 | 1066 |
| entity | 479 | 408 | 571 | 480 |
| number | 173 | 132 | 196 | 144 |
| time_unit | 391 | 336 | 441 | 381 |
| **hard negatives total** | **1043** | **876** | **1208** | **1005** |
