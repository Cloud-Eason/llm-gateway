# Semantic cache threshold evaluation: intfloat/multilingual-e5-small

- Generated: 2026-10-22T22:54:31Z by `tools/semeval/eval`
- Embeddings: intfloat/multilingual-e5-small (revision ), text-embeddings-inference 1.8.3, prefix "query: "
- Threshold rule: highest hit rate with a false-hit rate ≤ 1% (pairwise), or with (wrong + false hits) / all queries ≤ 1% (retrieval); chosen on the tune split, reported on the test split. Intervals are Wilson 95%.
- Thresholds swept from 0.500 to 0.999 in steps of 0.001.
- Curves (test split): `intfloat_multilingual-e5-small_pairwise.svg`, `intfloat_multilingual-e5-small_retrieval.svg`; numbers in `intfloat_multilingual-e5-small_curves.csv`.

## Data

Pairs whose two texts are identical after normalization are dropped (they score 1.0 with any model).

| Source | Language | Split | Paraphrase pairs | Hard-negative pairs | Identical pairs dropped |
|---|---|---|---:|---:|---:|
| qqp | en | tune | 2153 | 3835 | 12 |
| qqp | en | test | 2161 | 3826 | 13 |
| paws | en | tune | 3514 | 4461 | 25 |
| paws | en | test | 3505 | 4459 | 36 |
| pawsx_zh | zh | tune | 779 | 1138 | 83 |
| pawsx_zh | zh | test | 824 | 1101 | 75 |
| selfbuilt | en | tune | 881 | 874 | 0 |
| selfbuilt | en | test | 1066 | 1006 | 0 |

## Pairwise

| Set | Threshold (tune) | Test hit rate | Test false-hit rate |
|---|---:|---|---|
| qqp | 0.9870 | 13.1% [11.8, 14.6] (284/2161) | 1.2% [0.9, 1.6] (45/3826) |
| paws | 0.9990 (no threshold met the limit) | 9.7% [8.7, 10.7] (339/3505) | 4.9% [4.3, 5.6] (218/4459) |
| selfbuilt | 0.9950 | 30.5% [27.8, 33.3] (325/1066) | 0.3% [0.1, 0.9] (3/1006) |
| en: qqp + selfbuilt | 0.9920 | 22.1% [20.7, 23.5] (712/3227) | 0.9% [0.7, 1.2] (44/4832) |
| pawsx_zh | 0.9990 (no threshold met the limit) | 2.4% [1.6, 3.7] (20/824) | 2.9% [2.1, 4.1] (32/1101) |

Self-built test false-hit rate by category at its own threshold:

- entity: 0.0% [0.0, 0.8] (0/480)
- number: 0.0% [0.0, 2.6] (0/144)
- time_unit: 0.8% [0.3, 2.3] (3/382)

## Retrieval

For each source and index size: the threshold chosen on the tune split, and the test-split rates at that threshold. Queries whose own text is already in the index are skipped: the exact cache answers them first.

| Source | Index size | Anchors (test) | Queries skipped (test) | Threshold (tune) | Correct hits | Wrong hits | False hits | Bad hits / all | HNSW top-1 = exact top-1 |
|---|---:|---:|---:|---:|---|---|---|---|---:|
| qqp | 1000 | 500 (subsample) | 0 | 0.9810 | 19.9% [14.7, 26.3] (36/181) | 0.0% [0.0, 2.1] (0/181) | 3.4% [1.9, 5.9] (11/328) | 2.2% [1.2, 3.8] (11/509) | 100.0% |
| qqp | 5000 | 2500 (subsample) | 15 | 0.9900 | 10.0% [8.2, 12.1] (91/909) | 1.0% [0.5, 1.9] (9/909) | 0.8% [0.5, 1.4] (13/1605) | 0.9% [0.6, 1.3] (22/2514) | 100.0% |
| qqp | 20000 | 5917 | 87 | 0.9930 | 6.8% [5.8, 8.0] (143/2100) | 1.4% [1.0, 2.0] (29/2100) | 0.7% [0.5, 1.0] (27/3800) | 0.9% [0.7, 1.2] (56/5900) | 100.0% |
| paws | 1000 | 500 (subsample) | 44 | 0.9990 (none met the limit) | 8.0% [5.6, 11.2] (29/364) | 2.5% [1.3, 4.6] (9/364) | 5.7% [3.9, 8.4] (24/418) | 4.2% [3.0, 5.9] (33/782) | 100.0% |
| paws | 5000 | 2500 (subsample) | 1359 | 0.9990 (none met the limit) | 8.5% [7.0, 10.2] (102/1205) | 11.5% [9.9, 13.5] (139/1205) | 17.8% [16.0, 19.9] (264/1480) | 15.0% [13.7, 16.4] (403/2685) | 100.0% |
| paws | 20000 | 4933 | 5361 | 0.9990 (none met the limit) | 7.7% [6.3, 9.3] (94/1227) | 19.2% [17.1, 21.5] (236/1227) | 24.8% [22.6, 27.1] (341/1376) | 22.2% [20.6, 23.8] (577/2603) | 100.0% |
| pawsx_zh | 1000 | 500 (subsample) | 28 | 0.9990 (none met the limit) | 1.3% [0.5, 3.9] (3/224) | 2.2% [1.0, 5.1] (5/224) | 5.4% [3.3, 8.9] (14/258) | 3.9% [2.5, 6.1] (19/482) | 100.0% |
| pawsx_zh | 5000 | 1850 | 358 | 0.9990 (none met the limit) | 2.2% [1.3, 3.5] (15/692) | 6.1% [4.5, 8.1] (42/692) | 8.5% [6.8, 10.5] (74/875) | 7.4% [6.2, 8.8] (116/1567) | 100.0% |
| selfbuilt | 1000 | 500 (subsample) | 0 | 0.9930 | 44.6% [41.5, 47.7] (446/1000) | 0.0% [0.0, 0.4] (0/1000) | 1.6% [1.0, 2.6] (15/942) | 0.8% [0.5, 1.3] (15/1942) | 100.0% |
| selfbuilt | 5000 | 533 | 0 | 0.9930 | 44.7% [41.7, 47.7] (476/1066) | 0.0% [0.0, 0.4] (0/1066) | 1.7% [1.1, 2.7] (17/1006) | 0.8% [0.5, 1.3] (17/2072) | 100.0% |
| selfbuilt | 20000 | 533 | 0 | 0.9930 | 44.7% [41.7, 47.7] (476/1066) | 0.0% [0.0, 0.4] (0/1066) | 1.7% [1.1, 2.7] (17/1006) | 0.8% [0.5, 1.3] (17/2072) | 100.0% |

## Thresholds per language (retrieval, pooled over sources at the largest index size per language)

- **en, all sources** (qqp + paws + selfbuilt; index size 20000): threshold **0.9990** (no threshold met the limit) — test correct hits 2.5% [2.0, 3.0] (108/4393), wrong hits 5.4% [4.7, 6.1] (236/4393), false hits 5.6% [5.0, 6.2] (344/6182)
- **en, without PAWS** (qqp + selfbuilt; index size 20000): threshold **0.9930** — test correct hits 19.6% [18.2, 21.0] (619/3166), wrong hits 0.9% [0.6, 1.3] (29/3166), false hits 0.9% [0.7, 1.2] (44/4806)
- **zh, all sources** (pawsx_zh; index size 5000): threshold **0.9990** (no threshold met the limit) — test correct hits 2.2% [1.3, 3.5] (15/692), wrong hits 6.1% [4.5, 8.1] (42/692), false hits 8.5% [6.8, 10.5] (74/875)
