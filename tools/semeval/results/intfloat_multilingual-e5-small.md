# Semantic cache threshold evaluation: intfloat/multilingual-e5-small

- Generated: 2026-10-22T22:31:07Z by `tools/semeval/eval`
- Embeddings: intfloat/multilingual-e5-small (revision ), text-embeddings-inference 1.8.3, prefix "query: "
- Threshold rule: highest hit rate with a false-hit rate ≤ 1% (pairwise), or with (wrong + false hits) / all queries ≤ 1% (retrieval); chosen on the tune split, reported on the test split. Intervals are Wilson 95%.
- Thresholds swept from 0.500 to 0.995 in steps of 0.0025.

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
| qqp | 0.9875 | 12.6% [11.3, 14.1] (272/2161) | 1.2% [0.9, 1.5] (44/3826) |
| paws | 0.9950 (no threshold met the limit) | 48.5% [46.9, 50.2] (1701/3505) | 38.4% [37.0, 39.8] (1712/4459) |
| selfbuilt | 0.9950 | 30.5% [27.8, 33.3] (325/1066) | 0.3% [0.1, 0.9] (3/1006) |
| en: qqp + selfbuilt | 0.9925 | 20.9% [19.5, 22.4] (675/3227) | 0.8% [0.6, 1.1] (37/4832) |
| pawsx_zh | 0.9950 (no threshold met the limit) | 14.2% [12.0, 16.7] (117/824) | 13.4% [11.5, 15.5] (147/1101) |

Self-built test false-hit rate by category at its own threshold:

- entity: 0.0% [0.0, 0.8] (0/480)
- number: 0.0% [0.0, 2.6] (0/144)
- time_unit: 0.8% [0.3, 2.3] (3/382)

## Retrieval

For each source and index size: the threshold chosen on the tune split, and the test-split rates at that threshold. Queries whose own text is already in the index are skipped: the exact cache answers them first.

| Source | Index size | Anchors (test) | Queries skipped (test) | Threshold (tune) | Correct hits | Wrong hits | False hits | Bad hits / all | HNSW top-1 = exact top-1 |
|---|---:|---:|---:|---:|---|---|---|---|---:|
| qqp | 1000 | 500 (subsample) | 0 | 0.9825 | 17.7% [12.8, 23.9] (32/181) | 0.0% [0.0, 2.1] (0/181) | 1.8% [0.8, 3.9] (6/328) | 1.2% [0.5, 2.5] (6/509) | 100.0% |
| qqp | 5000 | 2500 (subsample) | 15 | 0.9900 | 10.0% [8.2, 12.1] (91/909) | 1.0% [0.5, 1.9] (9/909) | 0.8% [0.5, 1.4] (13/1605) | 0.9% [0.6, 1.3] (22/2514) | 100.0% |
| qqp | 20000 | 5917 | 87 | 0.9950 | 5.0% [4.1, 6.0] (104/2100) | 0.9% [0.6, 1.4] (19/2100) | 0.5% [0.3, 0.8] (20/3800) | 0.7% [0.5, 0.9] (39/5900) | 100.0% |
| paws | 1000 | 500 (subsample) | 44 | 0.9950 (none met the limit) | 47.3% [42.2, 52.4] (172/364) | 7.4% [5.1, 10.6] (27/364) | 41.6% [37.0, 46.4] (174/418) | 25.7% [22.8, 28.9] (201/782) | 100.0% |
| paws | 5000 | 2500 (subsample) | 1359 | 0.9950 (none met the limit) | 35.4% [32.8, 38.2] (427/1205) | 29.1% [26.6, 31.8] (351/1205) | 59.1% [56.5, 61.5] (874/1480) | 45.6% [43.7, 47.5] (1225/2685) | 100.0% |
| paws | 20000 | 4933 | 5361 | 0.9950 (none met the limit) | 26.4% [24.0, 28.9] (324/1227) | 45.7% [43.0, 48.5] (561/1227) | 68.0% [65.4, 70.4] (935/1376) | 57.5% [55.6, 59.4] (1496/2603) | 100.0% |
| pawsx_zh | 1000 | 500 (subsample) | 28 | 0.9950 (none met the limit) | 12.5% [8.8, 17.5] (28/224) | 5.4% [3.1, 9.1] (12/224) | 17.8% [13.6, 23.0] (46/258) | 12.0% [9.4, 15.2] (58/482) | 100.0% |
| pawsx_zh | 5000 | 1850 | 358 | 0.9950 (none met the limit) | 9.0% [7.1, 11.3] (62/692) | 21.8% [18.9, 25.0] (151/692) | 33.4% [30.3, 36.6] (292/875) | 28.3% [26.1, 30.6] (443/1567) | 100.0% |
| selfbuilt | 1000 | 500 (subsample) | 0 | 0.9925 | 47.8% [44.7, 50.9] (478/1000) | 0.0% [0.0, 0.4] (0/1000) | 1.8% [1.1, 2.9] (17/942) | 0.9% [0.5, 1.4] (17/1942) | 100.0% |
| selfbuilt | 5000 | 533 | 0 | 0.9925 | 48.0% [45.0, 51.0] (512/1066) | 0.0% [0.0, 0.4] (0/1066) | 1.9% [1.2, 2.9] (19/1006) | 0.9% [0.6, 1.4] (19/2072) | 100.0% |
| selfbuilt | 20000 | 533 | 0 | 0.9925 | 48.0% [45.0, 51.0] (512/1066) | 0.0% [0.0, 0.4] (0/1066) | 1.9% [1.2, 2.9] (19/1006) | 0.9% [0.6, 1.4] (19/2072) | 100.0% |

## Thresholds per language (retrieval, pooled over sources at the largest index size per language)

- **en, all sources** (qqp + paws + selfbuilt; index size 20000): threshold **0.9950** (no threshold met the limit) — test correct hits 17.1% [16.1, 18.3] (753/4393), wrong hits 13.2% [12.2, 14.2] (580/4393), false hits 15.5% [14.6, 16.4] (958/6182)
- **en, without PAWS** (qqp + selfbuilt; index size 20000): threshold **0.9950** — test correct hits 13.6% [12.4, 14.8] (429/3166), wrong hits 0.6% [0.4, 0.9] (19/3166), false hits 0.5% [0.3, 0.7] (23/4806)
- **zh, all sources** (pawsx_zh; index size 5000): threshold **0.9950** (no threshold met the limit) — test correct hits 9.0% [7.1, 11.3] (62/692), wrong hits 21.8% [18.9, 25.0] (151/692), false hits 33.4% [30.3, 36.6] (292/875)
