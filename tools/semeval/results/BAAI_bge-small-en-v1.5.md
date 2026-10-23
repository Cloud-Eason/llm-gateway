# Semantic cache threshold evaluation: BAAI/bge-small-en-v1.5

- Generated: 2026-10-23T01:06:00Z by `tools/semeval/eval`
- Embeddings: BAAI/bge-small-en-v1.5 (revision ), text-embeddings-inference 1.8.3, prefix ""
- Threshold rule: highest hit rate with a false-hit rate ≤ 1% (pairwise), or with (wrong + false hits) / all queries ≤ 1% (retrieval); chosen on the tune split, reported on the test split. Intervals are Wilson 95%.
- Thresholds swept from 0.500 to 0.999 in steps of 0.001.
- Curves (test split): `BAAI_bge-small-en-v1.5_pairwise.svg`, `BAAI_bge-small-en-v1.5_retrieval.svg`; numbers in `BAAI_bge-small-en-v1.5_curves.csv`.

## Data

Pairs whose two texts are identical after normalization are dropped (they score 1.0 with any model).

| Source | Language | Split | Paraphrase pairs | Hard-negative pairs | Identical pairs dropped |
|---|---|---|---:|---:|---:|
| qqp | en | tune | 2153 | 3835 | 12 |
| qqp | en | test | 2161 | 3826 | 13 |
| paws | en | tune | 3514 | 4461 | 25 |
| paws | en | test | 3505 | 4459 | 36 |
| selfbuilt | en | tune | 881 | 874 | 0 |
| selfbuilt | en | test | 1066 | 1006 | 0 |

## Pairwise

| Set | Threshold (tune) | Test hit rate | Test false-hit rate |
|---|---:|---|---|
| qqp | 0.9720 | 16.5% [15.0, 18.1] (357/2161) | 1.2% [0.9, 1.6] (45/3826) |
| paws | 0.9990 (no threshold met the limit) | 4.2% [3.6, 4.9] (147/3505) | 0.8% [0.6, 1.1] (37/4459) |
| selfbuilt | 0.9930 | 30.8% [28.1, 33.6] (328/1066) | 0.5% [0.2, 1.2] (5/1006) |
| en: qqp + selfbuilt | 0.9850 | 26.0% [24.5, 27.5] (838/3227) | 0.8% [0.6, 1.1] (37/4832) |

Self-built test false-hit rate by category at its own threshold:

- entity: 0.8% [0.3, 2.1] (4/480)
- number: 0.0% [0.0, 2.6] (0/144)
- time_unit: 0.3% [0.0, 1.5] (1/382)

## Retrieval

For each source and index size: the threshold chosen on the tune split, and the test-split rates at that threshold. Queries whose own text is already in the index are skipped: the exact cache answers them first.

| Source | Index size | Anchors (test) | Queries skipped (test) | Threshold (tune) | Correct hits | Wrong hits | False hits | Bad hits / all | HNSW top-1 = exact top-1 |
|---|---:|---:|---:|---:|---|---|---|---|---:|
| qqp | 1000 | 500 (subsample) | 0 | 0.9570 | 25.4% [19.6, 32.2] (46/181) | 0.6% [0.1, 3.1] (1/181) | 3.4% [1.9, 5.9] (11/328) | 2.4% [1.4, 4.1] (12/509) | 100.0% |
| qqp | 5000 | 2500 (subsample) | 15 | 0.9780 | 13.2% [11.2, 15.6] (120/909) | 1.3% [0.8, 2.3] (12/909) | 0.7% [0.4, 1.2] (11/1605) | 0.9% [0.6, 1.4] (23/2514) | 100.0% |
| qqp | 20000 | 5917 | 87 | 0.9880 | 7.3% [6.3, 8.5] (153/2100) | 1.9% [1.4, 2.5] (39/2100) | 0.7% [0.5, 1.1] (28/3800) | 1.1% [0.9, 1.4] (67/5900) | 100.0% |
| paws | 1000 | 500 (subsample) | 44 | 0.9990 (none met the limit) | 4.4% [2.7, 7.0] (16/364) | 0.8% [0.3, 2.4] (3/364) | 0.7% [0.2, 2.1] (3/418) | 0.8% [0.4, 1.7] (6/782) | 100.0% |
| paws | 5000 | 2500 (subsample) | 1359 | 0.9990 (none met the limit) | 4.4% [3.4, 5.7] (53/1205) | 3.7% [2.8, 5.0] (45/1205) | 4.6% [3.6, 5.8] (68/1480) | 4.2% [3.5, 5.0] (113/2685) | 100.0% |
| paws | 20000 | 4933 | 5361 | 0.9990 (none met the limit) | 4.2% [3.2, 5.5] (52/1227) | 5.7% [4.5, 7.1] (70/1227) | 8.2% [6.9, 9.8] (113/1376) | 7.0% [6.1, 8.1] (183/2603) | 100.0% |
| selfbuilt | 1000 | 500 (subsample) | 0 | 0.9880 | 52.0% [48.9, 55.1] (520/1000) | 0.0% [0.0, 0.4] (0/1000) | 1.6% [1.0, 2.6] (15/942) | 0.8% [0.5, 1.3] (15/1942) | 100.0% |
| selfbuilt | 5000 | 533 | 0 | 0.9880 | 52.2% [49.2, 55.1] (556/1066) | 0.0% [0.0, 0.4] (0/1066) | 1.5% [0.9, 2.4] (15/1006) | 0.7% [0.4, 1.2] (15/2072) | 100.0% |
| selfbuilt | 20000 | 533 | 0 | 0.9880 | 52.2% [49.2, 55.1] (556/1066) | 0.0% [0.0, 0.4] (0/1066) | 1.5% [0.9, 2.4] (15/1006) | 0.7% [0.4, 1.2] (15/2072) | 100.0% |

## Thresholds per language (retrieval, pooled over sources at the largest index size per language)

- **en, all sources** (qqp + paws + selfbuilt; index size 20000): threshold **0.9990** (no threshold met the limit) — test correct hits 1.3% [1.0, 1.7] (57/4393), wrong hits 1.6% [1.3, 2.0] (70/4393), false hits 1.9% [1.6, 2.2] (115/6182)
- **en, without PAWS** (qqp + selfbuilt; index size 20000): threshold **0.9880** — test correct hits 22.4% [21.0, 23.9] (709/3166), wrong hits 1.2% [0.9, 1.7] (39/3166), false hits 0.9% [0.7, 1.2] (43/4806)
