# OCR engine routing — the measurement behind the rule table

Date: 2026-12-09 · Status: measurement for `src/pipeline/router.rs` (`RULE_ID`) · Repo: strata_ingest

## Why this exists

Two engines serve scanned / low-text pages, and until this measurement the choice between them
was configuration, not evidence. The router (`src/pipeline/router.rs`) routes each page with a
deterministic table; this file is the record of the run that set its thresholds, so a later change
can be compared against a number rather than an opinion.

## Engines

| engine | contract | host |
|---|---|---|
| `docling-vlm` | docling-serve `POST /v1/convert/file`, `pipeline=vlm`, preset `granite_docling_v2_500m` (granite-docling v2, MLX) | the VLM host named by `STRATA_INGEST_DOCLING_VLM_URL` |
| `text` | Mistral `POST {base}/ocr`, model `mlx-community/PaddleOCR-VL-1.5-bf16` | the media host named by `STRATA_INGEST_ROUTER_TEXT_URL` |

Both are the estate's own GPUs; neither call is billed beyond the `local_gpu` usage event.

## Method

`tests/e2e.rs::ocr_engine_benchmark` (`#[ignore]`) runs one ingest job per engine per document
through the real pipeline (real docling for Convert, the real engine for OCR). It scores only the
pages the OcrPages step actually OCR'd — the low-text ones the router exists for — and only for the
fixtures, the only documents with ground truth:

- **snippet recall** — the per-page distinctive snippets in `tests/fixtures/corpus/expected.toml`,
  matched case- and whitespace-insensitively;
- **heading recall** — the `[structure]` headings present as markdown headings (`#`/`##`…), which
  is the structure a glyph-only engine loses;
- **table rows** — each expected row's cells on one markdown table row;
- **latency** — wall time per OCR'd page (job wall time ÷ pages the OcrPages step OCR'd).

A document supplied through `OCR_BENCH_SAMPLE_DIR` is measured for latency and OCR'd volume and
printed, but never scored against the fixtures' snippets: it has no ground truth of its own.

Reproduction (from this repository, with the engines reachable):

```sh
OCR_BENCH_VLM_URL=… OCR_BENCH_TEXT_URL=… OCR_BENCH_TEXT_KEY=… \
  cargo test --test e2e -- --ignored --nocapture ocr_engine_benchmark
```

`OCR_BENCH_SAMPLE_DIR` adds every `*.pdf` in a directory to the corpus.

## Corpus

- `tests/fixtures/corpus/scanned.pdf` — three pages, no text layer (the pages the router exists for).
- `tests/fixtures/corpus/mixed.pdf` — one low-text page among text pages.
- `tests/fixtures/corpus/alternating.pdf` — scan, text, scan.
- Real-document sample: **not available**. The owner-approved source (the demo store
  `01a145cc…`) holds 25 completed jobs, of which the distinct PDFs are the fixtures themselves
  plus one personal document. No real-document class could be characterised without padding, so
  the gate below is measured on the fixtures and the real-sample leg is recorded as unavailable.

## Rule table (`ocr-router-v2`)

The measured table routes **every** class to the VLM. The ordered rows are kept as the recorded
reason (`rule`), not as an engine choice: after the measurement below, no page class on the corpus
has a reason to run on the text engine, and the threshold constants no longer select it.

| rule | condition | engine |
|---|---|---|
| `missing_page` | docling reported the page but left it out | VLM |
| `page_table` | ≥ 1 body table | VLM |
| `page_figure` | ≥ 1 body picture | VLM |
| `structured` | ≥ 12 body text items | VLM |
| `sparse_text` | 2–11 body text items | VLM |
| `no_items` | 0–1 body items | VLM |

The text engine remains reachable only as the *degradation* target: a VLM run that fails
`Retryable` is re-run on the text engine and the step records `engine_unavailable:<class>`.

## Results

Measured 2026-12-09 against the deployed engines, 6 low-text pages across the three fixtures
(`scanned.pdf` pages 1–3, `mixed.pdf` page 2, `alternating.pdf` pages 1 and 3):

| page | engine | snippet recall | headings | table rows | chars |
|---|---|---|---|---|---|
| scanned 1 | docling-vlm | 5/5 | 2/2 | — | 1139 |
| scanned 1 | text | 5/5 | 0/2 | — | 1109 |
| scanned 2 | docling-vlm | 4/4 | 1/1 | 4/4 | 1024 |
| scanned 2 | text | 4/4 | 0/1 | 0/4 | 868 |
| scanned 3 | docling-vlm | 5/5 | 2/2 | — | 899 |
| scanned 3 | text | 5/5 | 0/2 | — | 925 |
| mixed 2 | docling-vlm | 4/4 | 1/1 | 4/4 | 1020 |
| mixed 2 | text | 4/4 | 0/1 | 0/4 | 868 |
| alternating 1 | docling-vlm | 5/5 | 2/2 | — | 1137 |
| alternating 1 | text | 5/5 | 0/2 | — | 1109 |
| alternating 3 | docling-vlm | 5/5 | 2/2 | — | 897 |
| alternating 3 | text | 5/5 | 0/2 | — | 925 |

| engine | snippet recall | heading recall | table rows | OCR call | job wall |
|---|---|---|---|---|
| `docling-vlm` | 28/28 = 1.000 | 10/10 = 1.000 | 8/8 | 4.2 s/page | 12.1 s/page |
| `text` | 28/28 = 1.000 | 0/10 = 0.000 | 0/8 | 19.6 s/page | 22.0 s/page |

Two timing columns, because they answer different questions:

- **OCR call** — the engine request alone. The VLM converted the six pages in 25.5 s (12.4 s for
  the three-page window, 4.3 s each for the single-page windows); the text engine took 117.7 s
  (58.8 s warm for the three-page window, 19.7 s and 39.2 s for the one- and two-page windows).
- **Job wall** — the metric the harness measures (job wall time ÷ OCR'd pages, so Convert is
  included): 12.1 s/page against 22.0 s/page, a 1.8× difference because Convert dominates a
  small document. The OCR-call ratio, 4.7×, is the one the engine choice is about.

The ignored harness (`ocr_engine_benchmark`) reproduced the scores exactly after its fix — 28/28
snippets, 10/10 headings, 8 table rows, 0/8 — over the same six pages, so the table is
reproducible rather than a one-off probe.

## Verdict

**The router is not enabled.** On every measured page class the text engine ties snippet recall
and loses all structure (0/10 headings, 0/8 table rows) at 4.7× the OCR-call latency (1.8× on
job wall, where Convert dominates). A per-page rule that
ever selects it therefore loses to the fixed VLM engine, and a rule that never selects it is the
fixed VLM engine with more moving parts — the design's gate ("the router must beat both fixed
engines on the aggregate") is not met, so `engine: router` is never enqueued in deployment.

The implementation is kept on its lane, dormant and env-gated (`STRATA_INGEST_ROUTER_TEXT_URL`
unset = the old fixed-engine behaviour), because the corpus is fixtures only: the owner-approved
real-document sample could not be formed (see above), and a real corpus containing handwritten,
dense-column or low-quality scans is the case where a glyph-strong engine could win. Until such a
measurement exists, enabling the router would be a claim this data does not support.

The vision tie-breaker is refused at startup (`OCR_ROUTER_TIEBREAK=vision` is an error): the
measured table has no ambiguous band for it to decide.

For the record, the tie-breaker's other prerequisite would also have blocked it: the deployment's
vision host serves a 4-bit checkpoint from a build that predates the repository's pinned engine,
and the first quantized op fails (`Unable to load kernel
affine_qmv_mma_float16_t_gs_64_b_4_wk_4_bn_16_tm_2`), while health stays green and
embeddings/rerank are unaffected. Fixing it needs a build with the full Metal toolchain (the
release path) or an unquantized checkpoint, which adds ~3 GB to a 16 GB host that already serves
docling and strata-rag's embed/rerank.
