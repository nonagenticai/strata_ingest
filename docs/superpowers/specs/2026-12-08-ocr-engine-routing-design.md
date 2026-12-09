# Intelligent OCR engine routing — design

Date: 2026-12-08 · Status: approved by the owner (approach D → A → B; corpus = fixtures + a
bounded real sample; the vision host chat repair is in scope) · Repo: strata_ingest

## Intent

strata-ingest now has two real OCR engines for scanned / low-text pages:

- **granite-docling v2 (500M, MLX)** on the VLM host (deployment config
  `STRATA_INGEST_DOCLING_VLM_URL`), deployed 2026-12-08. Measured 2–4 s/page,
  structure-aware (headings, tables, reading order).
- **PaddleOCR-VL 1.5** on the media host — the Mistral `/ocr` contract, reached through an OCR
  provider registration; strong at raw glyphs, no document structure.

Today the choice is configuration precedence, not evidence: a registered provider wins,
otherwise docling runs. Nothing measures whether either is right for a page. This design
makes the choice measured and per page.

## Goals

1. A reproducible per-page head-to-head of both engines on a fixed corpus (the missing
   measurement: today only `docling-cpu` is scored, and the provider path is faked in tests).
2. A deterministic router, derived from that measurement, that wins on the aggregate
   (snippet recall + structure) over either engine used alone.
3. A VLM tie-breaker for pages the deterministic rule calls ambiguous — one sampled page
   image per batch, closed-set question — **off by default** until its own measurement
   justifies it.
4. Every per-page decision recorded (job meta + step output) so it can be replayed and audited.

## Non-goals

- Overriding a tenant's registered OCR provider. A registration is an explicit choice; the
  router runs only where the tenant has none.
- Online/adaptive learning. The rule is re-derived offline as a deliberate act.
- Adding a model host.
- Score-based confidence from the engines (neither emits one — that alternative was rejected).

## Constraints that shape the design

- OcrPages batches are **8 contiguous pages per step**, 600 s deadline, **one heavy slot per
  pod**. A router that splits a batch per engine must keep each sub-batch ≤ 8 pages.
- **Provider defaults are dev-gated**: `Providers::new` builds the `providers.toml` defaults
  only when `mode == Dev` (`src/providers/registry.rs:473`). The deployed process runs the
  default `Mode::Dev` (no `STRATA_INGEST_MODE` in the pod), so the `[ocr]` default was live
  until it was commented out on 2026-12-08. The router must not depend on that ambiguity.
- **No PDF page rasterizer exists in the repo.** `src/pipeline/page_images.rs` handles images
  of *URL* pages only; the provider OCR path sends the whole PDF to the vendor and docling
  renders internally. Ink coverage/rotation from a rendered page is therefore not available
  without a new dependency; the feature set must come from what Convert already produced.
- the VLM host is a 16 GB box at ~5 GB swap; docling peak 3.7 GB / idle 2.1 GB (idle unload 600 s).
  Its Qwen2-VL chat endpoint is **currently broken for quantized weights**
  (`[metal::Device] Unable to load kernel affine_dequantize_float16_t_gs_64_b_4_hgs_0` — the
  known prebuilt-metallib pin trap), so the tie-breaker has a hard prerequisite.
- Fixtures: `tests/fixtures/corpus/expected.toml` carries per-page distinctive snippets and a
  `scanned.min_snippet_rate = 0.8`; the e2e assertion exercises only the docling path.
- Real tenant documents for the benchmark are a data-handling decision for the owner.

## Approach (chosen by the owner: D → A → B; C rejected)

**D — measure first.** A harness (fixture mode, plus an owner-approved real-document mode)
runs both engines over the corpus, scoring per page: snippet recall (ground truth from
`expected.toml`), structure (heading count and order, table cell count, reading order where a
reference is authored), chars, latency, and cost where the provider reports it. Gate: the
router must beat both fixed engines on the aggregate before it ships.

**A — deterministic router.** Routing runs **inside the OcrPages step**, per page, from
features Convert already produced:

| feature | source today |
|---|---|
| non-whitespace chars, image-tag-free | `low_text_pages` (`src/pipeline/triage.rs:20-43`) |
| body text/table/picture item counts per page | docling `json_content` items (read by Convert for figures; must be persisted per page) |
| page width/height (aspect) | docling `json_content.pages[p]` bbox |
| docling status / missing pages | Convert's `docling_report` |

The rule table comes from D, lives as a pure function carrying a recorded `rule_id`, and needs
no model call and no rasterizer. A batch is partitioned into contiguous per-engine runs only
when the router actually disagrees within it; otherwise it stays one step as today.

**B — VLM tie-breaker (off, and gated).** When A's rule lands inside an ambiguity band, send
**one** sampled page image to the vision endpoint with a closed-set prompt (printed
text / tables / form / handwriting / photo+text / multi-column), cached by content hash, with a
circuit breaker so a vision outage degrades to A. B has two prerequisites that do not exist
today: the chat endpoint must load a quantized VLM again (the `_hgs_0` metallib fix, or an
unquantized checkpoint at ~4.4 GB — worse on a 16 GB host), and the sampled page must be
rendered (a rasterizer in the step, or docling asked for that page's picture).
`STRATA_INGEST_OCR_ROUTER_TIEBREAK=off|vision`, default `off`.

Rejected: **C** — run one engine, verify with the other, escalate. Doubles cost to answer a
question D answers once, offline, and neither engine emits a usable confidence today.

## The parts decided here

- Routing position: inside the docling slot, per page, inside the OcrPages step. A tenant
  registration still wins outright.
- The router's two engines are **deployment config, not the tenant provider registry**: read
  from explicit `STRATA_INGEST_ROUTER_TEXT_URL` (PaddleOCR) and
  `STRATA_INGEST_DOCLING_VLM_URL` (granite-docling), so a `MODE=Production` deployment keeps
  working and a tenant registration is never reinterpreted.
- Degradation: a routed engine that is unreachable never fails the step; the other engine
  runs and the step records `engine` = what actually ran plus `reason="engine_unavailable:…"`.
  The recorded decision never claims an engine that did not run.
- Recorded decision: `job.meta.ocr = {mode, engine:"router", rule_id, pages:{p:{engine,
  reason}}}`; the step's `engine`/`provider`/`model` describe the batch that actually ran.
- Batch partition: one step per contiguous per-engine run, ≤8 pages, only on disagreement.

## What is left to the builder

- Exact feature thresholds and the rule table (from D's numbers).
- Where the per-page item counts are persisted in the convert artifact (today only page
  markdown and a window report are kept).
- Sampling policy for B (which page of a batch), its prompt, and its image source.
- Whether the harness ships as a `#[ignore]`d integration test or a script under `scripts/`.
- Structure reference data for the fixtures (hand-authored headings/tables), without which
  the structure half of the gate cannot be scored.

## Owner decisions (2026-12-08)

1. **Corpus**: fixtures **plus a bounded sample of real documents already stored for the demo
   tenant** (store `01a145cc-…`). The run is one-off; only the aggregate results table (engine ×
   document class × score) is checked in — no document text, filenames or tenant identifiers
   leave the box.
2. **Mini2 chat repair is in scope**: the `_hgs_0` metallib trap must be fixed for this unit so
   B can be measured in the same pass. That repair touches the shared mlx-inference text
   service (strata-rag's embed/rerank run on it), so it lands and is verified as its own step
   before any routing code depends on it.

## Open questions left

None.
