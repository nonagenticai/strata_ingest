//! The OCR engine router: a deterministic, pure per-page choice between the deployment's two
//! OCR engines, from features Convert already produced. No model call, no rasteriser — the rule
//! table is the whole decision, and it carries a [`RULE_ID`] so every recorded decision can be
//! replayed against the table that made it.
//!
//! The thresholds are measured, not invented: they come from the head-to-head in
//! `docs/ocr-engine-routing.md`, which is the record of the run that set them. When the table
//! changes, [`RULE_ID`] changes with it.
//!
//! The tie-breaker ([`crate::config::TieBreak::Vision`]) re-decides a **batch** whose pages land
//! in the ambiguity band ([`Decision::ambiguous`]) from one sampled page. The band is part of the
//! table, so "ambiguous" means the same thing in the measurement and in production.

/// Identifies the rule table below. Bump it whenever a threshold or the order changes; recorded
/// decisions name it, so a replay knows which table to use.
pub const RULE_ID: &str = "ocr-router-v1";

/// A page's features: what Convert saw of it without OCR.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PageFeature {
    /// Non-whitespace characters in docling's markdown for the page, image tags ignored
    /// (the same count [`crate::pipeline::triage::low_text_pages`] uses).
    pub chars: usize,
    /// Body items docling placed on the page, by kind.
    pub texts: usize,
    pub tables: usize,
    pub pictures: usize,
    /// The page box in points, when docling reported one.
    pub width: Option<f32>,
    pub height: Option<f32>,
    /// docling reported the page but left it out of a `partial_success` (nothing to read).
    pub missing: bool,
}

impl PageFeature {
    /// Width / height, when both are known and the height is non-zero.
    pub fn aspect(&self) -> Option<f32> {
        match (self.width, self.height) {
            (Some(w), Some(h)) if h > 0.0 => Some(w / h),
            _ => None,
        }
    }
}

/// The engine a page is routed to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Engine {
    /// granite-docling v2 on the VLM docling-serve (`pipeline = vlm`).
    Vlm,
    /// The text engine (Mistral `/ocr` contract; PaddleOCR-VL).
    Text,
}

impl Engine {
    pub fn as_str(self) -> &'static str {
        match self {
            Engine::Vlm => "docling-vlm",
            Engine::Text => "text",
        }
    }
}

/// One page's decision. `rule` is the table row that fired; `reason` is the same token the step
/// records, so an operator can group pages by why they went where they did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub engine: Engine,
    pub rule: &'static str,
    /// Inside the tie-breaker's ambiguity band (the last rule that could go either way).
    pub ambiguous: bool,
}

/// More body items than this on a page means a structured page: the VLM's reading order and
/// table handling matter more than raw glyph recall.
pub const STRUCTURED_ITEMS: usize = 12;
/// The band above [`NO_ITEMS`] and below [`STRUCTURED_ITEMS`] is where the two engines are close
/// enough that the tie-breaker may be worth one vision call.
pub const NO_ITEMS: usize = 2;

/// Route one page. Deterministic and total: every input gets a decision.
pub fn route(f: &PageFeature) -> Decision {
    if f.missing {
        return Decision {
            engine: Engine::Vlm,
            rule: "missing_page",
            ambiguous: false,
        };
    }
    if f.tables >= 1 {
        return Decision {
            engine: Engine::Vlm,
            rule: "page_table",
            ambiguous: false,
        };
    }
    if f.pictures >= 1 {
        return Decision {
            engine: Engine::Vlm,
            rule: "page_figure",
            ambiguous: false,
        };
    }
    if f.texts >= STRUCTURED_ITEMS {
        return Decision {
            engine: Engine::Vlm,
            rule: "structured",
            ambiguous: false,
        };
    }
    if f.texts >= NO_ITEMS {
        return Decision {
            engine: Engine::Text,
            rule: "sparse_text",
            ambiguous: true,
        };
    }
    Decision {
        engine: Engine::Text,
        rule: "no_items",
        ambiguous: false,
    }
}

/// Routes a page that docling never saw (no features at all): the VLM, which needs no text layer
/// and no provenance to produce one.
pub const FALLBACK_RULE: &str = "features_missing";

/// A contiguous run of pages routed to one engine (one call per run).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub engine: Engine,
    pub pages: Vec<u32>,
}

/// Groups pages (ascending order) into contiguous same-engine runs. Every batch is already
/// contiguous and at most [`crate::pipeline::triage::OCR_PAGES_PER_STEP`] pages, so a run never
/// needs re-cutting.
pub fn runs(pages: &[(u32, Engine)]) -> Vec<Run> {
    let mut out: Vec<Run> = Vec::new();
    for (page, engine) in pages {
        match out.last_mut() {
            Some(r) if r.engine == *engine && r.pages.last().is_some_and(|&l| l + 1 == *page) => {
                r.pages.push(*page);
            }
            _ => out.push(Run {
                engine: *engine,
                pages: vec![*page],
            }),
        }
    }
    out
}

/// The tie-breaker's one closed-set question. The answer must be one label from
/// [`tiebreak_engine`]'s set; anything else degrades to the rule table.
pub const TIEBREAK_PROMPT: &str = "Classify this document page. Answer with exactly one of these \
     words: text, table, form, handwriting, photo, columns. One word only.";

/// The tie-breaker's token cap: one word plus a stop token.
pub const TIEBREAK_MAX_TOKENS: u32 = 8;

/// The engine a tie-breaker label selects; `None` for anything outside the closed set (the
/// caller keeps the rule table's decision). The mapping is part of the measured table.
pub fn tiebreak_engine(label: &str) -> Option<Engine> {
    let l = label
        .trim()
        .trim_matches(|c: char| !c.is_ascii_alphabetic())
        .to_ascii_lowercase();
    match l.as_str() {
        "text" | "handwriting" => Some(Engine::Text),
        "table" | "form" | "photo" | "columns" => Some(Engine::Vlm),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(texts: usize, tables: usize, pictures: usize) -> PageFeature {
        PageFeature {
            chars: 10,
            texts,
            tables,
            pictures,
            width: Some(612.0),
            height: Some(792.0),
            missing: false,
        }
    }

    #[test]
    fn table_and_figure_pages_go_to_the_vlm() {
        assert_eq!(route(&f(0, 1, 0)).rule, "page_table");
        assert_eq!(route(&f(5, 0, 1)).rule, "page_figure");
        assert_eq!(route(&f(0, 1, 0)).engine, Engine::Vlm);
    }

    #[test]
    fn structured_pages_go_to_the_vlm() {
        let d = route(&f(STRUCTURED_ITEMS, 0, 0));
        assert_eq!((d.engine, d.rule), (Engine::Vlm, "structured"));
        assert!(!d.ambiguous);
    }

    #[test]
    fn the_band_is_exactly_between_the_two_thresholds() {
        for n in NO_ITEMS..STRUCTURED_ITEMS {
            let d = route(&f(n, 0, 0));
            assert_eq!(
                (d.engine, d.rule),
                (Engine::Text, "sparse_text"),
                "texts={n}"
            );
            assert!(d.ambiguous, "texts={n} should be ambiguous");
        }
        assert!(!route(&f(NO_ITEMS - 1, 0, 0)).ambiguous);
        assert!(!route(&f(STRUCTURED_ITEMS, 0, 0)).ambiguous);
    }

    #[test]
    fn a_page_with_no_items_goes_to_the_text_engine_unambiguously() {
        let d = route(&PageFeature::default());
        assert_eq!((d.engine, d.rule), (Engine::Text, "no_items"));
        assert!(!d.ambiguous);
    }

    #[test]
    fn a_page_docling_left_out_goes_to_the_vlm() {
        let mut p = f(0, 0, 0);
        p.missing = true;
        let d = route(&p);
        assert_eq!((d.engine, d.rule), (Engine::Vlm, "missing_page"));
    }

    #[test]
    fn the_rule_table_is_pinned() {
        // A change here must come with a RULE_ID bump and a new measurement table.
        assert_eq!(RULE_ID, "ocr-router-v1");
        assert_eq!(STRUCTURED_ITEMS, 12);
        assert_eq!(NO_ITEMS, 2);
        let table: Vec<(&str, Engine)> = [
            f(0, 0, 0),
            f(1, 0, 0),
            f(2, 0, 0),
            f(11, 0, 0),
            f(12, 0, 0),
            f(0, 1, 0),
            f(0, 0, 1),
        ]
        .map(|p| {
            let d = route(&p);
            (d.rule, d.engine)
        })
        .to_vec();
        assert_eq!(
            table,
            vec![
                ("no_items", Engine::Text),
                ("no_items", Engine::Text),
                ("sparse_text", Engine::Text),
                ("sparse_text", Engine::Text),
                ("structured", Engine::Vlm),
                ("page_table", Engine::Vlm),
                ("page_figure", Engine::Vlm),
            ]
        );
    }

    #[test]
    fn aspect_is_only_known_with_both_sides() {
        assert_eq!(f(0, 0, 0).aspect(), Some(612.0 / 792.0));
        let mut p = f(0, 0, 0);
        p.height = None;
        assert_eq!(p.aspect(), None);
        let mut p = f(0, 0, 0);
        p.height = Some(0.0);
        assert_eq!(p.aspect(), None);
    }

    fn d(engine: Engine) -> Decision {
        Decision {
            engine,
            rule: "test",
            ambiguous: false,
        }
    }

    #[test]
    fn runs_group_only_contiguous_same_engine_pages() {
        let ds = vec![
            (0, Engine::Vlm),
            (1, Engine::Vlm),
            (2, Engine::Text),
            (3, Engine::Vlm),
            (5, Engine::Vlm),
        ];
        let got = runs(&ds);
        assert_eq!(
            got,
            vec![
                Run {
                    engine: Engine::Vlm,
                    pages: vec![0, 1]
                },
                Run {
                    engine: Engine::Text,
                    pages: vec![2]
                },
                Run {
                    engine: Engine::Vlm,
                    pages: vec![3]
                },
                Run {
                    engine: Engine::Vlm,
                    pages: vec![5]
                },
            ]
        );
        assert!(runs(&[]).is_empty());
        // `d()` stays exercised so the helper cannot rot unnoticed.
        assert_eq!(d(Engine::Text).engine, Engine::Text);
    }

    #[test]
    fn tiebreak_labels_outside_the_closed_set_do_not_decide() {
        assert_eq!(tiebreak_engine("table"), Some(Engine::Vlm));
        assert_eq!(tiebreak_engine(" Table.\n"), Some(Engine::Vlm));
        assert_eq!(tiebreak_engine("text"), Some(Engine::Text));
        assert_eq!(tiebreak_engine("handwriting"), Some(Engine::Text));
        assert_eq!(tiebreak_engine("columns"), Some(Engine::Vlm));
        assert_eq!(tiebreak_engine("a scanned page"), None);
        assert_eq!(tiebreak_engine(""), None);
    }
}
