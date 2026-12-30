//! Transcription, OpenAI audio contract: `POST {base}/audio/transcriptions` as multipart
//! (`file`, `model`, `response_format=verbose_json`, `timestamp_granularities[]=segment`,
//! `language`?), answered by `{duration, segments: [{start, end, text}], usage: {seconds}}`.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use super::{
    Body, Capability, ErrorClass, Http, ProviderError, ProviderHealth, Usage, UsageUnit, classify,
    error_text,
};
use crate::config::ProviderCfg;
use crate::netguard::HostGuard;

/// The async transcription job surface the ASR host mounts next to the sync route.
const JOBS_PATH: &str = "/jobs";

/// One submit/poll/cancel leg is bounded on its own; the provider `timeout_ms` is the overall
/// budget for the whole transcription.
const LEG_TIMEOUT: Duration = Duration::from_secs(30);

/// Default status poll cadence; overridable for tests via
/// `STRATA_INGEST_JOBS_POLL_INTERVAL_MS`.
const DEFAULT_POLL_INTERVAL_MS: u64 = 2_000;
const POLL_INTERVAL_ENV: &str = "STRATA_INGEST_JOBS_POLL_INTERVAL_MS";

fn poll_interval() -> Duration {
    let millis = std::env::var(POLL_INTERVAL_ENV)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|millis| *millis > 0)
        .unwrap_or(DEFAULT_POLL_INTERVAL_MS);
    Duration::from_millis(millis)
}

/// Percent-encode one path segment of an opaque job id.
fn escape_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// 404/405/501 (no job route) or 503 `jobs_not_configured`: a provider without the async-job
/// surface (e.g. a BYO OpenAI-compatible vendor), so the sync upload route is used.
fn jobs_unsupported(status: reqwest::StatusCode, body: &[u8]) -> bool {
    if matches!(status.as_u16(), 404 | 405 | 501) {
        return true;
    }
    if status.as_u16() == 503
        && let Ok(value) = serde_json::from_slice::<Value>(body)
    {
        return value.pointer("/error/code").and_then(Value::as_str) == Some("jobs_not_configured");
    }
    false
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Segment {
    pub start_s: f64,
    pub end_s: f64,
    pub text: String,
}

/// Ordered segments; `usage` in whole seconds (`usage.seconds` rounded up).
#[derive(Debug, Clone, PartialEq)]
pub struct Transcript {
    pub segments: Vec<Segment>,
    pub duration_s: Option<f64>,
    pub usage: Usage,
}

pub struct TranscribeClient {
    http: Http,
}

impl fmt::Debug for TranscribeClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TranscribeClient")
            .field("http", &self.http)
            .finish()
    }
}

#[derive(Deserialize)]
struct VerboseResponse {
    #[serde(default)]
    duration: Option<f64>,
    segments: Vec<RawSegment>,
    #[serde(default)]
    usage: Option<AudioUsage>,
}

#[derive(Deserialize)]
struct RawSegment {
    start: f64,
    end: f64,
    text: String,
}

#[derive(Deserialize)]
struct AudioUsage {
    #[serde(default)]
    seconds: Option<f64>,
}

/// A content type for the upload from the file name; providers mostly sniff, but some check it.
fn audio_mime(filename: &str) -> &'static str {
    let ext = filename
        .rsplit_once('.')
        .map(|(_, e)| e.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "wav" => "audio/wav",
        "mp3" | "mpga" | "mpeg" => "audio/mpeg",
        "m4a" | "mp4" => "audio/mp4",
        "ogg" | "oga" | "opus" => "audio/ogg",
        "flac" => "audio/flac",
        "webm" => "audio/webm",
        _ => "application/octet-stream",
    }
}

/// Billable whole seconds: `ceil(seconds)`; unknown for a missing, negative or non-finite value.
fn billable_seconds(seconds: Option<f64>) -> Option<i64> {
    let s = seconds?;
    // `as` saturates; anything near i64::MAX is nonsense either way.
    (s.is_finite() && s >= 0.0).then(|| s.ceil() as i64)
}

impl TranscribeClient {
    pub fn new(cfg: &ProviderCfg, health: Arc<ProviderHealth>) -> crate::Result<Self> {
        Ok(Self {
            http: Http::new(
                Capability::Transcribe,
                &["openai"],
                cfg,
                health,
                &HostGuard::Off,
            )?,
        })
    }

    /// With `guard` on, a tenant-registered provider: connects only to public addresses (or a
    /// trusted host's private one), no proxy.
    pub fn with_guard(
        cfg: &ProviderCfg,
        health: Arc<ProviderHealth>,
        guard: &HostGuard,
    ) -> crate::Result<Self> {
        Ok(Self {
            http: Http::new(Capability::Transcribe, &["openai"], cfg, health, guard)?,
        })
    }

    /// Transcribes `audio` (sent as `filename`); `language` is an ISO-639-1 hint.
    pub async fn transcribe(
        &self,
        audio: Bytes,
        filename: &str,
        language: Option<&str>,
    ) -> Result<Transcript, ProviderError> {
        self.transcribe_for(None, audio, filename, language).await
    }

    /// [`Self::transcribe`] for a tenant's step: the call carries `X-Effective-Tenant-Id` (see
    /// [`super::EFFECTIVE_TENANT_HEADER`]) — this is the call that decides which tenant the
    /// receiving service's usage event names.
    pub async fn transcribe_for(
        &self,
        effective_tenant: Option<Uuid>,
        audio: Bytes,
        filename: &str,
        language: Option<&str>,
    ) -> Result<Transcript, ProviderError> {
        let r = self.call(effective_tenant, audio, filename, language).await;
        self.http.record(r)
    }

    fn http_error(
        &self,
        status: reqwest::StatusCode,
        wait: Option<u64>,
        body: &[u8],
    ) -> ProviderError {
        let code = status.as_u16();
        let mut err = self
            .http
            .error(classify(code), Some(code), error_text(body));
        err.retry_after_s = wait;
        err
    }

    /// The sync multipart `POST {base}/audio/transcriptions` route: the BYO/fallback path.
    async fn call_sync(
        &self,
        effective_tenant: Option<Uuid>,
        audio: Bytes,
        filename: &str,
        language: Option<&str>,
    ) -> Result<Transcript, ProviderError> {
        let len = audio.len() as u64;
        let file = Part::stream_with_length(reqwest::Body::from(audio), len)
            .file_name(filename.to_string())
            .mime_str(audio_mime(filename))
            .expect("static mime strings parse");
        let mut form = Form::new()
            .part("file", file)
            .text("model", self.http.model().to_string())
            .text("response_format", "verbose_json")
            .text("timestamp_granularities[]", "segment");
        if let Some(lang) = language {
            form = form.text("language", lang.to_string());
        }
        let resp: VerboseResponse = self
            .http
            .post(
                "/audio/transcriptions",
                Body::Multipart(form),
                effective_tenant,
            )
            .await?;
        self.order_segments(resp)
    }

    /// Validate and order the answer's segments (both the verbose_json sync body and the
    /// TranscriptionResponse JSON a succeeded job stores carry `segments[].{start,end,text}`).
    fn order_segments(&self, resp: VerboseResponse) -> Result<Transcript, ProviderError> {
        let mut prev_end = 0.0_f64;
        let mut segments = Vec::with_capacity(resp.segments.len());
        for s in resp.segments {
            if !(s.start.is_finite() && s.end.is_finite() && s.start >= 0.0 && s.end >= s.start) {
                return Err(self.http.invalid_response(format!(
                    "segment [{}, {}] is not a valid interval",
                    s.start, s.end
                )));
            }
            if s.start + 1e-6 < prev_end {
                return Err(self.http.invalid_response("segments are not ordered"));
            }
            prev_end = s.end;
            segments.push(Segment {
                start_s: s.start,
                end_s: s.end,
                text: s.text,
            });
        }
        Ok(Transcript {
            segments,
            duration_s: resp.duration,
            usage: Usage {
                units: billable_seconds(resp.usage.and_then(|u| u.seconds)),
                unit: UsageUnit::Seconds,
            },
        })
    }

    /// The stored HTTP answer of a terminal (`succeeded`/`failed`) job row.
    fn stored_answer(&self, view: &Value) -> Result<Transcript, ProviderError> {
        let result = view.get("result");
        let stored_status = result.and_then(|r| r.get("status")).and_then(Value::as_u64);
        let encoded = result
            .and_then(|r| r.get("body_base64"))
            .and_then(Value::as_str);
        if let (Some(code), Some(encoded)) = (stored_status, encoded) {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(encoded.trim())
                .map_err(|e| {
                    self.http
                        .invalid_response(format!("job result body is not base64: {e}"))
                })?;
            let code = u16::try_from(code).unwrap_or(502);
            if (200..300).contains(&code) {
                let resp: VerboseResponse =
                    serde_json::from_slice(&bytes).map_err(|e| self.http.invalid_response(e))?;
                return self.order_segments(resp);
            }
            let status =
                reqwest::StatusCode::from_u16(code).unwrap_or(reqwest::StatusCode::BAD_GATEWAY);
            return Err(self.http_error(status, None, &bytes));
        }
        let message = view
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("the transcription job failed without a stored answer");
        Err(self.http.error(
            ErrorClass::Retryable,
            None,
            format!("transcription job failed: {message}"),
        ))
    }

    async fn call(
        &self,
        effective_tenant: Option<Uuid>,
        audio: Bytes,
        filename: &str,
        language: Option<&str>,
    ) -> Result<Transcript, ProviderError> {
        let deadline = Instant::now() + Duration::from_millis(self.http.timeout_ms());
        let job_input = serde_json::json!({
            "kind": "transcription",
            "input": {
                "audio_base64": base64::engine::general_purpose::STANDARD.encode(&audio),
                "filename": filename,
                "language": language,
                "word_timestamps": false,
                "return_srt": false,
            }
        });
        let submit_body = serde_json::to_vec(&job_input).map_err(|e| {
            self.http
                .invalid_response(format!("encoding the job input: {e}"))
        })?;
        let (status, wait, body) = self
            .http
            .send_raw(
                reqwest::Method::POST,
                JOBS_PATH,
                Some(Body::Json(submit_body)),
                effective_tenant,
                LEG_TIMEOUT,
            )
            .await?;
        if jobs_unsupported(status, &body) {
            return self
                .call_sync(effective_tenant, audio, filename, language)
                .await;
        }
        if !status.is_success() {
            return Err(self.http_error(status, wait, &body));
        }
        let job_id = serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|view| {
                view.get("id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned)
            })
            .ok_or_else(|| {
                self.http
                    .invalid_response("the job submit answer carries no id")
            })?;
        let poll_path = format!("{JOBS_PATH}/{}", escape_segment(&job_id));
        let interval = poll_interval();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            tokio::time::sleep(interval.min(remaining)).await;
            if Instant::now() >= deadline {
                break;
            }
            let polled = self
                .http
                .send_raw(
                    reqwest::Method::GET,
                    &poll_path,
                    None,
                    effective_tenant,
                    LEG_TIMEOUT,
                )
                .await;
            let (status, wait, body) = match polled {
                Ok(answer) => answer,
                Err(err) if err.status == Some(408) => continue,
                Err(err) => return Err(err),
            };
            if !status.is_success() {
                return Err(self.http_error(status, wait, &body));
            }
            let view: Value =
                serde_json::from_slice(&body).map_err(|e| self.http.invalid_response(e))?;
            match view.get("status").and_then(Value::as_str) {
                Some("queued") | Some("running") => continue,
                Some("succeeded") | Some("failed") => return self.stored_answer(&view),
                Some("cancelled") => {
                    return Err(self.http.error(
                        ErrorClass::Retryable,
                        None,
                        "the transcription job was cancelled",
                    ));
                }
                other => {
                    return Err(self.http.invalid_response(format!(
                        "unexpected job status: {}",
                        other.unwrap_or("<missing>")
                    )));
                }
            }
        }
        // Best effort: stop the queued/running work on the host.
        let _ = self
            .http
            .send_raw(
                reqwest::Method::DELETE,
                &poll_path,
                None,
                effective_tenant,
                LEG_TIMEOUT,
            )
            .await;
        Err(self.http.error(
            ErrorClass::Retryable,
            Some(504),
            "transcription job timed out",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn billable_seconds_rounds_up_and_rejects_nonsense() {
        assert_eq!(billable_seconds(Some(12.3)), Some(13));
        assert_eq!(billable_seconds(Some(120.0)), Some(120));
        assert_eq!(billable_seconds(Some(0.0)), Some(0));
        assert_eq!(billable_seconds(Some(-1.0)), None);
        assert_eq!(billable_seconds(Some(f64::NAN)), None);
        assert_eq!(billable_seconds(None), None);
    }

    #[test]
    fn audio_mime_by_extension() {
        assert_eq!(audio_mime("a.WAV"), "audio/wav");
        assert_eq!(audio_mime("talk.mp3"), "audio/mpeg");
        assert_eq!(audio_mime("noext"), "application/octet-stream");
    }
}
