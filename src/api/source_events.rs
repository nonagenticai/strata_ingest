//! Events of a source: its origin says which pages changed, and only those are read again.
//!
//! - `POST|GET /api/sources/{id}/event-keys`, `DELETE /api/sources/{id}/event-keys/{key}`: the
//!   signing keys of a source, for the tenant's own bearer token. A secret is shown once, when it
//!   is made. To rotate: make a second key, switch the origin to it, delete the first.
//! - `POST /api/sources/{id}/events`: for the origin, which has no bearer token. The request is
//!   signed: `X-Strata-Key` (the key's id), `X-Strata-Timestamp` (Unix seconds) and
//!   `X-Strata-Signature: v1=<hex HMAC-SHA256(secret, "{timestamp}.{body}")>`. The key decides
//!   tenant, store and source, so an event reaches nothing else. Before the event is recorded
//!   the key's tenant must pass the licence rule (`api::tenant_licence`): a static-token tenant
//!   is allowed, every other tenant needs an active licence for an accepted app, and the check
//!   fails closed. The same event sent again starts nothing and answers how far it is.
//!
//! All of it is off unless `STRATA_INGEST_SOURCE_EVENTS` is `true` (`Config::source_events`).

use std::collections::{HashMap, HashSet};

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, JsonRejection, PathRejection};
use axum::extract::{Extension, Path, State};
use axum::http::{HeaderMap, StatusCode};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use super::AppState;
use super::auth::{LicenceError, Tenant};
use super::handlers::{bad, parse_options, parse_source_id, validate_store};
use super::sources::take_secret;
use super::tenant_licence;
use crate::config::Secret;
use crate::db::jobs::{self, Job, NewJob};
use crate::db::source_credentials::Stored;
use crate::db::source_events::{self, KeyView, NewEvent, Seen};
use crate::db::source_items::{self, Scope};
use crate::error::{IngestError, Result};
use crate::limits::{EVENT_MAX_ITEMS, EVENT_MAX_SKEW_S};
use crate::netguard;
use crate::pipeline::Ctx;
use crate::pipeline::discover::{Discovery, normalize};
use crate::pipeline::events::{EventItem, EventSource, KIND, Refused, SKIPPED_META};
use crate::pipeline::site_auth::{self, SiteAuthIn};
use crate::providers::crypto::random_secret;

const KEY_HEADER: &str = "x-strata-key";
const TIMESTAMP_HEADER: &str = "x-strata-timestamp";
const SIGNATURE_HEADER: &str = "x-strata-signature";
/// Longest `event_id`.
const MAX_EVENT_ID_CHARS: usize = 200;

fn path_err(e: PathRejection) -> IngestError {
    bad(format!("invalid id in path: {}", e.body_text()))
}

fn source_id(raw: String) -> Result<String> {
    parse_source_id(Some(raw))?.ok_or_else(|| bad("a source id is needed"))
}

// ---------------------------------------------------------------------------------------------
// Keys

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewKeyBody {
    pub store_id: Uuid,
}

/// `POST /api/sources/{id}/event-keys {store_id}` → 201 `{key_id, store_id, secret}`. 409
/// `conflict` when the source has the most keys it may have; 503 `provider_key_unconfigured` when
/// this deployment cannot seal secrets.
pub async fn create_key(
    State(s): State<AppState>,
    Extension(Tenant(tenant)): Extension<Tenant>,
    id: std::result::Result<Path<String>, PathRejection>,
    body: std::result::Result<Json<NewKeyBody>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>)> {
    let Path(id) = id.map_err(path_err)?;
    let source_id = source_id(id)?;
    let Json(NewKeyBody { store_id }) = body.map_err(|e| bad(e.body_text()))?;
    validate_store(&s.ctx, tenant, store_id).await?;
    let key = Uuid::now_v7();
    let secret = random_secret();
    let sealed = s.ctx.providers.seal_event_key(tenant, key, &secret)?;
    let scope = Scope {
        tenant,
        store_id,
        source_id: &source_id,
    };
    source_events::insert_key(&s.ctx.pool, scope, key, &sealed).await?;
    let body = json!({ "key_id": key, "store_id": store_id, "secret": secret.expose() });
    Ok((StatusCode::CREATED, Json(body)))
}

#[derive(Debug, Serialize)]
pub struct KeyList {
    pub keys: Vec<KeyView>,
}

/// `GET /api/sources/{id}/event-keys` → `{keys: [{key_id, store_id, created_at, last_used_at}]}`.
pub async fn list_keys(
    State(s): State<AppState>,
    Extension(Tenant(tenant)): Extension<Tenant>,
    id: std::result::Result<Path<String>, PathRejection>,
) -> Result<Json<KeyList>> {
    let Path(id) = id.map_err(path_err)?;
    let keys = source_events::keys(&s.ctx.pool, tenant, &source_id(id)?).await?;
    Ok(Json(KeyList { keys }))
}

/// `DELETE /api/sources/{id}/event-keys/{key}` → 204; events signed with it are refused at once.
pub async fn delete_key(
    State(s): State<AppState>,
    Extension(Tenant(tenant)): Extension<Tenant>,
    ids: std::result::Result<Path<(String, Uuid)>, PathRejection>,
) -> Result<StatusCode> {
    let Path((id, key)) = ids.map_err(path_err)?;
    if source_events::delete_key(&s.ctx.pool, tenant, &source_id(id)?, key).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(IngestError::NotFound)
    }
}

// ---------------------------------------------------------------------------------------------
// Signature

/// HMAC-SHA256 (RFC 2104) of `parts`, one after the other.
pub fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut block = [0u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|b| b ^ 0x36));
    for p in parts {
        inner.update(p);
    }
    let mut outer = Sha256::new();
    outer.update(block.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

/// The 32 bytes of `v1=<64 hex digits>`.
fn signature(header: &str) -> Option<[u8; 32]> {
    let hex = header.strip_prefix("v1=")?.as_bytes();
    if hex.len() != 64 {
        return None;
    }
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    let mut out = [0u8; 32];
    for (o, [high, low]) in out.iter_mut().zip(hex.as_chunks().0) {
        *o = (digit(*high)? << 4) | digit(*low)?;
    }
    Some(out)
}

/// The key that signed `body` for source `path_id`. Whatever is wrong with the signature, the
/// answer is the same; only its rightful holder learns that a signature is too old.
async fn signed_by(
    ctx: &Ctx,
    path_id: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<(Uuid, source_events::Key)> {
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let parts = header(KEY_HEADER)
        .and_then(|k| Uuid::parse_str(k).ok())
        .zip(header(TIMESTAMP_HEADER))
        .zip(header(SIGNATURE_HEADER).and_then(signature));
    let ((id, timestamp), presented) = parts.ok_or(IngestError::Unauthorized)?;
    let key = source_events::key(&ctx.pool, id)
        .await?
        .filter(|k| k.source_id == path_id)
        .ok_or(IngestError::Unauthorized)?;
    let secret = ctx.providers.open_event_key(key.tenant, id, &key.sealed)?;
    let expected = hmac_sha256(
        secret.expose().as_bytes(),
        &[timestamp.as_bytes(), b".", body],
    );
    if !bool::from(expected.ct_eq(&presented)) {
        return Err(IngestError::Unauthorized);
    }
    let at: i64 = timestamp
        .parse()
        .map_err(|_| bad(format!("`{TIMESTAMP_HEADER}` must be Unix seconds")))?;
    if at.abs_diff(Utc::now().timestamp()) > EVENT_MAX_SKEW_S.unsigned_abs() {
        return Err(IngestError::EventExpired(EVENT_MAX_SKEW_S));
    }
    Ok((id, key))
}

/// Ends the keys of a store or source that strata no longer has: nobody tells this service of such a
/// removal, and an old key must not fill the source again. A source without pages here is new.
async fn still_there(ctx: &Ctx, s: Scope<'_>) -> Result<()> {
    let ended = match ctx
        .strata
        .holds_source(s.tenant, s.store_id, s.source_id)
        .await?
    {
        Some(true) => return Ok(()),
        Some(false) if !source_items::any(&ctx.pool, s).await? => return Ok(()),
        // An older strata lists nothing at a router, whatever is below it, so the keys stay.
        Some(false)
            if ctx
                .strata
                .store(s.tenant, s.store_id)
                .await?
                .is_some_and(|store| !store.takes_documents()) =>
        {
            return Err(IngestError::Conflict(format!(
                "strata lists no document of source {} for router {}: it was removed, or its \
                 documents are in other stores below",
                s.source_id, s.store_id
            )));
        }
        Some(false) => Some(s.source_id),
        None => None,
    };
    let keys = source_events::end_keys(&ctx.pool, s.tenant, s.store_id, ended).await?;
    tracing::info!(store = %s.store_id, source = %s.source_id, keys, "event keys of a removed source ended");
    Err(IngestError::Unauthorized)
}

// ---------------------------------------------------------------------------------------------
// Events

/// An event's body, without its `credentials`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EventIn {
    event_id: String,
    #[serde(default)]
    changed: Vec<String>,
    #[serde(default)]
    removed: Vec<String>,
    /// `{"type": "bearer" | "basic" | "cookie", "marker"?}` with `credentials`.
    #[serde(default)]
    auth: Option<SiteAuthIn>,
}

/// The pages an event names, in its order: each URL once, without its fragment.
#[derive(Debug, PartialEq, Eq)]
struct Named {
    /// With whether it is announced as removed.
    pages: Vec<(url::Url, bool)>,
    refused: Vec<Refused>,
}

fn named(changed: &[String], removed: &[String]) -> Named {
    let (mut pages, mut refused, mut seen) = (vec![], vec![], HashSet::new());
    let all = changed.iter().map(|u| (u, false));
    // Named as both: it is there, or was; the origin decides either way.
    for (raw, removed) in all.chain(removed.iter().map(|u| (u, true))) {
        match netguard::check_url(raw) {
            Ok(u) => {
                let u = normalize(&u);
                if seen.insert(u.clone()) {
                    pages.push((u, removed));
                }
            }
            Err(_) => refused.push(Refused {
                url: raw.chars().take(netguard::MAX_URL_LEN).collect(),
                reason: "invalid_url".into(),
            }),
        }
    }
    Named { pages, refused }
}

/// What makes an event the same event: its pages, in any order.
fn digest(changed: &[String], removed: &[String]) -> [u8; 32] {
    let sorted = |v: &[String]| {
        let mut v = v.to_vec();
        v.sort();
        v.dedup();
        v
    };
    Sha256::digest(
        json!([sorted(changed), sorted(removed)])
            .to_string()
            .as_bytes(),
    )
    .into()
}

/// The pages to ask for: those the source has (under this address or one that redirects to it), and
/// those one of its crawls or sitemaps may find. The rest is refused.
async fn in_scope(ctx: &Ctx, s: Scope<'_>, named: Named) -> Result<(Vec<EventItem>, Vec<Refused>)> {
    let Named { pages, mut refused } = named;
    let urls: Vec<String> = pages.iter().map(|(u, _)| u.to_string()).collect();
    let mut known: HashMap<String, Vec<(String, bool)>> = HashMap::new();
    for a in source_items::addresses(&ctx.pool, s, &urls).await? {
        let signed = a.signed_in == Some(true);
        if a.url != a.item_key {
            known
                .entry(a.url)
                .or_default()
                .push((a.item_key.clone(), signed));
        }
        let own = (a.item_key.clone(), signed);
        known.entry(a.item_key).or_default().push(own);
    }
    let walks: Vec<Discovery> = jobs::walks(&ctx.pool, s)
        .await?
        .into_iter()
        .filter_map(|w| serde_json::from_value(w).ok())
        .collect();
    let (mut items, mut taken) = (vec![], HashSet::new());
    let mut take = |url: String, signed: bool, removed: bool| {
        if taken.insert(url.clone()) {
            items.push(EventItem {
                url,
                signed,
                removed,
            });
        }
    };
    for (u, removed) in pages {
        let url = u.to_string();
        if let Some(targets) = known.get(&url) {
            // An address in clear text that led to an encrypted page is not asked with the credential.
            let signed = targets.iter().any(|(_, signed)| *signed);
            let clear = |url: &str| url.starts_with("http:");
            if !(signed && clear(&url) && targets.iter().any(|(key, _)| !clear(key))) {
                take(url, signed, removed);
            }
            // Only a page's own address proves that it is gone.
            for (key, signed) in targets {
                take(key.clone(), *signed, removed);
            }
            continue;
        }
        let mut found = walks.iter().filter(|w| w.covers(&u)).peekable();
        if found.peek().is_none() {
            refused.push(Refused {
                url,
                reason: "out_of_scope".into(),
            });
            continue;
        }
        take(url, found.all(Discovery::signs_in), removed);
    }
    Ok((items, refused))
}

/// The credential for the pages that need one, sealed for `job`. An event that lacks it is refused
/// as a whole: a page that is quietly not read would look like one that did not change.
fn credential(
    ctx: &Ctx,
    tenant: Uuid,
    job: Uuid,
    items: &[EventItem],
    given: Option<(SiteAuthIn, Secret)>,
) -> Result<Option<(String, Option<String>, Stored)>> {
    let signed: Vec<url::Url> = items
        .iter()
        .filter(|i| i.signed)
        .filter_map(|i| url::Url::parse(&i.url).ok())
        .collect();
    let Some(first) = signed.first() else {
        return Ok(None);
    };
    let Some((auth, secret)) = given else {
        let urls: Vec<&str> = signed.iter().map(url::Url::as_str).collect();
        return Err(IngestError::CredentialRequired(format!(
            "these pages are read with a credential, which is not kept after a run; send the event \
             again with `auth` and `credentials`, or without them: {}",
            urls.join(" ")
        )));
    };
    if signed.iter().any(|u| u.origin() != first.origin()) {
        return Err(IngestError::InvalidInput(
            "one `credentials` is for the pages of one origin; send an event per origin".into(),
        ));
    }
    let stored = site_auth::seal(ctx, tenant, job, first, &auth, &secret)?;
    Ok(Some((auth.kind.clone(), auth.marker()?, stored)))
}

/// The tenant licence rule for a signed event (`api::tenant_licence`): the key's tenant must be
/// a static-token tenant or hold an active licence for an app in `STRATA_INGEST_LICENSE_APP_KEYS`.
/// Same statuses and codes as the bearer licence check (`api::auth`): no active licence 401
/// `unauthorized`, an active licence of another app 403 `licence_app_not_allowed`, lookup
/// unavailable or not configured 503 `licence_unavailable` (fail closed).
async fn authorize_tenant(s: &AppState, tenant: Uuid) -> Result<()> {
    let static_tenant = s.ctx.cfg.tokens.iter().any(|(t, _)| *t == tenant);
    let verdict =
        tenant_licence::check_event_tenant(tenant, static_tenant, s.licence_tenant.as_deref())
            .await;
    match verdict {
        Ok(()) => Ok(()),
        Err(LicenceError::Invalid) => Err(IngestError::LicenceNotActive),
        Err(LicenceError::AppNotAllowed) => Err(IngestError::LicenceAppNotAllowed),
        Err(LicenceError::Unavailable) => Err(IngestError::LicenceUnavailable(
            if s.licence_tenant.is_none() {
                "the tenant licence lookup is not configured"
            } else {
                "licence check unavailable, try again"
            },
        )),
    }
}

/// `POST /api/sources/{id}/events` → 202 when the event is new, 200 when it was accepted before
/// (nothing is started): `{event_id, job_id, status, error?, held?, items: [{url, status, error?}],
/// refused: [{url, reason}]}`. 401 `unauthorized` | `event_expired`; 403
/// `licence_app_not_allowed`; 409 `credential_required`, or `conflict` for an `event_id` used for
/// other pages; 413 `payload_too_large`; 422 `out_of_scope` when no page is of this source; 503
/// `busy` | `licence_unavailable`. Refused events are not remembered.
pub async fn receive(
    State(s): State<AppState>,
    id: std::result::Result<Path<String>, PathRejection>,
    headers: HeaderMap,
    body: std::result::Result<Bytes, BytesRejection>,
) -> Result<(StatusCode, Json<Value>)> {
    let ctx = &s.ctx;
    let Path(id) = id.map_err(path_err)?;
    let body = body.map_err(|e| match e.status() {
        StatusCode::PAYLOAD_TOO_LARGE => IngestError::PayloadTooLarge,
        _ => bad(e.body_text()),
    })?;
    let (key_id, key) = signed_by(ctx, &id, &headers, &body).await?;
    authorize_tenant(&s.0, key.tenant).await?;
    let scope = Scope {
        tenant: key.tenant,
        store_id: key.store_id,
        source_id: &key.source_id,
    };
    // serde's messages may quote the body: only the part without the credential is parsed by name.
    let mut body: Map<String, Value> =
        serde_json::from_slice(&body).map_err(|_| bad("the body must be a JSON object"))?;
    let secret = take_secret(&mut body)?;
    let event: EventIn = serde_json::from_value(Value::Object(body))
        .map_err(|e| bad(format!("invalid event: {e}")))?;
    let event_id = event.event_id.trim();
    if event_id.is_empty()
        || event_id.chars().count() > MAX_EVENT_ID_CHARS
        || event_id.chars().any(char::is_control)
    {
        return Err(bad(format!(
            "`event_id` must be 1 to {MAX_EVENT_ID_CHARS} characters without control characters"
        )));
    }
    let count = event.changed.len() + event.removed.len();
    if !(1..=EVENT_MAX_ITEMS).contains(&count) {
        return Err(bad(format!(
            "an event names 1 to {EVENT_MAX_ITEMS} pages in `changed` and `removed`; this one \
             names {count}"
        )));
    }
    let given = match (event.auth, secret) {
        (None, None) => None,
        (Some(a), Some(s)) => Some((a, s)),
        _ => return Err(bad("`auth` and `credentials` go together")),
    };
    let digest = digest(&event.changed, &event.removed);
    if let Some(seen) = source_events::seen(&ctx.pool, scope, event_id).await? {
        return again(ctx, scope, event_id, &digest, &seen).await;
    }
    still_there(ctx, scope).await?;
    let named = named(&event.changed, &event.removed);
    let (items, refused) = in_scope(ctx, scope, named).await?;
    if items.is_empty() {
        let first = refused.first().map_or("", |r| r.url.as_str());
        return Err(IngestError::OutOfScope(format!(
            "no page of the event belongs to this source: it is neither known nor inside one of its \
             crawls or sitemaps ({first})"
        )));
    }
    let job_id = Uuid::now_v7();
    let credential = credential(ctx, key.tenant, job_id, &items, given)?;
    let (auth, marker, credential) = match credential {
        Some((kind, marker, stored)) => (Some(kind), marker, Some(stored)),
        None => (None, None, None),
    };
    let pages = i32::try_from(items.len()).unwrap_or(i32::MAX);
    let source = EventSource {
        kind: KIND.into(),
        event_id: event_id.into(),
        items,
        refused,
        auth,
        marker,
    };
    let new = NewEvent {
        event_id,
        digest: &digest,
        key_id,
        pages,
        job_id,
        job: NewJob {
            tenant: key.tenant,
            store_id: key.store_id,
            source: serde_json::to_value(&source).map_err(|e| bad(e.to_string()))?,
            options: parse_options(None)?,
        },
        meta: json!({ "source_id": key.source_id }),
        credential,
    };
    match source_events::accept(&ctx.pool, scope, &new).await? {
        Some(seen) => again(ctx, scope, event_id, &digest, &seen).await,
        None => Ok((
            StatusCode::ACCEPTED,
            Json(view(ctx, scope, event_id, Some(job_id)).await?),
        )),
    }
}

/// The answer to an event that was accepted before.
async fn again(
    ctx: &Ctx,
    scope: Scope<'_>,
    event_id: &str,
    digest: &[u8],
    seen: &Seen,
) -> Result<(StatusCode, Json<Value>)> {
    if seen.digest != digest {
        return Err(IngestError::Conflict(
            "this `event_id` was used for other pages; give every event its own".into(),
        ));
    }
    let view = view(ctx, scope, event_id, seen.job_id).await?;
    Ok((StatusCode::OK, Json(view)))
}

/// How far an event is.
async fn view(ctx: &Ctx, s: Scope<'_>, event_id: &str, job_id: Option<Uuid>) -> Result<Value> {
    let job = match job_id {
        Some(id) => match jobs::job(&ctx.pool, s.tenant, id).await {
            Ok(job) => Some(job),
            Err(IngestError::NotFound) => None,
            Err(e) => return Err(e),
        },
        None => None,
    };
    let Some(job) = job else {
        return Ok(json!({ "event_id": event_id, "job_id": null, "status": "deleted" }));
    };
    let source = EventSource::deserialize(&job.source)
        .map_err(|e| IngestError::InvalidInput(format!("stored event: {e}")))?;
    let progress = source_events::progress(&ctx.pool, s, job.id).await?;
    let mut out = json!({
        "event_id": event_id,
        "job_id": job.id,
        "status": job.status,
        "items": items_view(&job, &source, &progress),
        "refused": source.refused,
    });
    if let Some(e) = &job.error {
        out["error"] = e.clone();
    }
    if let Some(h) = job.meta.get("held") {
        out["held"] = h.clone();
    }
    Ok(out)
}

/// The state of each page: `queued`, `running`, `delivered` (strata has what the origin has),
/// `gone` (and no longer in the source), `kept` (it answered 404 / 410, but is not removed), or
/// what its job ended as, with the reason.
fn items_view(job: &Job, source: &EventSource, progress: &[source_events::Progress]) -> Vec<Value> {
    let skipped: Vec<Refused> = job
        .meta
        .get(SKIPPED_META)
        .and_then(|v| Vec::deserialize(v).ok())
        .unwrap_or_default();
    let open = matches!(job.status.as_str(), "queued" | "running" | "cancelling");
    let item = |i: &EventItem| {
        if let Some(p) = progress.iter().find(|p| p.url == i.url) {
            let status = match p.status.as_str() {
                "completed" if !p.gone => "delivered",
                "completed" if !p.known => "gone",
                "completed" if open => "running",
                "completed" => "kept",
                other => other,
            };
            let mut v = json!({ "url": i.url, "status": status });
            if let Some(e) = &p.error {
                v["error"] = e.clone();
            }
            return v;
        }
        match skipped.iter().find(|r| r.url == i.url) {
            Some(r) => json!({
                "url": i.url, "status": "failed",
                "error": { "code": r.reason, "message": "the page's host was refused" },
            }),
            None if open => json!({ "url": i.url, "status": "queued" }),
            None => json!({ "url": i.url, "status": job.status }),
        }
    };
    source.items.iter().map(item).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// RFC 4231, test cases 1, 2 and 6 (a key longer than a block).
    #[test]
    fn hmac_is_the_standard_one() {
        for (key, data, mac) in [
            (
                &[0x0b; 20][..],
                &b"Hi There"[..],
                "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
            ),
            (
                b"Jefe",
                b"what do ya want for nothing?",
                "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
            ),
            (
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First",
                "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
            ),
        ] {
            assert_eq!(hex(&hmac_sha256(key, &[data])), mac);
            let (a, b) = data.split_at(3);
            assert_eq!(hex(&hmac_sha256(key, &[a, b])), mac);
        }
    }

    #[test]
    fn a_signature_is_v1_and_64_hex_digits() {
        let good = format!("v1={}", "0f".repeat(32));
        assert_eq!(signature(&good), Some([0x0f; 32]));
        for wrong in [
            "0f".repeat(32),
            format!("v2={}", "0f".repeat(32)),
            format!("v1={}", "0f".repeat(31)),
            format!("v1={}", "0g".repeat(32)),
            format!("v1={}", "é".repeat(32)),
            String::new(),
        ] {
            assert_eq!(signature(&wrong), None, "{wrong}");
        }
    }

    #[test]
    fn a_page_is_named_once_and_an_internal_address_never() {
        let v = |urls: &[&str]| urls.iter().map(|u| u.to_string()).collect::<Vec<_>>();
        let n = named(
            &v(&[
                "https://a.example/x#1",
                "https://a.example/x",
                "ftp://a.example/",
            ]),
            &v(&[
                "https://a.example/x",
                "https://a.example/y",
                "http://127.0.0.1/",
            ]),
        );
        let pages: Vec<(&str, bool)> = n.pages.iter().map(|(u, r)| (u.as_str(), *r)).collect();
        assert_eq!(
            pages,
            [
                ("https://a.example/x", false),
                ("https://a.example/y", true)
            ]
        );
        let refused: Vec<&str> = n.refused.iter().map(|r| r.url.as_str()).collect();
        assert_eq!(refused, ["ftp://a.example/", "http://127.0.0.1/"]);
    }

    #[test]
    fn the_order_of_pages_does_not_make_another_event() {
        let v = |urls: &[&str]| urls.iter().map(|u| u.to_string()).collect::<Vec<_>>();
        assert_eq!(digest(&v(&["a", "b"]), &[]), digest(&v(&["b", "a"]), &[]));
        assert_ne!(digest(&v(&["a"]), &[]), digest(&[], &v(&["a"])));
    }
}
