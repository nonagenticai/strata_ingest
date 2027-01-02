//! Tenant licence check for signed source events (`api::source_events`).
//!
//! A source event carries no bearer token: its HMAC key only names the tenant. Before an event
//! is accepted its tenant is checked:
//!
//! - a tenant named in `STRATA_INGEST_API_TOKENS` is a static-token tenant. It has no licence in
//!   the licences service; the static-token configuration is its authorisation, so its events
//!   are allowed without a lookup.
//! - every other tenant is a licence tenant and must hold an active licence for one of
//!   `STRATA_INGEST_LICENSE_APP_KEYS`. The lookup is the licences service's
//!   `GET /licenses/active?tenant_id=<uuid>&app_key=<key>` (`STRATA_INGEST_LICENSE_ACTIVE_URL`),
//!   called with this service's own Keycloak service-account token from the `client_credentials`
//!   grant (`STRATA_INGEST_LICENSE_TOKEN_URL`, `_CLIENT_ID`, `_CLIENT_SECRET`). The licences
//!   service admits a cross-tenant lookup only to a caller holding an internal-service role
//!   (`service-internal`, `onboarding-internal` or `license-admin`), so a 401/403 from it is a
//!   service fault, not a verdict about the tenant.
//!
//! Fail closed: a lookup transport error, a non-2xx other than the documented
//! `no_active_license` 404, an unreadable body, a failed token exchange, or no lookup
//! configured for a non-static tenant is `Unavailable` (503 `licence_unavailable`). No active
//! licence is `Invalid` (401 `unauthorized`); an active licence of another app is
//! `AppNotAllowed` (403 `licence_app_not_allowed`). Active and negative answers are cached at
//! most 60 s in a bounded map keyed by tenant; failures are not cached.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Deserialize;
use uuid::Uuid;

use super::auth::{LICENCE_CACHE_MAX, LICENCE_CACHE_TTL, LicenceError};
use crate::config::TenantLicenceCfg;

/// Whole token exchange or active-licence lookup.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
/// A cached service-account token is refreshed this long before its own expiry.
const TOKEN_REFRESH_LEEWAY: Duration = Duration::from_secs(30);
/// `expires_in` when the token endpoint names none.
const DEFAULT_TOKEN_EXPIRES_IN_S: u64 = 300;
/// Longest token lifetime honoured, whatever `expires_in` claims.
const MAX_TOKEN_LIFETIME: Duration = Duration::from_secs(86_400);

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default = "default_token_expires_in")]
    expires_in: u64,
}

fn default_token_expires_in() -> u64 {
    DEFAULT_TOKEN_EXPIRES_IN_S
}

/// The fields of the licences service's `TokenIntrospectResponse` this check reads; the rest
/// of the answer is ignored.
#[derive(Deserialize)]
struct ActiveLicence {
    #[serde(default)]
    active: bool,
    #[serde(default)]
    tenant_id: Option<String>,
    #[serde(default)]
    app: Option<LicenceApp>,
}

#[derive(Deserialize)]
struct LicenceApp {
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    revoked: Option<bool>,
}

/// The licences service's `404` body for `GET /licenses/active`:
/// `{"detail":{"error":"no_active_license","tenant_id":…,"app_key":…}}`.
#[derive(Deserialize)]
struct NoActiveLicence {
    detail: NoActiveDetail,
}

#[derive(Deserialize)]
struct NoActiveDetail {
    #[serde(default)]
    error: Option<String>,
}

fn is_no_active_licence(body: &[u8]) -> bool {
    serde_json::from_slice::<NoActiveLicence>(body)
        .ok()
        .and_then(|b| b.detail.error)
        .as_deref()
        == Some("no_active_license")
}

/// The verdict on one `200` answer of `GET /licenses/active` for `asked`: same rules as
/// licence introspection (`api::auth`): active, an app that is not revoked, an app key this
/// service accepts, and the tenant that was asked about.
fn judge_answer(body: &ActiveLicence, asked: Uuid, app_keys: &[String]) -> Verdict {
    if !body.active {
        return Err(LicenceError::Invalid);
    }
    let Some(app) = body.app.as_ref().filter(|a| a.revoked != Some(true)) else {
        return Err(LicenceError::Invalid);
    };
    let Some(key) = app.key.as_deref() else {
        return Err(LicenceError::Invalid);
    };
    if !app_keys.iter().any(|a| a == key) {
        return Err(LicenceError::AppNotAllowed);
    }
    match body
        .tenant_id
        .as_deref()
        .and_then(|t| Uuid::parse_str(t.trim()).ok())
    {
        Some(t) if t == asked && !t.is_nil() => Ok(()),
        _ => Err(LicenceError::Invalid),
    }
}

/// Whether a signed event of `tenant` may be accepted. `static_tenant` is true when the tenant
/// is named in `STRATA_INGEST_API_TOKENS` (no licence; allowed without a lookup). Every other
/// tenant is looked up by [`TenantLicenceChecker`]; without one it is `Unavailable` (fail
/// closed).
pub async fn check_event_tenant(
    tenant: Uuid,
    static_tenant: bool,
    lookup: Option<&TenantLicenceChecker>,
) -> Verdict {
    if static_tenant {
        return Ok(());
    }
    match lookup {
        Some(lookup) => lookup.check(tenant).await,
        None => Err(LicenceError::Unavailable),
    }
}

struct CachedToken {
    token: String,
    expiry: Instant,
}

/// One tenant's cached answer: allowed or refused.
type Verdict = Result<(), LicenceError>;

/// Cached verdict with the instant it was stored.
type Cache = HashMap<Uuid, (Verdict, Instant)>;

/// Client for the licences service's `GET /licenses/active`, with the service-account token
/// cache and the bounded tenant-verdict cache (positive and negative).
pub struct TenantLicenceChecker {
    http: reqwest::Client,
    cfg: TenantLicenceCfg,
    ttl: Duration,
    max: usize,
    token_leeway: Duration,
    cache: Mutex<Cache>,
    token: tokio::sync::Mutex<Option<CachedToken>>,
}

impl TenantLicenceChecker {
    pub fn new(cfg: &TenantLicenceCfg) -> crate::Result<Self> {
        Self::with_options(
            cfg,
            LICENCE_CACHE_TTL,
            LICENCE_CACHE_MAX,
            TOKEN_REFRESH_LEEWAY,
        )
    }

    /// [`Self::new`] with explicit cache TTL (capped at [`LICENCE_CACHE_TTL`]), size and
    /// token refresh leeway.
    fn with_options(
        cfg: &TenantLicenceCfg,
        ttl: Duration,
        max: usize,
        token_leeway: Duration,
    ) -> crate::Result<Self> {
        Ok(Self {
            http: crate::infra::http_client(LOOKUP_TIMEOUT)?,
            cfg: cfg.clone(),
            ttl: ttl.min(LICENCE_CACHE_TTL),
            max: max.max(1),
            token_leeway,
            cache: Mutex::new(HashMap::new()),
            token: tokio::sync::Mutex::new(None),
        })
    }

    /// `Ok(())` when `tenant` holds an active licence for an accepted app, from the cache or
    /// the licences service.
    pub async fn check(&self, tenant: Uuid) -> Verdict {
        if let Some(v) = self.cached(&tenant) {
            return v;
        }
        let v = self.lookup(tenant).await;
        self.store(tenant, v);
        v
    }

    fn cached(&self, tenant: &Uuid) -> Option<Verdict> {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        match cache
            .get(tenant)
            .map(|(v, at)| (*v, at.elapsed() < self.ttl))
        {
            Some((v, true)) => Some(v),
            Some((_, false)) => {
                cache.remove(tenant);
                None
            }
            None => None,
        }
    }

    fn store(&self, tenant: Uuid, v: Verdict) {
        if matches!(v, Err(LicenceError::Unavailable)) {
            return;
        }
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        if cache.len() >= self.max && !cache.contains_key(&tenant) {
            let ttl = self.ttl;
            cache.retain(|_, (_, at)| at.elapsed() < ttl);
            if cache.len() >= self.max {
                cache.clear();
            }
        }
        cache.insert(tenant, (v, Instant::now()));
    }

    #[cfg(test)]
    fn cache_len(&self) -> usize {
        self.cache.lock().unwrap().len()
    }

    /// This service's service-account token, from the cache or the `client_credentials` grant.
    async fn bearer(&self) -> Result<String, LicenceError> {
        let mut guard = self.token.lock().await;
        if let Some(t) = guard.as_ref()
            && Instant::now() + self.token_leeway < t.expiry
        {
            return Ok(t.token.clone());
        }
        let form = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("grant_type", "client_credentials")
            .append_pair("client_id", &self.cfg.client_id)
            .append_pair("client_secret", self.cfg.client_secret.expose())
            .finish();
        let resp = self
            .http
            .post(&self.cfg.token_url)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form)
            .send()
            .await
            .map_err(|e| {
                tracing::warn!(
                    error = %crate::infra::transport_message(e),
                    "licence token request failed"
                );
                LicenceError::Unavailable
            })?;
        let status = resp.status();
        if !status.is_success() {
            tracing::warn!(
                status = status.as_u16(),
                "licence token endpoint answered non-2xx"
            );
            return Err(LicenceError::Unavailable);
        }
        let body: TokenResponse = resp.json().await.map_err(|e| {
            tracing::warn!(
                error = %e.without_url(),
                "licence token answer unreadable"
            );
            LicenceError::Unavailable
        })?;
        if body.access_token.trim().is_empty() {
            tracing::warn!("licence token endpoint returned an empty access_token");
            return Err(LicenceError::Unavailable);
        }
        let lifetime = Duration::from_secs(body.expires_in).min(MAX_TOKEN_LIFETIME);
        *guard = Some(CachedToken {
            token: body.access_token.clone(),
            expiry: Instant::now() + lifetime,
        });
        Ok(body.access_token)
    }

    async fn lookup(&self, tenant: Uuid) -> Verdict {
        let token = self.bearer().await?;
        let tenant_id = tenant.to_string();
        for app_key in &self.cfg.app_keys {
            let mut url = url::Url::parse(&self.cfg.active_url).map_err(|e| {
                tracing::warn!(error = %e, "licence tenant lookup URL is invalid");
                LicenceError::Unavailable
            })?;
            url.query_pairs_mut()
                .append_pair("tenant_id", &tenant_id)
                .append_pair("app_key", app_key);
            let resp = self
                .http
                .get(url)
                .bearer_auth(&token)
                .send()
                .await
                .map_err(|e| {
                    tracing::warn!(
                        error = %crate::infra::transport_message(e),
                        "licence tenant lookup failed"
                    );
                    LicenceError::Unavailable
                })?;
            let status = resp.status();
            if status == reqwest::StatusCode::NOT_FOUND {
                let body = resp.bytes().await.map_err(|e| {
                    tracing::warn!(
                        error = %crate::infra::transport_message(e),
                        "licence tenant lookup 404 unreadable"
                    );
                    LicenceError::Unavailable
                })?;
                if is_no_active_licence(&body) {
                    continue;
                }
                tracing::warn!("licence tenant lookup answered 404 without no_active_license");
                return Err(LicenceError::Unavailable);
            }
            if !status.is_success() {
                tracing::warn!(
                    status = status.as_u16(),
                    "licence tenant lookup answered non-2xx"
                );
                return Err(LicenceError::Unavailable);
            }
            let body: ActiveLicence = resp.json().await.map_err(|e| {
                tracing::warn!(
                    error = %e.without_url(),
                    "licence tenant lookup answer unreadable"
                );
                LicenceError::Unavailable
            })?;
            return judge_answer(&body, tenant, &self.cfg.app_keys);
        }
        Err(LicenceError::Invalid)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::{Query, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use serde_json::{Value, json};

    use super::*;

    const TENANT_A: &str = "0199f0a0-2222-7000-8000-00000000000a";
    const TENANT_B: &str = "0199f0a0-2222-7000-8000-00000000000b";
    const TENANT_C: &str = "0199f0a0-2222-7000-8000-00000000000c";

    fn uuid(s: &str) -> Uuid {
        Uuid::parse_str(s).unwrap()
    }

    fn active_body(tenant: &str, app_key: &str, revoked: bool) -> Value {
        json!({
            "active": true,
            "tenant_id": tenant,
            "license_id": "l1",
            "subject_id": "s1",
            "status": "active",
            "candidate_count": 1,
            "ambiguous": false,
            "app": {"id": "a1", "key": app_key, "name": "Strata Ingest", "revoked": revoked,
                    "audience": "platform"},
        })
    }

    /// Mock licences service: `POST /token` (client credentials) and `GET /licenses/active`.
    struct Mock {
        state: Arc<MockState>,
        cfg: TenantLicenceCfg,
    }

    #[derive(Default)]
    struct MockState {
        token_calls: AtomicUsize,
        active_calls: AtomicUsize,
        token_fail: AtomicBool,
        token_expires_in: AtomicU16,
        refuse_identity: AtomicBool,
        forced_status: AtomicU16,
        forced_body: Mutex<String>,
        licences: Mutex<HashMap<(String, String), Value>>,
        token_forms: Mutex<Vec<String>>,
        active_auth: Mutex<Vec<String>>,
        active_queries: Mutex<Vec<(String, String)>>,
    }

    impl MockState {
        fn licence(&self, tenant: &str, app_key: &str, answer: Value) {
            self.licences
                .lock()
                .unwrap()
                .insert((tenant.to_string(), app_key.to_string()), answer);
        }

        fn active_calls(&self) -> usize {
            self.active_calls.load(Ordering::SeqCst)
        }

        fn token_calls(&self) -> usize {
            self.token_calls.load(Ordering::SeqCst)
        }
    }

    async fn mock() -> Mock {
        let state = Arc::new(MockState::default());
        state.token_expires_in.store(300, Ordering::SeqCst);
        let app = Router::new()
            .route(
                "/token",
                post(|State(s): State<Arc<MockState>>, body: String| async move {
                    s.token_calls.fetch_add(1, Ordering::SeqCst);
                    s.token_forms.lock().unwrap().push(body);
                    if s.token_fail.load(Ordering::SeqCst) {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    let expires_in = s.token_expires_in.load(Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        axum::Json(json!({
                            "access_token": "sa-token",
                            "token_type": "Bearer",
                            "expires_in": expires_in,
                        })),
                    )
                        .into_response()
                }),
            )
            .route(
                "/licenses/active",
                get(
                    |State(s): State<Arc<MockState>>,
                     headers: HeaderMap,
                     Query(q): Query<HashMap<String, String>>| async move {
                        s.active_calls.fetch_add(1, Ordering::SeqCst);
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        s.active_auth.lock().unwrap().push(auth);
                        let tenant = q.get("tenant_id").cloned().unwrap_or_default();
                        let app_key = q.get("app_key").cloned().unwrap_or_default();
                        s.active_queries
                            .lock()
                            .unwrap()
                            .push((tenant.clone(), app_key.clone()));
                        if s.refuse_identity.load(Ordering::SeqCst) {
                            return (
                                StatusCode::FORBIDDEN,
                                axum::Json(json!({"detail": "Internal service role required"})),
                            )
                                .into_response();
                        }
                        let forced = s.forced_status.load(Ordering::SeqCst);
                        if forced != 0 {
                            let body = s.forced_body.lock().unwrap().clone();
                            let status = StatusCode::from_u16(forced).unwrap();
                            return (status, body).into_response();
                        }
                        match s
                            .licences
                            .lock()
                            .unwrap()
                            .get(&(tenant.clone(), app_key.clone()))
                            .cloned()
                        {
                            Some(answer) => (StatusCode::OK, axum::Json(answer)).into_response(),
                            None => (
                                StatusCode::NOT_FOUND,
                                axum::Json(json!({"detail": {
                                    "error": "no_active_license",
                                    "tenant_id": tenant,
                                    "app_key": app_key,
                                }})),
                            )
                                .into_response(),
                        }
                    },
                ),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let cfg = TenantLicenceCfg {
            active_url: format!("http://{addr}/licenses/active"),
            token_url: format!("http://{addr}/token"),
            client_id: "strata-ingest".to_string(),
            client_secret: crate::config::Secret::new("sa-secret"),
            app_keys: vec!["strata-ingest".to_string()],
        };
        Mock { state, cfg }
    }

    fn checker(cfg: &TenantLicenceCfg) -> TenantLicenceChecker {
        TenantLicenceChecker::new(cfg).unwrap()
    }

    #[tokio::test]
    async fn active_licence_allows_and_both_answers_are_cached() {
        let m = mock().await;
        m.state.licence(
            TENANT_A,
            "strata-ingest",
            active_body(TENANT_A, "strata-ingest", false),
        );
        m.state.licence(
            TENANT_B,
            "strata-ingest",
            active_body(TENANT_B, "strata-ingest", false),
        );
        let c = checker(&m.cfg);

        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(m.state.active_calls(), 1);
        assert_eq!(m.state.token_calls(), 1);
        // The token endpoint got a client-credentials form with this service's identity.
        let form = m
            .state
            .token_forms
            .lock()
            .unwrap()
            .first()
            .cloned()
            .unwrap();
        assert!(form.contains("grant_type=client_credentials"), "{form}");
        assert!(form.contains("client_id=strata-ingest"), "{form}");
        assert!(form.contains("client_secret=sa-secret"), "{form}");
        // The lookup carried the token and asked by tenant id and app key.
        assert_eq!(
            m.state.active_auth.lock().unwrap().as_slice(),
            &["Bearer sa-token".to_string()]
        );
        assert_eq!(
            m.state.active_queries.lock().unwrap().as_slice(),
            &[(TENANT_A.to_string(), "strata-ingest".to_string())]
        );

        // Another tenant reuses the cached token, not the verdict.
        assert_eq!(c.check(uuid(TENANT_B)).await, Ok(()));
        assert_eq!(m.state.active_calls(), 2);
        assert_eq!(m.state.token_calls(), 1);

        // No active licence: Invalid, and the negative answer is cached too.
        assert_eq!(c.check(uuid(TENANT_C)).await, Err(LicenceError::Invalid));
        assert_eq!(c.check(uuid(TENANT_C)).await, Err(LicenceError::Invalid));
        assert_eq!(m.state.active_calls(), 3);
    }

    #[tokio::test]
    async fn the_answer_must_be_active_for_this_tenant_and_an_accepted_app() {
        let m = mock().await;
        let c = checker(&m.cfg);

        // inactive
        let mut inactive = active_body(TENANT_A, "strata-ingest", false);
        inactive["active"] = json!(false);
        m.state.licence(TENANT_A, "strata-ingest", inactive);
        assert_eq!(c.check(uuid(TENANT_A)).await, Err(LicenceError::Invalid));

        // revoked app
        m.state.licence(
            TENANT_B,
            "strata-ingest",
            active_body(TENANT_B, "strata-ingest", true),
        );
        assert_eq!(c.check(uuid(TENANT_B)).await, Err(LicenceError::Invalid));

        // active licence of another app key
        m.state.licence(
            TENANT_A,
            "strata-ingest",
            active_body(TENANT_A, "kanban", false),
        );
        // Clear the negative cache entry for TENANT_A by using a fresh checker.
        let c = checker(&m.cfg);
        assert_eq!(
            c.check(uuid(TENANT_A)).await,
            Err(LicenceError::AppNotAllowed)
        );

        // active answer naming another tenant (or no tenant): not this tenant's licence
        let other = "0199f0a0-2222-7000-8000-0000000000ff";
        m.state.licence(
            TENANT_C,
            "strata-ingest",
            active_body(other, "strata-ingest", false),
        );
        assert_eq!(c.check(uuid(TENANT_C)).await, Err(LicenceError::Invalid));

        // no tenant_id at all
        let t = "0199f0a0-2222-7000-8000-0000000000d1";
        let mut none = active_body(t, "strata-ingest", false);
        none["tenant_id"] = json!(null);
        m.state.licence(t, "strata-ingest", none);
        assert_eq!(c.check(uuid(t)).await, Err(LicenceError::Invalid));
    }

    #[tokio::test]
    async fn any_configured_app_key_grants_access() {
        let m = mock().await;
        let mut cfg = m.cfg.clone();
        cfg.app_keys = vec!["strata-ingest".to_string(), "knowledge".to_string()];
        m.state.licence(
            TENANT_A,
            "knowledge",
            active_body(TENANT_A, "knowledge", false),
        );
        let c = checker(&cfg);
        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(m.state.active_calls(), 2);
        let queries = m.state.active_queries.lock().unwrap();
        assert_eq!(queries[0].1, "strata-ingest");
        assert_eq!(queries[1].1, "knowledge");
    }

    #[tokio::test]
    async fn lookup_failures_fail_closed_and_are_not_cached() {
        let m = mock().await;
        let c = checker(&m.cfg);
        let t = uuid(TENANT_A);

        // 500
        m.state.forced_status.store(500, Ordering::SeqCst);
        assert_eq!(c.check(t).await, Err(LicenceError::Unavailable));
        // 200 that is not JSON
        m.state.forced_status.store(200, Ordering::SeqCst);
        *m.state.forced_body.lock().unwrap() = "not json".into();
        assert_eq!(c.check(t).await, Err(LicenceError::Unavailable));
        // 404 that is not the documented no_active_license answer
        m.state.forced_status.store(404, Ordering::SeqCst);
        *m.state.forced_body.lock().unwrap() = "Not Found".into();
        assert_eq!(c.check(t).await, Err(LicenceError::Unavailable));
        // 401/403: our service identity was refused, not a verdict about the tenant
        m.state.forced_status.store(0, Ordering::SeqCst);
        m.state.refuse_identity.store(true, Ordering::SeqCst);
        assert_eq!(c.check(t).await, Err(LicenceError::Unavailable));
        m.state.refuse_identity.store(false, Ordering::SeqCst);

        // Nothing above was cached: a good answer now succeeds.
        m.state.licence(
            TENANT_A,
            "strata-ingest",
            active_body(TENANT_A, "strata-ingest", false),
        );
        assert_eq!(c.check(t).await, Ok(()));

        // Token exchange failure is Unavailable and not cached either.
        let m2 = mock().await;
        m2.state.token_fail.store(true, Ordering::SeqCst);
        let c2 = checker(&m2.cfg);
        assert_eq!(c2.check(t).await, Err(LicenceError::Unavailable));
        m2.state.token_fail.store(false, Ordering::SeqCst);
        m2.state.licence(
            TENANT_A,
            "strata-ingest",
            active_body(TENANT_A, "strata-ingest", false),
        );
        assert_eq!(c2.check(t).await, Ok(()));

        // Unreachable licences service.
        let mut dead = m2.cfg.clone();
        dead.active_url = "http://127.0.0.1:1/licenses/active".into();
        dead.token_url = "http://127.0.0.1:1/token".into();
        let dead = checker(&dead);
        assert_eq!(dead.check(t).await, Err(LicenceError::Unavailable));
    }

    #[tokio::test]
    async fn token_is_cached_until_its_expiry_and_refetched() {
        let m = mock().await;
        m.state.licence(
            TENANT_A,
            "strata-ingest",
            active_body(TENANT_A, "strata-ingest", false),
        );
        // Leeway within the 300 s lifetime: one token for both tenants.
        let c = checker(&m.cfg);
        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(c.check(uuid(TENANT_B)).await, Err(LicenceError::Invalid));
        assert_eq!(m.state.token_calls(), 1);

        // A leeway longer than the lifetime makes every lookup fetch a fresh token.
        let long_leeway = |cfg: &TenantLicenceCfg| {
            TenantLicenceChecker::with_options(
                cfg,
                LICENCE_CACHE_TTL,
                LICENCE_CACHE_MAX,
                Duration::from_secs(3600),
            )
            .unwrap()
        };
        let c = long_leeway(&m.cfg);
        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(c.check(uuid(TENANT_B)).await, Err(LicenceError::Invalid));
        assert_eq!(m.state.token_calls(), 3);

        // A failed refresh fails closed.
        m.state.token_fail.store(true, Ordering::SeqCst);
        let c = long_leeway(&m.cfg);
        assert_eq!(
            c.check(uuid(TENANT_A)).await,
            Err(LicenceError::Unavailable)
        );
    }

    #[tokio::test]
    async fn cache_expires_and_is_bounded() {
        let m = mock().await;
        m.state.licence(
            TENANT_A,
            "strata-ingest",
            active_body(TENANT_A, "strata-ingest", false),
        );
        m.state.licence(
            TENANT_B,
            "strata-ingest",
            active_body(TENANT_B, "strata-ingest", false),
        );
        let c = TenantLicenceChecker::with_options(
            &m.cfg,
            Duration::from_millis(50),
            1,
            TOKEN_REFRESH_LEEWAY,
        )
        .unwrap();

        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(m.state.active_calls(), 1);

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(c.check(uuid(TENANT_A)).await, Ok(()));
        assert_eq!(m.state.active_calls(), 2);

        // Bound: a full cache of 1 never grows past 1, positive or negative.
        assert_eq!(c.check(uuid(TENANT_B)).await, Ok(()));
        assert_eq!(c.cache_len(), 1);
        assert_eq!(c.check(uuid(TENANT_C)).await, Err(LicenceError::Invalid));
        assert_eq!(c.cache_len(), 1);

        // TTL is capped at 60 s whatever is asked for.
        let long = TenantLicenceChecker::with_options(
            &m.cfg,
            Duration::from_secs(3600),
            8,
            TOKEN_REFRESH_LEEWAY,
        )
        .unwrap();
        assert_eq!(long.ttl, LICENCE_CACHE_TTL);
    }

    #[tokio::test]
    async fn static_token_tenants_are_allowed_without_a_lookup() {
        let m = mock().await;
        let c = checker(&m.cfg);
        let t = uuid(TENANT_A);
        // Even with a lookup that would deny the tenant, a static-token tenant passes and
        // nothing is asked of the licences service.
        assert_eq!(check_event_tenant(t, true, Some(&c)).await, Ok(()));
        assert_eq!(m.state.active_calls(), 0);
        assert_eq!(m.state.token_calls(), 0);

        // A static-token tenant also passes when no lookup is configured at all.
        assert_eq!(check_event_tenant(t, true, None).await, Ok(()));

        // A non-static tenant cannot be checked without a lookup: fail closed.
        assert_eq!(
            check_event_tenant(t, false, None).await,
            Err(LicenceError::Unavailable)
        );

        // A non-static tenant is judged by the lookup.
        assert_eq!(
            check_event_tenant(t, false, Some(&c)).await,
            Err(LicenceError::Invalid)
        );
        m.state.licence(
            TENANT_A,
            "strata-ingest",
            active_body(TENANT_A, "strata-ingest", false),
        );
        let c = checker(&m.cfg);
        assert_eq!(check_event_tenant(t, false, Some(&c)).await, Ok(()));
    }
}
