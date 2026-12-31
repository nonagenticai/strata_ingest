//! Reading a site behind a login. The caller sends the credential with the run; it is kept sealed
//! while the run lasts and presented only to the origin of the URL it was given for.

use axum::http::{HeaderName, HeaderValue};
use base64::Engine as _;
use serde::Deserialize;
use uuid::Uuid;

use super::Ctx;
use crate::config::Secret;
use crate::db::source_credentials::{self, Stored};
use crate::error::{IngestError, Result, StepError};
use crate::infra::webscraper::SOURCE_AUTH;
use crate::providers::ErrorClass;

/// `auth` of a crawl, sitemap or url request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteAuthIn {
    #[serde(rename = "type")]
    pub kind: String,
}

/// The scheme, host and port of `url`.
pub fn origin(url: &url::Url) -> String {
    url.origin().ascii_serialization()
}

/// Seals `secret` for `job`: `bearer` (a token), `basic` (`user:password`) or `cookie` (the
/// `Cookie` header of a signed-in session). Error messages never hold the secret.
pub fn seal(
    ctx: &Ctx,
    tenant: Uuid,
    job: Uuid,
    url: &url::Url,
    auth: &SiteAuthIn,
    secret: &Secret,
) -> Result<Stored> {
    let bad = |m: &str| IngestError::InvalidInput(m.to_string());
    let (header, value) = match auth.kind.as_str() {
        "bearer" => ("authorization", format!("Bearer {}", secret.expose())),
        "basic" if secret.expose().contains(':') => (
            "authorization",
            format!(
                "Basic {}",
                base64::engine::general_purpose::STANDARD.encode(secret.expose())
            ),
        ),
        "basic" => return Err(bad("a `basic` credential is `user:password`")),
        "cookie" => ("cookie", secret.expose().to_string()),
        _ => return Err(bad("`auth.type` must be bearer, basic or cookie")),
    };
    if HeaderValue::from_str(&value).is_err() {
        return Err(bad("the credential is not a valid HTTP header value"));
    }
    Ok(Stored {
        origin: origin(url),
        header: header.to_string(),
        sealed: ctx
            .providers
            .seal_source(tenant, job, &Secret::new(value))?,
    })
}

/// The header to send with a request for `url` by `job`; `None` when the run has no credential
/// (`auth` unset) or `url` is on another origin.
pub async fn header_for(
    ctx: &Ctx,
    tenant: Uuid,
    job: Uuid,
    auth: Option<&str>,
    url: &str,
) -> std::result::Result<Option<(HeaderName, Secret)>, StepError> {
    if auth.is_none() {
        return Ok(None);
    }
    let (owner, stored) = source_credentials::of_job(&ctx.pool, job)
        .await
        .map_err(|e| step(ErrorClass::Retryable, "internal", e.to_string()))?
        .ok_or_else(|| {
            refused("the run's credential was removed when the run ended; start a new run".into())
        })?;
    if url::Url::parse(url).map(|u| origin(&u)).ok().as_ref() != Some(&stored.origin) {
        return Ok(None);
    }
    let secret = ctx
        .providers
        .open_source(tenant, owner, &stored.sealed)
        .map_err(|e| refused(e.to_string()))?;
    let name =
        HeaderName::from_bytes(stored.header.as_bytes()).map_err(|e| refused(e.to_string()))?;
    Ok(Some((name, secret)))
}

/// A signed-in run that was sent to a login page instead: the credential no longer works. Taking
/// the login form for the page would replace the page's document with it.
pub fn check_not_login(
    auth: Option<&str>,
    asked: &str,
    landed: &str,
) -> std::result::Result<(), StepError> {
    if auth.is_some() && !is_login(asked) && is_login(landed) {
        return Err(refused(format!(
            "{asked} answered with a login page; the credential is no longer accepted"
        )));
    }
    Ok(())
}

fn is_login(url: &str) -> bool {
    const LOGIN: [&str; 8] = [
        "login", "log-in", "signin", "sign-in", "logon", "sso", "oauth", "oauth2",
    ];
    url::Url::parse(url).is_ok_and(|u| has_segment(&u, &LOGIN))
}

/// A link that signs the session out.
pub fn is_logout(url: &url::Url) -> bool {
    const LOGOUT: [&str; 6] = [
        "logout", "log-out", "signout", "sign-out", "logoff", "log-off",
    ];
    has_segment(url, &LOGOUT)
}

/// Whether a path segment of `url`, without its extension, is one of `names`.
fn has_segment(url: &url::Url, names: &[&str]) -> bool {
    url.path_segments().is_some_and(|mut s| {
        s.any(|p| {
            let p = p.to_ascii_lowercase();
            names.contains(&p.split('.').next().unwrap_or(&p))
        })
    })
}

fn refused(message: String) -> StepError {
    step(ErrorClass::InvalidRequest, SOURCE_AUTH, message)
}

fn step(class: ErrorClass, code: &str, message: String) -> StepError {
    StepError {
        class,
        code: code.to_string(),
        message,
        provider: None,
        retry_after_s: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_login_page_in_place_of_the_page_is_refused() {
        let asked = "https://app.example/docs/a";
        for landed in [
            "https://app.example/login?next=/docs/a",
            "https://id.example/oauth2/authorize",
            "https://app.example/account/Login.aspx",
        ] {
            let e = check_not_login(Some("cookie"), asked, landed).unwrap_err();
            assert_eq!(e.code, "source_auth", "{landed}");
            assert!(check_not_login(None, asked, landed).is_ok());
        }
        let help = "https://app.example/docs/login-help";
        assert!(check_not_login(Some("cookie"), asked, help).is_ok());
        let out = |u: &str| is_logout(&url::Url::parse(u).unwrap());
        assert!(out("https://app.example/users/sign-out"));
        assert!(!out("https://app.example/docs/logout-flow"));
        let about = "https://app.example/login";
        assert!(check_not_login(Some("cookie"), about, about).is_ok());
    }
}
