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
use crate::infra::webscraper::{SOURCE_AUTH, Scraped};
use crate::providers::ErrorClass;

/// `auth` of a crawl, sitemap or url request.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteAuthIn {
    #[serde(rename = "type")]
    pub kind: String,
    /// A text every signed-in page contains (a user name, `Sign out`).
    #[serde(default)]
    pub marker: Option<String>,
}

/// Longest marker.
const MAX_MARKER_CHARS: usize = 200;

impl SiteAuthIn {
    /// The marker as pages are searched for it.
    pub fn marker(&self) -> Result<Option<String>> {
        let Some(m) = self.marker.as_deref() else {
            return Ok(None);
        };
        let m = squash(m);
        if m.is_empty() || m.chars().count() > MAX_MARKER_CHARS {
            return Err(IngestError::InvalidInput(format!(
                "`auth.marker` must be 1 to {MAX_MARKER_CHARS} characters"
            )));
        }
        Ok(Some(m))
    }
}

/// `s` with every run of white space as one space.
fn squash(s: &str) -> String {
    s.split_whitespace().collect::<Vec<_>>().join(" ")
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

/// Refuses what a site answered, with status 200, in place of page `asked`: a login page, a
/// maintenance or an error page. Taking it for the page would replace the page's document with it.
/// With a `marker` a page is the page when it contains it. Without one only a short page that names
/// itself so is refused ([`stand_in`]); a login page asked for by its own address is a page.
pub fn check_page(
    auth: Option<&str>,
    marker: Option<&str>,
    asked: &str,
    page: &Scraped,
) -> std::result::Result<(), StepError> {
    check_not_login(auth, asked, &page.final_url)?;
    if let Some(marker) = marker {
        let texts = [
            page.title.as_deref(),
            Some(&page.markdown),
            page.text.as_deref(),
        ];
        if texts
            .into_iter()
            .flatten()
            .any(|t| squash(t).contains(marker))
        {
            return Ok(());
        }
        return Err(refused(format!(
            "{asked} does not contain the marker of signed-in pages"
        )));
    }
    match stand_in(page) {
        Some(StandIn::Login) if !is_login(asked) => {
            Err(refused(format!("{asked} answered with a login page")))
        }
        Some(StandIn::Error) => Err(refused(format!(
            "{asked} answered with a maintenance or error page"
        ))),
        _ => Ok(()),
    }
}

/// What a page is instead of the page asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StandIn {
    Login,
    Error,
}

/// A page with more words has content of its own, whatever its title.
const STAND_IN_MAX_WORDS: usize = 60;
/// Whole titles, or whole parts of one (`Log in | Example`).
const LOGIN_TITLES: [&str; 17] = [
    "login",
    "log in",
    "sign in",
    "signin",
    "log in to continue",
    "sign in to continue",
    "log in to your account",
    "sign in to your account",
    "session expired",
    "your session has expired",
    "inloggen",
    "aanmelden",
    "anmelden",
    "einloggen",
    "connexion",
    "se connecter",
    "iniciar sesión",
];
const ERROR_TITLES: [&str; 32] = [
    "404",
    "error 404",
    "404 not found",
    "not found",
    "page not found",
    "403 forbidden",
    "access denied",
    "500 internal server error",
    "internal server error",
    "502 bad gateway",
    "bad gateway",
    "503 service unavailable",
    "503 service temporarily unavailable",
    "service unavailable",
    "service temporarily unavailable",
    "temporarily unavailable",
    "504 gateway time-out",
    "504 gateway timeout",
    "gateway timeout",
    "just a moment",
    "attention required",
    "under maintenance",
    "site under maintenance",
    "down for maintenance",
    "scheduled maintenance",
    "we are under maintenance",
    "we'll be back soon",
    "we'll be right back",
    "pagina niet gevonden",
    "seite nicht gefunden",
    "page introuvable",
    "wartungsarbeiten",
];

/// Whether a short page calls itself a login page (and has a field to sign in with) or an error
/// page, in its title or its first heading.
fn stand_in(page: &Scraped) -> Option<StandIn> {
    let markdown = &page.markdown;
    let words = markdown
        .split_whitespace()
        .filter(|w| w.contains(char::is_alphanumeric));
    if words.count() > STAND_IN_MAX_WORDS {
        return None;
    }
    let heading = markdown
        .lines()
        .find_map(|l| l.trim_start().strip_prefix('#'));
    let titles = || page.title.as_deref().into_iter().chain(heading);
    // `Help: Sign in` is about signing in; `Error: Page not found` is an error.
    let error = |t: &str| t.split(':').any(|part| is_named(part, &ERROR_TITLES));
    if titles().any(error) {
        Some(StandIn::Error)
    } else if page.login_field && titles().any(|t| is_named(t, &LOGIN_TITLES)) {
        Some(StandIn::Login)
    } else {
        None
    }
}

/// Whether `title`, or a part of it between separators, is one of `names`.
fn is_named(title: &str, names: &[&str]) -> bool {
    let title = squash(&title.to_lowercase().replace('’', "'"));
    title
        .split(['|', '·', '–', '—'])
        .flat_map(|part| part.split(" - "))
        .map(|part| part.trim_matches(|c: char| !c.is_alphanumeric()))
        .any(|part| names.contains(&part))
}

/// A signed-in run that was sent to a login page instead: the credential no longer works. Taking
/// the login form for the page would replace the page's document with it.
fn check_not_login(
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

    const ASKED: &str = "https://app.example/docs/a";
    const FORM: &str = "# Welcome back\n\nE-mail\n\nPassword\n\n[Forgot password?](/reset)";

    fn page(title: &str, markdown: &str) -> Scraped {
        Scraped {
            final_url: ASKED.into(),
            title: Some(title.into()),
            markdown: markdown.into(),
            text: None,
            login_field: false,
            links: vec![],
            images: vec![],
        }
    }

    fn check(asked: &str, marker: Option<&str>, p: &Scraped) -> Option<String> {
        check_page(None, marker, asked, p).err().map(|e| e.code)
    }

    fn form(title: &str, markdown: &str) -> Scraped {
        Scraped {
            login_field: true,
            ..page(title, markdown)
        }
    }

    #[test]
    fn a_page_that_calls_itself_a_login_or_error_page_is_refused() {
        for (title, markdown) in [
            ("Log in | Example", FORM),
            ("Example - Sign in", FORM),
            ("Example", "# Inloggen\n\nWachtwoord"),
        ] {
            let got = check(ASKED, None, &form(title, markdown));
            assert_eq!(got.as_deref(), Some("source_auth"), "{title}");
        }
        for (title, markdown) in [
            ("Error: Page not found", "Oops"),
            ("Page not found", "# Oops\n\nThis page does not exist."),
            ("503 Service Temporarily Unavailable", "nginx"),
            (
                "Example",
                "# We’ll be back soon!\n\nWe are updating the site.",
            ),
            ("Just a moment...", "Checking your browser."),
        ] {
            let got = check(ASKED, None, &page(title, markdown));
            assert_eq!(got.as_deref(), Some("source_auth"), "{title}");
        }
    }

    #[test]
    fn a_page_about_logging_in_or_maintenance_is_a_page() {
        let long = format!("# Log in\n\n{}password", "Open the app first. ".repeat(20));
        for (title, markdown) in [
            ("Help: Sign in", "Enter your e-mail and your password."),
            ("Sign in | Help", "Enter your e-mail and your password."),
            ("How to log in", "Enter your e-mail and your password."),
            ("Log in", "Use the button at the top right."),
            ("Opening hours", "Log in with your password to book."),
            ("Maintenance", "Clean the filter every month."),
            ("Error 404 explained", "The page was not found."),
            ("Log in", long.as_str()),
        ] {
            assert_eq!(check(ASKED, None, &page(title, markdown)), None, "{title}");
        }
        // An article on a site that shows a login field on every page.
        for (title, markdown) in [
            ("Help: Sign in", "Enter your password."),
            ("Log in", long.as_str()),
            ("Opening hours", "Log in with your password to book."),
        ] {
            assert_eq!(check(ASKED, None, &form(title, markdown)), None, "{title}");
        }
        // The site's own login page, asked for by its address.
        let own = "https://app.example/login";
        assert_eq!(check(own, None, &form("Log in", FORM)), None);
    }

    #[test]
    fn a_marker_decides_wherever_the_page_shows_it() {
        let marker = Some("Signed in as Kim");
        let mut p = page("Docs", "The text.");
        assert_eq!(check(ASKED, marker, &p).as_deref(), Some("source_auth"));
        p.text = Some("Docs Signed in\n as Kim The text.".into());
        assert_eq!(check(ASKED, marker, &p), None);
        let auth = |marker: &str| SiteAuthIn {
            kind: "cookie".into(),
            marker: Some(marker.into()),
        };
        assert_eq!(auth(" Sign \n out ").marker().unwrap().unwrap(), "Sign out");
        assert!(auth(" ").marker().is_err());
        assert!(auth(&"x".repeat(201)).marker().is_err());
    }
}
