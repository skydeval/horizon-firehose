//! Where an outbound fetch may go.
//!
//! Two kinds of URL come from outside the operator's control: the PDS
//! endpoint in an account's DID document (the backfill fetches the repo
//! from it) and the host of a `did:web` DID (its document is fetched
//! from it). Whoever controls a tracked account, or in `all` mode with
//! verification any account on the network, chooses those. Left alone,
//! that is a way to make this process issue requests to hosts only it
//! can reach: loopback services, a cloud metadata endpoint, the
//! internal network.
//!
//! By default such a fetch must therefore:
//!
//! - use `https`;
//! - reach only public addresses. Loopback, private (RFC 1918, ULA
//!   `fc00::/7`), link-local, CGNAT `100.64.0.0/10`, unspecified,
//!   multicast, broadcast and reserved addresses are refused. The check
//!   is made on the addresses the name **resolves** to, inside the HTTP
//!   client's own DNS resolver ([`FilteringResolver`]), so the address
//!   that was checked is the address that is connected to and a name
//!   that changes its answer between two lookups gains nothing. An IP
//!   literal never reaches a resolver, so [`check_url`] checks those;
//! - not go through a proxy from the environment: behind a proxy the
//!   name is resolved by the proxy, where nothing here can check it.
//!
//! # Redirects
//!
//! A server may answer with a redirect (some hosts serve `getRepo`
//! from another host this way). At most [`MAX_REDIRECTS`] are followed
//! for one fetch, and every one of them is a new destination that is
//! checked like the first ([`check_redirect`]): it must be `https`, an
//! IP-literal host must be a public address, and a host name goes
//! through the same filtering resolver when the client connects. A
//! redirect that fails the check, or one more than the limit, ends the
//! fetch with an error and nothing is sent to where it pointed. The
//! HTTP client is built to follow none by itself; [`get`] follows them
//! one request at a time, so every hop is an ordinary request under
//! all of the rules above.
//!
//! `repos.allow_private_fetch = true` lifts the scheme, address and
//! proxy restrictions, for local development and test PDSes. Redirects
//! are then followed without those checks; the limit stays.
//!
//! `verify.plc_url` is operator configuration and is not subject to any
//! of this.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};

/// `repos.allow_private_fetch`, as the fetch code sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchPolicy {
    /// No restriction on scheme, address or proxy.
    pub allow_private: bool,
}

impl FetchPolicy {
    /// The default: public `https` targets only.
    pub const PUBLIC_ONLY: Self = Self {
        allow_private: false,
    };
    /// `repos.allow_private_fetch = true`.
    pub const ALLOW_PRIVATE: Self = Self {
        allow_private: true,
    };

    pub fn from_config(cfg: &crate::config::ReposConfig) -> Self {
        Self {
            allow_private: cfg.allow_private_fetch,
        }
    }
}

/// Why a fetch target was refused. The text of every variant starts
/// with [`REFUSED_MARKER`], which [`is_refusal`] also recognises when
/// the error comes back wrapped by the HTTP client.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TargetRefused {
    #[error("fetch target refused: {0:?} is not a URL with a host")]
    InvalidUrl(String),
    #[error("fetch target refused: scheme {0:?} is not https")]
    Scheme(String),
    #[error("fetch target refused: {host} is at {ip}, which is not a public address")]
    Address { host: String, ip: IpAddr },
    #[error("fetch target refused: {0} does not resolve to any address")]
    NoAddress(String),
    #[error("fetch target refused: more than {} redirects", MAX_REDIRECTS)]
    TooManyRedirects,
}

/// What every [`TargetRefused`] message starts with.
pub const REFUSED_MARKER: &str = "fetch target refused";

/// Redirects followed for one fetch, at most.
pub const MAX_REDIRECTS: usize = 3;

fn v4_is_public(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    !(ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_multicast()
        || ip.is_broadcast()
        // CGNAT, 100.64.0.0/10.
        || (o[0] == 100 && (o[1] & 0xC0) == 64)
        // "This network", 0.0.0.0/8.
        || o[0] == 0
        // Reserved, 240.0.0.0/4 (the broadcast address is in it).
        || o[0] >= 240)
}

/// An IPv4 address carried inside an IPv6 one, for the forms that are
/// routed to that IPv4 address: mapped (`::ffff:a.b.c.d`), the
/// deprecated compatible form (`::a.b.c.d`), NAT64 (`64:ff9b::/96`) and
/// 6to4 (`2002::/16`).
fn embedded_v4(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    let s = ip.segments();
    let low = || Ipv4Addr::new((s[6] >> 8) as u8, s[6] as u8, (s[7] >> 8) as u8, s[7] as u8);
    if s[..5] == [0, 0, 0, 0, 0] && (s[5] == 0xFFFF || s[5] == 0) {
        return Some(low());
    }
    if s[0] == 0x64 && s[1] == 0xFF9B && s[2..6] == [0, 0, 0, 0] {
        return Some(low());
    }
    if s[0] == 0x2002 {
        return Some(Ipv4Addr::new(
            (s[1] >> 8) as u8,
            s[1] as u8,
            (s[2] >> 8) as u8,
            s[2] as u8,
        ));
    }
    None
}

/// Whether `ip` is an address on the public internet.
pub fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4_is_public(v4),
        IpAddr::V6(v6) => {
            let first = v6.segments()[0];
            if v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                // Unique local, fc00::/7.
                || (first & 0xFE00) == 0xFC00
                // Link-local, fe80::/10, and the deprecated site-local
                // fec0::/10.
                || (first & 0xFFC0) == 0xFE80
                || (first & 0xFFC0) == 0xFEC0
            {
                return false;
            }
            // `::` and `::1` were handled above; any other address with
            // an IPv4 address inside is judged by that address.
            embedded_v4(v6).is_none_or(v4_is_public)
        }
    }
}

/// Check a URL before it is fetched: it must parse and have a host, and
/// under the default policy it must be `https` and, if its host is an
/// IP literal, that address must be public. A host *name* is checked
/// when the client resolves it ([`FilteringResolver`]).
pub fn check_url(url: &str, policy: FetchPolicy) -> Result<reqwest::Url, TargetRefused> {
    let invalid = || TargetRefused::InvalidUrl(url.chars().take(200).collect());
    let parsed = reqwest::Url::parse(url).map_err(|_| invalid())?;
    let host = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(invalid)?;
    if policy.allow_private {
        return Ok(parsed);
    }
    if parsed.scheme() != "https" {
        return Err(TargetRefused::Scheme(parsed.scheme().to_string()));
    }
    // An IPv6 literal is printed in brackets.
    let literal = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    if let Ok(ip) = literal.parse::<IpAddr>()
        && !is_public(ip)
    {
        return Err(TargetRefused::Address {
            host: host.to_string(),
            ip,
        });
    }
    Ok(parsed)
}

/// Whether a fetch may follow a redirect to `next`, having already
/// followed `followed` redirects. One more than [`MAX_REDIRECTS`] is
/// refused under either policy. Under the default policy `next` must
/// also pass [`check_url`]: `https`, and no IP literal that is not a
/// public address. A literal never reaches the resolver, so this is the
/// only place it can be checked. A host name is checked when the client
/// resolves it.
pub fn check_redirect(
    next: &reqwest::Url,
    followed: usize,
    policy: FetchPolicy,
) -> Result<(), TargetRefused> {
    if followed >= MAX_REDIRECTS {
        return Err(TargetRefused::TooManyRedirects);
    }
    check_url(next.as_str(), policy).map(|_| ())
}

/// Why [`get`] returned no response.
#[derive(Debug, thiserror::Error)]
pub enum GetError {
    /// The target that was asked for may not be fetched from: its name
    /// resolves to an address that is not public.
    #[error("{0}")]
    Refused(String),
    /// A redirect was not followed: its target may not be fetched from
    /// (decided from the URL, or when its name was resolved), it named
    /// no usable location, or it was one redirect too many.
    #[error("redirect not followed: {0}")]
    RedirectRefused(String),
    /// Any other failure of a request.
    #[error(transparent)]
    Request(#[from] reqwest::Error),
}

/// The statuses that redirect a `GET` to the `Location` they name.
fn is_followable(status: reqwest::StatusCode) -> bool {
    matches!(status.as_u16(), 301 | 302 | 303 | 307 | 308)
}

/// `GET url` with a client from [`restrict`], following redirects under
/// `policy`: at most [`MAX_REDIRECTS`], each passed through
/// [`check_redirect`] before anything is sent to it, and each sent as a
/// request of its own, so the client's scheme and address rules apply
/// to it exactly as to the first. `decorate` is applied to every
/// request (headers).
///
/// The caller must have put `url` through [`check_url`]. The response
/// returned is the first that is not a redirect to follow; a `3xx`
/// with no `Location` comes back as it is.
pub async fn get(
    client: &reqwest::Client,
    url: reqwest::Url,
    policy: FetchPolicy,
    decorate: impl Fn(reqwest::RequestBuilder) -> reqwest::RequestBuilder,
) -> Result<reqwest::Response, GetError> {
    let mut current = url;
    let mut followed = 0usize;
    loop {
        let response = match decorate(client.get(current.clone())).send().await {
            Ok(response) => response,
            Err(err) if is_refusal(&err) => {
                let reason = innermost(&err);
                return Err(if followed == 0 {
                    GetError::Refused(reason)
                } else {
                    GetError::RedirectRefused(reason)
                });
            }
            Err(err) => return Err(GetError::Request(err)),
        };
        if !is_followable(response.status()) {
            return Ok(response);
        }
        let Some(location) = response.headers().get(reqwest::header::LOCATION) else {
            return Ok(response);
        };
        let next = location
            .to_str()
            .ok()
            .and_then(|location| current.join(location).ok())
            .ok_or_else(|| GetError::RedirectRefused("the Location is not a URL".to_string()))?;
        check_redirect(&next, followed, policy)
            .map_err(|refused| GetError::RedirectRefused(refused.to_string()))?;
        followed += 1;
        current = next;
    }
}

/// The text of the innermost cause of `err`: a refusal made in the
/// client's resolver is wrapped in the client's connect errors.
fn innermost(err: &(dyn std::error::Error + 'static)) -> String {
    let mut cause = err;
    while let Some(source) = cause.source() {
        cause = source;
    }
    cause.to_string()
}

/// Whether `err`, or anything in its chain of sources, is a
/// [`TargetRefused`]. A refusal made inside the client's resolver comes
/// back wrapped in the client's own connect errors.
pub fn is_refusal(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(err) = current {
        if err.downcast_ref::<TargetRefused>().is_some() || err.to_string().contains(REFUSED_MARKER)
        {
            return true;
        }
        current = err.source();
    }
    false
}

type LookupFuture = Pin<Box<dyn Future<Output = std::io::Result<Vec<IpAddr>>> + Send>>;

/// A name lookup: host name to addresses.
pub type Lookup = Arc<dyn Fn(String) -> LookupFuture + Send + Sync>;

/// The system resolver.
pub fn system_lookup() -> Lookup {
    Arc::new(|host: String| {
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host.as_str(), 0)).await?;
            Ok(addrs.map(|addr| addr.ip()).collect())
        })
    })
}

/// The DNS resolver of a restricted HTTP client. It looks a name up and
/// answers only if **every** address is public; one non-public address
/// refuses the name. The client connects to what this returns, so there
/// is no second lookup that could answer differently.
pub struct FilteringResolver {
    lookup: Lookup,
    /// Tests only: connect here instead of to an address that passed
    /// the check. A test server can only listen on loopback, which the
    /// check refuses.
    #[cfg(test)]
    connect_to: Option<IpAddr>,
}

impl FilteringResolver {
    pub fn new(lookup: Lookup) -> Self {
        Self {
            lookup,
            #[cfg(test)]
            connect_to: None,
        }
    }
}

/// Resolve `host` through `lookup` and refuse it unless every address
/// is public.
pub async fn resolve_public(
    lookup: &Lookup,
    host: &str,
) -> Result<Vec<IpAddr>, Box<dyn std::error::Error + Send + Sync>> {
    let ips = lookup(host.to_string()).await?;
    if ips.is_empty() {
        return Err(Box::new(TargetRefused::NoAddress(host.to_string())));
    }
    if let Some(ip) = ips.iter().find(|ip| !is_public(**ip)) {
        return Err(Box::new(TargetRefused::Address {
            host: host.to_string(),
            ip: *ip,
        }));
    }
    Ok(ips)
}

impl Resolve for FilteringResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let lookup = self.lookup.clone();
        #[cfg(test)]
        let connect_to = self.connect_to;
        Box::pin(async move {
            let ips = resolve_public(&lookup, name.as_str()).await?;
            #[cfg(test)]
            let ips = match connect_to {
                Some(ip) => vec![ip],
                None => ips,
            };
            // The port is filled in by the connector.
            let addrs: Addrs = Box::new(ips.into_iter().map(|ip| SocketAddr::new(ip, 0)));
            Ok(addrs)
        })
    }
}

/// Apply `policy` to an HTTP client that fetches from untrusted
/// targets. The client itself follows no redirect: fetch with [`get`],
/// which follows them one checked request at a time. Under the default
/// policy the client also refuses plain `http`, ignores proxy settings
/// from the environment, and resolves names through a
/// [`FilteringResolver`].
pub fn restrict(builder: reqwest::ClientBuilder, policy: FetchPolicy) -> reqwest::ClientBuilder {
    restrict_with_lookup(builder, policy, system_lookup())
}

/// [`restrict`] with the name lookup given, so tests can decide what a
/// name resolves to.
pub fn restrict_with_lookup(
    builder: reqwest::ClientBuilder,
    policy: FetchPolicy,
    lookup: Lookup,
) -> reqwest::ClientBuilder {
    restrict_with_resolver(builder, policy, FilteringResolver::new(lookup))
}

fn restrict_with_resolver(
    builder: reqwest::ClientBuilder,
    policy: FetchPolicy,
    resolver: FilteringResolver,
) -> reqwest::ClientBuilder {
    let builder = builder.redirect(reqwest::redirect::Policy::none());
    if policy.allow_private {
        return builder;
    }
    builder
        .https_only(true)
        .no_proxy()
        .dns_resolver(Arc::new(resolver))
}

/// The default policy for a test against a local server: names are
/// resolved by `lookup` and checked as always, and the connection then
/// goes to `connect_to`.
#[cfg(test)]
pub(crate) fn restrict_rerouted(
    builder: reqwest::ClientBuilder,
    lookup: Lookup,
    connect_to: IpAddr,
) -> reqwest::ClientBuilder {
    restrict_with_resolver(
        builder,
        FetchPolicy::PUBLIC_ONLY,
        FilteringResolver {
            lookup,
            connect_to: Some(connect_to),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn non_public_addresses_are_recognised_in_both_families() {
        for refused in [
            "127.0.0.1",
            "127.255.255.254",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "100.127.255.255",
            "0.0.0.0",
            "0.1.2.3",
            "224.0.0.1",
            "239.255.255.255",
            "255.255.255.255",
            "240.0.0.1",
            "::1",
            "::",
            "fc00::1",
            "fd12:3456:789a::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            // An IPv4 address inside an IPv6 one is judged as IPv4.
            "::ffff:127.0.0.1",
            "::ffff:10.1.2.3",
            "::ffff:169.254.169.254",
            "::10.0.0.1",
            "64:ff9b::7f00:1",
            "64:ff9b::a00:1",
            "2002:7f00:1::1",
            "2002:c0a8:101::1",
        ] {
            assert!(!is_public(ip(refused)), "{refused} must be refused");
        }
        for public in [
            "1.1.1.1",
            "8.8.8.8",
            "100.63.255.255",
            "100.128.0.1",
            "172.15.255.255",
            "172.32.0.1",
            "169.253.0.1",
            "223.255.255.255",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "2002:808:808::1",
        ] {
            assert!(is_public(ip(public)), "{public} must be allowed");
        }
    }

    #[test]
    fn a_url_must_be_https_and_not_a_non_public_literal() {
        let public = FetchPolicy::PUBLIC_ONLY;
        assert!(check_url("https://pds.example.com", public).is_ok());
        assert!(check_url("https://pds.example.com:8443/base", public).is_ok());
        assert!(check_url("https://8.8.8.8/", public).is_ok());
        assert_eq!(
            check_url("http://pds.example.com", public),
            Err(TargetRefused::Scheme("http".into()))
        );
        assert_eq!(
            check_url("ftp://pds.example.com", public),
            Err(TargetRefused::Scheme("ftp".into()))
        );
        for literal in [
            "https://127.0.0.1/",
            "https://127.0.0.1:2583",
            "https://10.0.0.8",
            "https://169.254.169.254/latest/meta-data",
            "https://[::1]:3000/",
            "https://[fd00::1]/",
            "https://[::ffff:127.0.0.1]/",
            // Other spellings of 127.0.0.1 that a URL parser accepts.
            "https://2130706433/",
            "https://0x7f.0.0.1/",
            "https://127.1/",
        ] {
            assert!(
                matches!(
                    check_url(literal, public),
                    Err(TargetRefused::Address { .. })
                ),
                "{literal} must be refused, got {:?}",
                check_url(literal, public)
            );
        }
        for invalid in ["", "not a url", "https://", "data:text/plain,hi"] {
            assert!(
                matches!(
                    check_url(invalid, public),
                    Err(TargetRefused::InvalidUrl(_) | TargetRefused::Scheme(_))
                ),
                "{invalid:?}"
            );
        }
    }

    #[test]
    fn allow_private_lifts_the_scheme_and_address_checks_but_still_needs_a_host() {
        let private = FetchPolicy::ALLOW_PRIVATE;
        assert!(check_url("http://127.0.0.1:2583", private).is_ok());
        assert!(check_url("http://localhost:2583", private).is_ok());
        assert!(check_url("https://10.0.0.8", private).is_ok());
        assert!(matches!(
            check_url("not a url", private),
            Err(TargetRefused::InvalidUrl(_))
        ));
    }

    #[test]
    fn a_redirect_is_checked_like_a_first_target_and_counted() {
        let url = |s: &str| reqwest::Url::parse(s).unwrap();
        let public = FetchPolicy::PUBLIC_ONLY;
        for followed in 0..MAX_REDIRECTS {
            assert_eq!(
                check_redirect(&url("https://mirror.example.com/x"), followed, public),
                Ok(())
            );
        }
        assert_eq!(
            check_redirect(&url("https://mirror.example.com/x"), MAX_REDIRECTS, public),
            Err(TargetRefused::TooManyRedirects)
        );
        assert_eq!(
            check_redirect(&url("http://mirror.example.com/x"), 0, public),
            Err(TargetRefused::Scheme("http".into()))
        );
        for literal in [
            "https://10.0.0.8/x",
            "https://192.168.1.1/x",
            "https://169.254.169.254/latest/meta-data",
            "https://127.0.0.1:2583/x",
            "https://[::1]/x",
            "https://[::ffff:10.0.0.8]/x",
            "https://2130706433/x",
        ] {
            assert!(
                matches!(
                    check_redirect(&url(literal), 0, public),
                    Err(TargetRefused::Address { .. })
                ),
                "{literal} must be refused"
            );
        }
        // With the restrictions lifted only the count is left.
        let private = FetchPolicy::ALLOW_PRIVATE;
        assert_eq!(
            check_redirect(&url("http://127.0.0.1:2583/x"), 0, private),
            Ok(())
        );
        assert_eq!(
            check_redirect(&url("http://127.0.0.1:2583/x"), MAX_REDIRECTS, private),
            Err(TargetRefused::TooManyRedirects)
        );
        assert!(
            TargetRefused::TooManyRedirects
                .to_string()
                .starts_with(REFUSED_MARKER)
        );
    }

    fn fixed(
        answers: &'static [(&'static str, &'static [&'static str])],
    ) -> (Lookup, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let lookup: Lookup = Arc::new(move |host: String| {
            seen.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                Ok(answers
                    .iter()
                    .find(|(name, _)| *name == host)
                    .map(|(_, ips)| ips.iter().map(|s| s.parse().unwrap()).collect())
                    .unwrap_or_default())
            })
        });
        (lookup, calls)
    }

    #[tokio::test]
    async fn a_name_is_refused_if_any_of_its_addresses_is_not_public() {
        let (lookup, _) = fixed(&[
            ("public.test", &["93.184.216.34", "2606:2800:220:1::1"]),
            ("private.test", &["10.0.0.5"]),
            ("mixed.test", &["93.184.216.34", "192.168.0.9"]),
            ("mapped.test", &["::ffff:127.0.0.1"]),
        ]);
        assert_eq!(
            resolve_public(&lookup, "public.test").await.unwrap().len(),
            2
        );
        for (name, bad) in [
            ("private.test", "10.0.0.5"),
            ("mixed.test", "192.168.0.9"),
            ("mapped.test", "::ffff:127.0.0.1"),
        ] {
            let err = resolve_public(&lookup, name).await.unwrap_err();
            assert_eq!(
                err.downcast_ref::<TargetRefused>(),
                Some(&TargetRefused::Address {
                    host: name.to_string(),
                    ip: ip(bad),
                })
            );
            assert!(is_refusal(err.as_ref()));
        }
        let err = resolve_public(&lookup, "nowhere.test").await.unwrap_err();
        assert!(is_refusal(err.as_ref()));
    }

    /// The restricted client asks the filtering resolver, and the
    /// refusal is recognisable in the error the client returns: no
    /// connection is attempted to the private address.
    #[tokio::test]
    async fn the_restricted_client_refuses_a_name_that_resolves_to_a_private_address() {
        let (lookup, calls) = fixed(&[("internal.test", &["10.1.2.3"])]);
        let client = restrict_with_lookup(
            reqwest::Client::builder().connect_timeout(std::time::Duration::from_secs(2)),
            FetchPolicy::PUBLIC_ONLY,
            lookup,
        )
        .build()
        .unwrap();
        let err = client
            .get("https://internal.test/xrpc/com.atproto.sync.getRepo")
            .send()
            .await
            .unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 1, "the name was looked up");
        assert!(is_refusal(&err), "{err:?}");
        // Plain http is refused by the client itself as well.
        let err = client
            .get("http://internal.test/")
            .send()
            .await
            .unwrap_err();
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "an http URL is refused before any lookup: {err:?}"
        );
    }

    /// The system resolver path: `localhost` is a name, so it reaches
    /// the resolver, and what it resolves to is loopback.
    #[tokio::test]
    async fn localhost_is_refused_through_the_system_resolver() {
        let err = resolve_public(&system_lookup(), "localhost")
            .await
            .unwrap_err();
        assert!(is_refusal(err.as_ref()), "{err}");
    }
}
