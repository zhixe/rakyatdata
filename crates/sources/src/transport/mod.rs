//! Pure, fail-closed URL and resolved-address policy for future transports.
//!
//! This module performs no network I/O, DNS lookups, TLS, retries, rate
//! limiting, or streaming. A future client must validate its initial URL,
//! every redirect, and every DNS answer with these types before connecting.

use std::{
    collections::BTreeSet,
    fmt,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
};

use url::{Host, Url};

/// Default maximum accepted URL length in bytes.
pub const DEFAULT_MAX_URL_BYTES: usize = 2_048;
/// Default maximum number of addresses accepted from one resolution.
pub const DEFAULT_MAX_RESOLVED_ADDRESSES: usize = 16;
/// Default maximum number of redirects after the initial URL.
pub const DEFAULT_MAX_REDIRECT_HOPS: usize = 3;
/// Hard cap on explicit allowlist entries and redirect-chain URLs.
pub const MAX_POLICY_ENTRIES: usize = 64;

/// A sanitized reason why policy validation failed.
///
/// The variants and their [`fmt::Display`] messages intentionally never embed
/// an input URL, a Location header, a hostname, or query data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PolicyError {
    /// An allowlist entry was structurally unsafe or incomplete.
    InvalidAllowlistEntry,
    /// The URL could not be parsed as an absolute URL.
    MalformedUrl,
    /// A URL or redirect Location exceeded its configured byte limit.
    UrlTooLong,
    /// The URL was not HTTPS.
    Scheme,
    /// The URL contained userinfo.
    UserInfo,
    /// The URL contained a fragment.
    Fragment,
    /// The URL contained a control character, backslash, or encoded dot path segment.
    UnsafePath,
    /// The URL host was not an exact approved host.
    Host,
    /// The URL port was not approved for its host.
    Port,
    /// The URL path was outside its approved prefix.
    PathPrefix,
    /// DNS returned no addresses or too many addresses.
    Resolution,
    /// At least one resolved address was not permitted.
    Address,
    /// Redirect count exceeded the configured limit.
    RedirectLimit,
    /// A redirect repeated a URL already visited in this chain.
    RedirectLoop,
}

impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidAllowlistEntry => "invalid transport allowlist entry",
            Self::MalformedUrl => "malformed transport URL",
            Self::UrlTooLong => "transport URL exceeds the configured length limit",
            Self::Scheme => "transport URL must use HTTPS",
            Self::UserInfo => "transport URL must not contain userinfo",
            Self::Fragment => "transport URL must not contain a fragment",
            Self::UnsafePath => "transport URL contains an unsafe path",
            Self::Host => "transport URL host is not allowlisted",
            Self::Port => "transport URL port is not allowlisted",
            Self::PathPrefix => "transport URL path is outside the allowlisted prefix",
            Self::Resolution => "resolved address set is invalid",
            Self::Address => "resolved address is not permitted",
            Self::RedirectLimit => "redirect limit exceeded",
            Self::RedirectLoop => "redirect loop detected",
        };
        f.write_str(message)
    }
}

impl std::error::Error for PolicyError {}

/// A single explicit HTTPS source entry before it is validated into an allowlist.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AllowlistEntry {
    host: String,
    ports: BTreeSet<u16>,
    path_prefix: Option<String>,
    approve_ip_literal: bool,
}

impl AllowlistEntry {
    /// Make an entry for one DNS host, defaulting to port 443 and no path restriction.
    pub fn https(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            ports: BTreeSet::new(),
            path_prefix: None,
            approve_ip_literal: false,
        }
    }

    /// Replace the allowed ports. An empty set retains the documented default of 443.
    #[must_use]
    pub fn with_ports(mut self, ports: impl IntoIterator<Item = u16>) -> Self {
        self.ports = ports.into_iter().collect();
        self
    }

    /// Restrict URLs to this absolute path prefix.
    #[must_use]
    pub fn with_path_prefix(mut self, path_prefix: impl Into<String>) -> Self {
        self.path_prefix = Some(path_prefix.into());
        self
    }

    /// Explicitly permit this IP-literal host for a controlled fixture.
    ///
    /// This approval is deliberately per entry; it does not approve arbitrary
    /// IP literals and it does not bypass resolved-address validation.
    #[must_use]
    pub fn approve_ip_literal(mut self) -> Self {
        self.approve_ip_literal = true;
        self
    }
}

/// A normalized, exact-match HTTPS source allowlist.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SourceAllowlist {
    entries: Vec<NormalizedEntry>,
    max_url_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct NormalizedEntry {
    host: String,
    ports: BTreeSet<u16>,
    path_prefix: Option<String>,
}

impl SourceAllowlist {
    /// Validate explicit entries with the default 2048-byte URL limit.
    pub fn new(entries: impl IntoIterator<Item = AllowlistEntry>) -> Result<Self, PolicyError> {
        Self::with_max_url_bytes(entries, DEFAULT_MAX_URL_BYTES)
    }

    /// Validate explicit entries with a caller-selected nonzero URL limit.
    pub fn with_max_url_bytes(
        entries: impl IntoIterator<Item = AllowlistEntry>,
        max_url_bytes: usize,
    ) -> Result<Self, PolicyError> {
        if max_url_bytes == 0 {
            return Err(PolicyError::InvalidAllowlistEntry);
        }
        let mut normalized = Vec::new();
        for entry in entries {
            if normalized.len() == MAX_POLICY_ENTRIES {
                return Err(PolicyError::InvalidAllowlistEntry);
            }
            let host = normalize_entry_host(&entry.host)?;
            if host.parse::<IpAddr>().is_ok() && !entry.approve_ip_literal {
                return Err(PolicyError::InvalidAllowlistEntry);
            }
            let path_prefix = match entry.path_prefix {
                Some(prefix) => Some(normalize_prefix(&prefix)?),
                None => None,
            };
            let ports = if entry.ports.is_empty() {
                BTreeSet::from([443])
            } else {
                entry.ports
            };
            if ports.contains(&0) {
                return Err(PolicyError::InvalidAllowlistEntry);
            }
            normalized.push(NormalizedEntry {
                host,
                ports,
                path_prefix,
            });
        }
        if normalized.is_empty() {
            return Err(PolicyError::InvalidAllowlistEntry);
        }
        Ok(Self {
            entries: normalized,
            max_url_bytes,
        })
    }
}

/// An approved URL whose redirects can be validated against its original allowlist.
#[derive(Clone, Debug)]
pub struct ValidatedUrl {
    url: Url,
    allowlist: SourceAllowlist,
    visited: Vec<String>,
}

impl ValidatedUrl {
    /// Return the canonical URL form accepted by this policy.
    #[must_use]
    pub fn as_url(&self) -> &Url {
        &self.url
    }

    /// Return the canonical URL string accepted by this policy.
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.url.as_str()
    }
}

/// Validate an initial absolute URL against an exact HTTPS source allowlist.
pub fn validate_url(allowlist: &SourceAllowlist, input: &str) -> Result<ValidatedUrl, PolicyError> {
    let url = validate_parsed_url(allowlist, input)?;
    let canonical = url.as_str().to_owned();
    Ok(ValidatedUrl {
        url,
        allowlist: allowlist.clone(),
        visited: vec![canonical],
    })
}

fn validate_parsed_url(allowlist: &SourceAllowlist, input: &str) -> Result<Url, PolicyError> {
    if input.len() > allowlist.max_url_bytes {
        return Err(PolicyError::UrlTooLong);
    }
    if input
        .bytes()
        .any(|byte| byte.is_ascii_control() || byte == b'\\')
        || has_encoded_dot_segment(input)
    {
        return Err(PolicyError::UnsafePath);
    }
    let url = Url::parse(input).map_err(|_| PolicyError::MalformedUrl)?;
    if url.scheme() != "https" {
        return Err(PolicyError::Scheme);
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(PolicyError::UserInfo);
    }
    if url.fragment().is_some() {
        return Err(PolicyError::Fragment);
    }
    let host = normalized_url_host(&url)?;
    let port = url.port_or_known_default().ok_or(PolicyError::Port)?;
    let entry = allowlist
        .entries
        .iter()
        .find(|entry| entry.host == host && entry.ports.contains(&port))
        .ok_or_else(|| {
            if allowlist.entries.iter().any(|entry| entry.host == host) {
                PolicyError::Port
            } else {
                PolicyError::Host
            }
        })?;
    if let Some(prefix) = &entry.path_prefix {
        let path = url.path();
        if prefix != "/"
            && path != prefix
            && !path
                .strip_prefix(prefix)
                .is_some_and(|suffix| suffix.starts_with('/'))
        {
            return Err(PolicyError::PathPrefix);
        }
    }
    Ok(url)
}

fn normalize_entry_host(host: &str) -> Result<String, PolicyError> {
    if host.is_empty()
        || !host.is_ascii()
        || host != host.to_ascii_lowercase()
        || host.ends_with('.')
        || host.contains(['*', '@', '/', '?', '#'])
        || host
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b'\\')
    {
        return Err(PolicyError::InvalidAllowlistEntry);
    }
    let parsed =
        Url::parse(&format!("https://{host}/")).map_err(|_| PolicyError::InvalidAllowlistEntry)?;
    let normalized =
        normalized_url_host(&parsed).map_err(|_| PolicyError::InvalidAllowlistEntry)?;
    if normalized != host.trim_matches(['[', ']']) {
        return Err(PolicyError::InvalidAllowlistEntry);
    }
    Ok(normalized)
}

fn normalized_url_host(url: &Url) -> Result<String, PolicyError> {
    match url.host().ok_or(PolicyError::Host)? {
        Host::Domain(host) => Ok(host.trim_end_matches('.').to_ascii_lowercase()),
        Host::Ipv4(address) => Ok(address.to_string()),
        Host::Ipv6(address) => Ok(address.to_string()),
    }
}

fn normalize_prefix(prefix: &str) -> Result<String, PolicyError> {
    if !prefix.starts_with('/')
        || prefix
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b'\\')
        || has_encoded_dot_segment(prefix)
    {
        return Err(PolicyError::InvalidAllowlistEntry);
    }
    let url = Url::parse(&format!("https://prefix.invalid{prefix}"))
        .map_err(|_| PolicyError::InvalidAllowlistEntry)?;
    if url.query().is_some() || url.fragment().is_some() {
        return Err(PolicyError::InvalidAllowlistEntry);
    }
    let normalized = url.path().trim_end_matches('/');
    if normalized.is_empty() {
        Ok("/".to_owned())
    } else {
        Ok(normalized.to_owned())
    }
}

fn has_encoded_dot_segment(value: &str) -> bool {
    value.split('/').any(encoded_dot_segment)
}

fn encoded_dot_segment(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    let mut index = 0;
    let mut dots = 0;
    let mut encoded = false;
    while index < bytes.len() && dots < 3 {
        if bytes[index] == b'.' {
            index += 1;
        } else if index + 2 < bytes.len()
            && bytes[index] == b'%'
            && bytes[index + 1] == b'2'
            && matches!(bytes[index + 2], b'e' | b'E')
        {
            index += 3;
            encoded = true;
        } else {
            return false;
        }
        dots += 1;
    }
    index == bytes.len() && encoded && (dots == 1 || dots == 2)
}

/// Explicit CIDR approval for a controlled fixture address range.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AddressApproval {
    network: IpAddr,
    prefix_len: u8,
}

impl AddressApproval {
    /// Create an approval after checking the prefix length for its address family.
    pub fn new(network: IpAddr, prefix_len: u8) -> Result<Self, PolicyError> {
        if prefix_len > if network.is_ipv4() { 32 } else { 128 } {
            return Err(PolicyError::InvalidAllowlistEntry);
        }
        Ok(Self {
            network,
            prefix_len,
        })
    }

    fn contains(self, address: IpAddr) -> bool {
        match (self.network, address) {
            (IpAddr::V4(network), IpAddr::V4(address)) => {
                v4_prefix(network, address, self.prefix_len)
            }
            (IpAddr::V6(network), IpAddr::V6(address)) => {
                v6_prefix(network, address, self.prefix_len)
            }
            _ => false,
        }
    }
}

/// Fixture-only CIDR approvals. The default is empty and permits no exceptions.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct AddressApprovals {
    entries: Vec<AddressApproval>,
}

impl AddressApprovals {
    /// Create a bounded explicit approval list.
    pub fn new(entries: impl IntoIterator<Item = AddressApproval>) -> Result<Self, PolicyError> {
        let entries: Vec<_> = entries.into_iter().collect();
        if entries.len() > DEFAULT_MAX_RESOLVED_ADDRESSES {
            return Err(PolicyError::InvalidAllowlistEntry);
        }
        Ok(Self { entries })
    }
}

/// Return whether one resolved address is public or explicitly fixture-approved.
#[must_use]
pub fn is_permitted_address(address: IpAddr, approvals: &AddressApprovals) -> bool {
    if approvals
        .entries
        .iter()
        .copied()
        .any(|approval| approval.contains(address))
    {
        return true;
    }
    match address {
        IpAddr::V4(address) => permitted_v4(address),
        IpAddr::V6(address) => permitted_v6(address),
    }
}

/// Reject empty, oversized, or mixed safe/unsafe DNS answer sets.
pub fn check_resolved(
    addresses: &[IpAddr],
    approvals: &AddressApprovals,
) -> Result<(), PolicyError> {
    if addresses.is_empty() || addresses.len() > DEFAULT_MAX_RESOLVED_ADDRESSES {
        return Err(PolicyError::Resolution);
    }
    if addresses
        .iter()
        .copied()
        .all(|address| is_permitted_address(address, approvals))
    {
        Ok(())
    } else {
        Err(PolicyError::Address)
    }
}

fn permitted_v4(address: Ipv4Addr) -> bool {
    let [a, b, c, d] = address.octets();
    !((a == 0)
        || a == 10
        || (a == 100 && (64..=127).contains(&b))
        || a == 127
        || (a == 169 && b == 254)
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 168)
        // IANA IPv4 Special-Purpose Address Registry: IETF Protocol Assignments.
        || (a == 192 && b == 0 && c == 0)
        || (a == 192 && b == 0 && c == 2)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || (224..=239).contains(&a)
        || a >= 240
        || (a == 255 && b == 255 && c == 255 && d == 255))
}

fn permitted_v6(address: Ipv6Addr) -> bool {
    if address.is_unspecified() || address.is_loopback() || address.is_multicast() {
        return false;
    }
    let segments = address.segments();
    // IANA IPv6 Special-Purpose Address Registry: Teredo, Discard-Only,
    // Documentation, Local-Use NAT64, and Segment Routing (SRv6) SIDs.
    if (segments[0] & 0xfe00) == 0xfc00
        || (segments[0] & 0xffc0) == 0xfe80
        || (segments[0] == 0x2001 && (segments[1] & 0xfe00) == 0)
        || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        || (segments[..4] == [0x0100, 0, 0, 0])
        || (segments[0] & 0xfff0) == 0x3ff0
        || (segments[..3] == [0x0064, 0xff9b, 0x0001])
        || segments[0] == 0x5f00
    {
        return false;
    }
    if segments[..6].iter().all(|segment| *segment == 0) {
        return permitted_v4(Ipv4Addr::from(
            u32::from(segments[6]) << 16 | u32::from(segments[7]),
        ));
    }
    if segments[..5].iter().all(|segment| *segment == 0) && segments[5] == 0xffff {
        return permitted_v4(Ipv4Addr::from(
            u32::from(segments[6]) << 16 | u32::from(segments[7]),
        ));
    }
    if segments[..6] == [0x0064, 0xff9b, 0, 0, 0, 0] {
        return permitted_v4(Ipv4Addr::from(
            u32::from(segments[6]) << 16 | u32::from(segments[7]),
        ));
    }
    if segments[0] == 0x2002 {
        return permitted_v4(Ipv4Addr::from(
            u32::from(segments[1]) << 16 | u32::from(segments[2]),
        ));
    }
    true
}

fn v4_prefix(network: Ipv4Addr, address: Ipv4Addr, prefix: u8) -> bool {
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - u32::from(prefix))
    };
    (u32::from(network) & mask) == (u32::from(address) & mask)
}

fn v6_prefix(network: Ipv6Addr, address: Ipv6Addr, prefix: u8) -> bool {
    let whole = usize::from(prefix / 16);
    let remainder = prefix % 16;
    let network = network.segments();
    let address = address.segments();
    network[..whole] == address[..whole]
        && (remainder == 0
            || ((network[whole] >> (16 - remainder)) == (address[whole] >> (16 - remainder))))
}

/// Redirect bound applied after an initial validated URL.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RedirectPolicy {
    /// Maximum redirects after the initial URL.
    pub max_hops: usize,
}

impl Default for RedirectPolicy {
    fn default() -> Self {
        Self {
            max_hops: DEFAULT_MAX_REDIRECT_HOPS,
        }
    }
}

impl RedirectPolicy {
    /// Resolve and validate the next Location against the base URL's allowlist.
    ///
    /// The redirect count is derived from the validated chain, so callers
    /// cannot reset it between hops.
    pub fn next_hop(
        &self,
        base: &ValidatedUrl,
        location: &str,
    ) -> Result<ValidatedUrl, PolicyError> {
        let hops_so_far = base.visited.len() - 1;
        if hops_so_far >= self.max_hops {
            return Err(PolicyError::RedirectLimit);
        }
        if location.len() > base.allowlist.max_url_bytes {
            return Err(PolicyError::UrlTooLong);
        }
        if location
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b'\\')
            || has_encoded_dot_segment(location)
        {
            return Err(PolicyError::UnsafePath);
        }
        let joined = base
            .url
            .join(location)
            .map_err(|_| PolicyError::MalformedUrl)?;
        let url = validate_parsed_url(&base.allowlist, joined.as_str())?;
        let canonical = url.as_str().to_owned();
        if base.visited.iter().any(|visited| visited == &canonical) {
            return Err(PolicyError::RedirectLoop);
        }
        let mut visited = base.visited.clone();
        if visited.len() == MAX_POLICY_ENTRIES {
            return Err(PolicyError::RedirectLimit);
        }
        visited.push(canonical);
        Ok(ValidatedUrl {
            url,
            allowlist: base.allowlist.clone(),
            visited,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list() -> SourceAllowlist {
        SourceAllowlist::new([
            AllowlistEntry::https("source.example.test").with_path_prefix("/data")
        ])
        .unwrap()
    }
    fn v4(value: [u8; 4]) -> IpAddr {
        IpAddr::V4(Ipv4Addr::from(value))
    }
    fn v6(value: &str) -> IpAddr {
        value.parse().unwrap()
    }

    #[test]
    fn allowlist_construction_rejects_unsafe_entries() {
        for entry in [
            AllowlistEntry::https(""),
            AllowlistEntry::https("*.example.test"),
            AllowlistEntry::https("user@example.test"),
            AllowlistEntry::https("127.0.0.1"),
        ] {
            assert_eq!(
                SourceAllowlist::new([entry]),
                Err(PolicyError::InvalidAllowlistEntry)
            );
        }
        assert!(
            SourceAllowlist::new([AllowlistEntry::https("127.0.0.1").approve_ip_literal()]).is_ok()
        );
        assert!(
            SourceAllowlist::new([AllowlistEntry::https("[::1]").approve_ip_literal()]).is_ok()
        );
        assert_eq!(
            SourceAllowlist::new([AllowlistEntry::https("SOURCE.example.test")]),
            Err(PolicyError::InvalidAllowlistEntry)
        );
        assert_eq!(
            SourceAllowlist::new([]),
            Err(PolicyError::InvalidAllowlistEntry)
        );
    }

    #[test]
    fn url_table_and_redacted_errors() {
        let cases = [
            ("https://SOURCE.example.test/data/file", true),
            ("https://source.example.test./data/file", true),
            ("https://xn--bcher-kva.example.test/data", false),
            ("https://user@source.example.test/data", false),
            ("https://source.example.test/data#x", false),
            ("https://source.example.test:444/data", false),
            ("https://source.example.test/other", false),
            ("https://source.example.test/data/%2e%2e/other", false),
            ("https://source.example.test/data/%2e./other", false),
            ("https://source.example.test/data\\file", false),
            ("http://source.example.test/data", false),
            ("https://127.0.0.1/data", false),
        ];
        for (input, accepted) in cases {
            assert_eq!(validate_url(&list(), input).is_ok(), accepted, "{input}");
        }
        let idna =
            SourceAllowlist::new([AllowlistEntry::https("xn--bcher-kva.example.test")]).unwrap();
        assert!(validate_url(&idna, "https://b\u{00fc}cher.example.test/").is_ok());
        let input = format!(
            "https://source.example.test/data?secret={}",
            "x".repeat(2_100)
        );
        let error = validate_url(&list(), &input).unwrap_err();
        assert_eq!(error, PolicyError::UrlTooLong);
        assert!(!error.to_string().contains("secret"));
        assert!(!error.to_string().contains(&input));
    }

    #[test]
    fn path_prefix_root_permits_all_paths_and_other_prefixes_keep_boundaries() {
        let root = SourceAllowlist::new([
            AllowlistEntry::https("source.example.test").with_path_prefix("/")
        ])
        .unwrap();
        for path in ["/", "/data", "/database", "/nested/file"] {
            assert!(validate_url(&root, &format!("https://source.example.test{path}")).is_ok());
        }
        assert!(validate_url(&list(), "https://source.example.test/data/file").is_ok());
        assert!(matches!(
            validate_url(&list(), "https://source.example.test/database"),
            Err(PolicyError::PathPrefix)
        ));
    }

    #[test]
    fn address_policy_covers_private_and_special_ranges() {
        let rejected = [
            v4([127, 0, 0, 1]),
            v4([0, 0, 0, 0]),
            v4([10, 0, 0, 1]),
            v4([172, 16, 0, 1]),
            v4([192, 168, 0, 1]),
            v4([192, 0, 0, 1]),
            v4([169, 254, 0, 1]),
            v4([100, 64, 0, 1]),
            v4([224, 0, 0, 1]),
            v4([255, 255, 255, 255]),
            v4([192, 0, 2, 1]),
            v4([198, 18, 0, 1]),
            v4([240, 0, 0, 1]),
            v6("::1"),
            v6("::"),
            v6("fe80::1"),
            v6("fc00::1"),
            v6("ff00::1"),
            v6("2001:db8::1"),
            v6("2001::1"),
            v6("100::"),
            v6("3fff::1"),
            v6("64:ff9b:1::1"),
            v6("5f00::1"),
            v6("::ffff:10.0.0.1"),
            v6("::ffff:192.0.0.1"),
            v6("::10.0.0.1"),
            v6("::192.0.0.1"),
            v6("64:ff9b::c0a8:1"),
            v6("64:ff9b::c000:1"),
            v6("2002:0a00:1::"),
            v6("2002:c000:1::"),
        ];
        for address in rejected {
            assert!(
                !is_permitted_address(address, &AddressApprovals::default()),
                "{address}"
            );
        }
        for address in [v4([8, 8, 8, 8]), v6("2001:4860:4860::8888")] {
            assert!(is_permitted_address(address, &AddressApprovals::default()));
        }
    }

    #[test]
    fn fixture_approval_and_resolution_are_all_or_nothing() {
        let approvals =
            AddressApprovals::new([AddressApproval::new(v4([192, 0, 2, 0]), 24).unwrap()]).unwrap();
        assert!(is_permitted_address(v4([192, 0, 2, 7]), &approvals));
        assert!(!is_permitted_address(v4([198, 51, 100, 7]), &approvals));
        assert_eq!(
            check_resolved(&[], &approvals),
            Err(PolicyError::Resolution)
        );
        assert_eq!(
            check_resolved(&[v4([8, 8, 8, 8]), v4([10, 0, 0, 1])], &approvals),
            Err(PolicyError::Address)
        );
        assert!(check_resolved(&[v4([8, 8, 8, 8]), v4([192, 0, 2, 7])], &approvals).is_ok());
    }

    #[test]
    fn redirects_are_revalidated_and_bounded() {
        let start = validate_url(&list(), "https://source.example.test/data/a").unwrap();
        let policy = RedirectPolicy { max_hops: 2 };
        let next = policy.next_hop(&start, "child").unwrap();
        assert_eq!(next.as_str(), "https://source.example.test/data/child");
        assert!(
            policy
                .next_hop(&start, "https://other.example.test/data/a")
                .is_err()
        );
        assert!(matches!(
            policy.next_hop(&start, "http://source.example.test/data/a"),
            Err(PolicyError::Scheme)
        ));
        assert!(matches!(
            policy.next_hop(&next, "a"),
            Err(PolicyError::RedirectLoop)
        ));
        let second = policy.next_hop(&next, "grandchild").unwrap();
        assert!(matches!(
            policy.next_hop(&second, "great-grandchild"),
            Err(PolicyError::RedirectLimit)
        ));
    }
}
