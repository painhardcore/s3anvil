use anyhow::{Context, Result, ensure};
use std::{collections::HashSet, io::Read};

const MAX_ENDPOINTS: usize = 4096;

pub async fn resolve(
    primary: Option<String>,
    peers: Vec<String>,
    resolve_dns: bool,
) -> Result<(Option<String>, Vec<String>)> {
    ensure!(
        primary.is_some() || peers.is_empty(),
        "peer endpoints require a primary endpoint"
    );
    ensure!(
        !resolve_dns || primary.is_some(),
        "DNS expansion requires a primary endpoint"
    );
    let mut resolved = Vec::new();
    for spec in primary.into_iter().chain(peers) {
        if let Some(path) = spec.strip_prefix("file:") {
            let mut list = String::new();
            std::fs::File::open(path)
                .with_context(|| format!("open endpoint file {path}"))?
                .take(1024 * 1024 + 1)
                .read_to_string(&mut list)
                .with_context(|| format!("read endpoint file {path}"))?;
            ensure!(list.len() <= 1024 * 1024, "endpoint file exceeds 1 MiB");
            let before = resolved.len();
            for line in list.lines().map(str::trim).filter(|line| !line.is_empty()) {
                expand(line, &mut resolved).with_context(|| format!("endpoint file {path}"))?;
            }
            ensure!(resolved.len() > before, "endpoint file {path} is empty");
        } else {
            expand(&spec, &mut resolved)?;
        }
    }
    if resolve_dns {
        resolved = addresses(resolved).await?;
    }
    let mut endpoints = resolved.into_iter();
    Ok((endpoints.next(), endpoints.collect()))
}

async fn addresses(specs: Vec<String>) -> Result<Vec<String>> {
    let mut unique = HashSet::new();
    let mut resolved = Vec::new();
    for spec in specs {
        let url = crate::Dataset::validate_endpoint(&spec)?;
        let port = url
            .port_or_known_default()
            .context("missing endpoint port")?;
        if let Some(url::Host::Domain(host)) = url.host() {
            let mut addresses = tokio::net::lookup_host((host, port))
                .await
                .with_context(|| format!("resolve {host}"))?
                .peekable();
            ensure!(addresses.peek().is_some(), "no addresses for {host}");
            for address in addresses {
                let mut endpoint = url.clone();
                endpoint
                    .set_ip_host(address.ip())
                    .map_err(|()| anyhow::anyhow!("invalid endpoint IP address"))?;
                if unique.insert(endpoint.clone()) {
                    resolved.push(endpoint.to_string());
                }
                ensure!(
                    resolved.len() <= MAX_ENDPOINTS,
                    "more than {MAX_ENDPOINTS} endpoints"
                );
            }
        } else if unique.insert(url) {
            resolved.push(spec);
        }
    }
    Ok(resolved)
}

fn expand(spec: &str, output: &mut Vec<String>) -> Result<()> {
    ensure!(spec.len() <= 4096, "endpoint specification exceeds 4 KiB");
    let mut patterns = vec![spec.to_owned()];
    while let Some(pattern) = patterns.pop() {
        let Some(open) = pattern.find('{') else {
            ensure!(
                output.len() < MAX_ENDPOINTS,
                "more than {MAX_ENDPOINTS} endpoints"
            );
            output.push(pattern);
            continue;
        };
        let (prefix, range) = pattern.split_at(open);
        let (range, suffix) = range[1..]
            .split_once('}')
            .context("unclosed endpoint range")?;
        let (first, last) = range
            .split_once("...")
            .context("expected endpoint range {START...END}")?;
        ensure!(
            [first, last].iter().all(|s| !s.is_empty()
                && s.len() <= 20
                && s.bytes().all(|b| b.is_ascii_hexdigit())),
            "expected decimal or hexadecimal endpoint range bounds"
        );
        let radix = if range
            .bytes()
            .any(|b| matches!(b, b'a'..=b'f' | b'A'..=b'F'))
        {
            16
        } else {
            10
        };
        let from = u64::from_str_radix(first, radix)?;
        let to = u64::from_str_radix(last, radix)?;
        let remaining = MAX_ENDPOINTS - output.len() - patterns.len();
        ensure!(
            to.checked_sub(from)
                .is_some_and(|span| span < remaining as u64),
            "descending endpoint range or more than {MAX_ENDPOINTS} endpoints"
        );
        let width = if (first.len() > 1 && first.starts_with('0'))
            || (last.len() > 1 && last.starts_with('0'))
        {
            last.len().max(first.len())
        } else {
            0
        };
        for number in (from..=to).rev() {
            let label = if radix == 16 {
                format!("{number:0width$x}")
            } else {
                format!("{number:0width$}")
            };
            patterns.push(format!("{prefix}{label}{suffix}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_ranges_in_order_with_padding_and_bounds() {
        let mut output = Vec::new();
        expand("http://node{01...02}-{a...b}:9000", &mut output).unwrap();
        assert_eq!(
            output,
            [
                "http://node01-a:9000",
                "http://node01-b:9000",
                "http://node02-a:9000",
                "http://node02-b:9000"
            ]
        );
        assert!(expand("http://node{2...1}", &mut Vec::new()).is_err());
        assert!(expand("http://node{1...100}{1...100}", &mut Vec::new()).is_err());
        assert!(expand("http://node{1...2", &mut Vec::new()).is_err());
    }

    #[tokio::test]
    async fn expands_dns_addresses_without_losing_route() {
        let (primary, peers) = resolve(
            Some("http://localhost:9000/s3".into()),
            vec!["http://localhost:9000/s3".into()],
            true,
        )
        .await
        .unwrap();
        let endpoints: Vec<_> = primary
            .into_iter()
            .chain(peers)
            .map(|url| url::Url::parse(&url).unwrap())
            .collect();
        assert!(!endpoints.is_empty());
        assert!(endpoints.iter().all(|url| url.port() == Some(9000)
            && url.path() == "/s3"
            && matches!(url.host(), Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)))));
        assert_eq!(
            endpoints.iter().collect::<HashSet<_>>().len(),
            endpoints.len()
        );
    }
}
