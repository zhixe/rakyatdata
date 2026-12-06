//! Disposable Reqwest compatibility probe, not a product transport.
use reqwest::{Certificate, Client, Response};
use std::{error::Error, io, net::SocketAddr, time::Duration};

fn client(
    host: &str,
    peer: SocketAddr,
    root: Certificate,
) -> Result<Client, reqwest::Error> {
    Client::builder()
        .https_only(true)
        .http1_only()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .resolve_to_addrs(host, &[peer])
        .tls_certs_only([root])
        .connect_timeout(Duration::from_secs(3))
        .read_timeout(Duration::from_secs(1))
        .timeout(Duration::from_secs(8))
        .build()
}

async fn read_limited(mut response: Response, limit: usize) -> Result<usize, Box<dyn Error>> {
    let mut total = 0_usize;
    while let Some(chunk) = response.chunk().await? {
        total = total
            .checked_add(chunk.len())
            .filter(|size| *size <= limit)
            .ok_or_else(|| io::Error::other("fixture byte limit exceeded"))?;
    }
    Ok(total)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args().skip(1);
    let port: u16 = args.next().ok_or("missing fixture port")?.parse()?;
    let root = args.next().ok_or("missing fixture CA path")?;
    let root = Certificate::from_pem(&std::fs::read(root)?)?;
    let other_root = args.next().ok_or("missing unrelated fixture CA path")?;
    let other_root = Certificate::from_pem(&std::fs::read(other_root)?)?;
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| "crypto provider already installed")?;

    let peer = SocketAddr::from(([127, 0, 0, 1], port));
    let host = "fixture.example.test";
    let url = format!("https://{host}:{port}");
    let trusted = client(host, peer, root.clone())?;
    let response = trusted.get(format!("{url}/ok")).send().await?;
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    assert_eq!(response.remote_addr(), Some(peer));
    assert_eq!(read_limited(response, 8).await?, 4);
    println!("trusted certificate, pinned peer and bounded body: pass");

    let untrusted = client(host, peer, other_root)?;
    assert!(untrusted.get(format!("{url}/ok")).send().await.is_err());
    let wrong = "wrong.example.test";
    let wrong_host = client(wrong, peer, root)?;
    assert!(
        wrong_host
            .get(format!("https://{wrong}:{port}/ok"))
            .send()
            .await
            .is_err()
    );
    println!("untrusted CA and hostname mismatch: rejected");

    let redirect = trusted.get(format!("{url}/redirect")).send().await?;
    assert_eq!(redirect.status(), reqwest::StatusCode::FOUND);
    assert_eq!(
        redirect.headers().get(reqwest::header::LOCATION).unwrap(),
        "/ok"
    );
    println!("automatic redirect: disabled");

    let oversized = trusted.get(format!("{url}/oversized")).send().await?;
    assert!(read_limited(oversized, 8).await.is_err());
    let truncated = trusted.get(format!("{url}/truncated")).send().await?;
    assert!(read_limited(truncated, 8).await.is_err());
    let mut slow = trusted.get(format!("{url}/slow")).send().await?;
    let error = slow.chunk().await.unwrap_err();
    assert!(error.is_timeout());
    println!("oversized, truncated and stalled bodies: rejected");
    Ok(())
}
