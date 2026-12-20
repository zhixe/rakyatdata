//! Loopback development CLI.

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    rakyatdata_api::serve_local().await
}
