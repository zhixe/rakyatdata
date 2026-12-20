//! Vercel Function entry point for the synthetic staging profile.

#[cfg(unix)]
#[tokio::main]
async fn main() -> Result<(), vercel_runtime::Error> {
    use tower::ServiceBuilder;
    use vercel_runtime::axum::VercelLayer;

    let database_url = std::env::var("RAKYATDATA_STAGING_DATABASE_URL").ok();
    let app = ServiceBuilder::new()
        .layer(VercelLayer::new())
        .service(rakyatdata_api::staging_router(database_url.as_deref()));
    vercel_runtime::run(app).await
}

#[cfg(not(unix))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("the Vercel Function requires Unix"))
}
