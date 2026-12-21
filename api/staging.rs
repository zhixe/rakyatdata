//! Vercel Function entry point for protected staging and opted-in public records.

#[cfg(unix)]
#[tokio::main]
async fn main() -> Result<(), vercel_runtime::Error> {
    use tower::ServiceBuilder;
    use vercel_runtime::axum::VercelLayer;

    let environment = std::env::var("VERCEL_ENV").ok();
    let public_flag = std::env::var("RAKYATDATA_PUBLIC_ENABLED").ok();
    let router = if public_enabled(environment.as_deref(), public_flag.as_deref()) {
        let url = std::env::var("RAKYATDATA_PUBLIC_DATABASE_URL").ok();
        rakyatdata_api::public_router(url.as_deref())
    } else {
        let url = std::env::var("RAKYATDATA_STAGING_DATABASE_URL").ok();
        rakyatdata_api::staging_router(url.as_deref())
    };
    let app = ServiceBuilder::new()
        .layer(VercelLayer::new())
        .service(router);
    vercel_runtime::run(app).await
}

#[cfg(any(unix, test))]
fn public_enabled(environment: Option<&str>, flag: Option<&str>) -> bool {
    environment == Some("production") && flag == Some("1")
}

#[cfg(not(unix))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("the Vercel Function requires Unix"))
}

#[cfg(test)]
mod tests {
    use super::public_enabled;

    #[test]
    fn public_requires_production_and_an_explicit_opt_in() {
        assert!(public_enabled(Some("production"), Some("1")));
        for (environment, flag) in [
            (Some("preview"), Some("1")),
            (None, Some("1")),
            (Some("production"), None),
            (Some("production"), Some("0")),
        ] {
            assert!(!public_enabled(environment, flag));
        }
    }
}
