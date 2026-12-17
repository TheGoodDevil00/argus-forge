use std::sync::Arc;

use argus_forge::http_adapter::OrdersApp;
use argus_forge::{DatabaseEngine, DatabaseSettings, SecretStr};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dsn = std::env::var("ARGUS_DB_DSN")
        .unwrap_or_else(|_| "postgresql://argus:argus@localhost:5432/argus_forge".to_owned());
    let addr = std::env::var("ARGUS_HTTP_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_owned());

    let db = Arc::new(DatabaseEngine::new(
        DatabaseSettings::new(SecretStr::new(dsn)),
        "postgres",
        None,
        None,
        None,
    )?);
    let app = OrdersApp::new(db).await?;
    app.startup().await?;
    println!("OrdersApp listening on http://{addr}");

    let listener = tokio::net::TcpListener::bind(&addr).await?;
    let router = app.clone().router();
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;

    app.shutdown().await?;
    Ok(())
}
