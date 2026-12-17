use super::*;
#[tokio::test]
async fn authenticated_bootstrap_and_cursor_api_without_database_access() {
    let depth = DepthCache::default();
    depth.reset("BTCUSDT").await;
    let second = crate::now_ms() / 1000;
    depth
        .push(
            "BTCUSDT",
            DepthSample {
                timestamp: second * 1000,
                observed_ms: second * 1000,
                price: 100.0,
                tick: 1.0,
                levels: vec![(99.0, 1.0, true), (101.0, 1.0, false)],
            },
        )
        .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = crate::api::router(crate::api::Api {
        store: Store {
            pool: sqlx::postgres::PgPoolOptions::new()
                .connect_lazy("postgres://test:test@127.0.0.1:1/test")
                .unwrap(),
        },
        token: Some("unit-test-token".into()),
        depth,
    });
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{addr}/v1/depth");
    assert_eq!(
        client
            .get(&url)
            .query(&[("symbol", "BTCUSDT")])
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let full: DepthWindow = client
        .get(&url)
        .bearer_auth("unit-test-token")
        .query(&[("symbol", "BTCUSDT")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(full.reset);
    assert_eq!(full.samples.len(), 1);
    full.validate("BTCUSDT", crate::now_ms() as i64).unwrap();
    let delta: DepthWindow = client
        .get(&url)
        .bearer_auth("unit-test-token")
        .query(&[
            ("symbol", "BTCUSDT".into()),
            ("generation", full.generation.to_string()),
            ("after", second.to_string()),
        ])
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!delta.reset);
    assert!(delta.samples.is_empty());
    assert_eq!(
        client
            .get(&url)
            .bearer_auth("unit-test-token")
            .query(&[("symbol", "UNKNOWN")])
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        client
            .get(&url)
            .bearer_auth("unit-test-token")
            .query(&[("symbol", "BTCUSDT"), ("after", "18446744073709551615")])
            .send()
            .await
            .unwrap()
            .status(),
        400
    );
    server.abort();
}
