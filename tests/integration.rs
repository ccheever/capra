use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use capra::db::{ALICE_USER_ID, BOB_USER_ID};
use capra::kernels::{self, ROLLOUT_PARITY_IBC, RolloutDecision};
use capra::vm_pool::VmPoolConfig;
use capra::{AppState, build_router};
use http_body_util::BodyExt;
use ibex_seam::{alloc_uint8_array_from_bytes, read_uint8_bytes};
use ibex_value::Value;
use ibex_vm::{Vm, VmConfig};
use serde_json::{Value as JsonValue, json};
use tower::ServiceExt;

async fn body_bytes(resp: axum::response::Response) -> Vec<u8> {
    resp.into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes()
        .to_vec()
}

async fn post_graphql(
    app: &axum::Router,
    viewer_user_id: Option<&str>,
    body: JsonValue,
) -> (StatusCode, axum::http::HeaderMap, JsonValue) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/graphql")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(uid) = viewer_user_id {
        builder = builder.header("x-capra-user-id", uid);
    }
    let resp = app
        .clone()
        .oneshot(builder.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = body_bytes(resp).await;
    let parsed: JsonValue = serde_json::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("invalid json ({e}): {}", String::from_utf8_lossy(&bytes)));
    (status, headers, parsed)
}

#[tokio::test]
async fn healthz_returns_ok() {
    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())
        .expect("AppState");
    let app = build_router(state);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    let json: JsonValue = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(json["ok"], true);
    assert_eq!(json["engine"], "capra");
}

#[tokio::test]
async fn rollout_evaluate_direct_c11_kernel() {
    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())
        .expect("AppState");
    let app = build_router(state);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/rollout/evaluate")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"deviceId":"dev-alpha","runtimeVersion":"53.0.0","targetRuntime":"53.0.0","rolloutPct":100}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-capra-tier"], "ibx-c11-native");
    let json: JsonValue = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(json["decision"], "serve");
    assert_eq!(json["rolloutPct"], 100);
    let bucket = json["bucket"].as_i64().unwrap();
    assert!((0..100).contains(&bucket));

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/rollout/evaluate")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"deviceId":"dev-alpha","runtimeVersion":"52.0.0","targetRuntime":"53.0.0","rolloutPct":100}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let json: JsonValue = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(json["decision"], "incompatible");

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/rollout/evaluate")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"deviceId":"dev-alpha","runtimeVersion":"53.0.0","targetRuntime":"53.0.0","rolloutPct":101}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}

#[test]
fn rollout_ibx_c11_matches_ibc_vm_bit_exact() {
    let mut vm = Vm::new(VmConfig {
        lockdown: false,
        ..Default::default()
    })
    .expect("Vm::new");
    vm.run_module(ROLLOUT_PARITY_IBC.to_vec())
        .expect("run rollout_ibx.ibc");

    let cases = [
        ("device-0", "53.0.0", "53.0.0", 0),
        ("device-0", "53.0.0", "53.0.0", 50),
        ("device-0", "53.0.0", "53.0.0", 100),
        ("device-42", "53.0.0", "53.0.0", 50),
        ("device-42", "53.0.0", "54.0.0", 50),
        ("ios-iphone17-pro-max", "54.0.0", "54.0.0", 1),
        ("ios-iphone17-pro-max", "54.0.0", "54.0.0", 99),
        ("android-pixel9", "1.2.0", "1.2.0", 37),
        ("", "53.0.0", "53.0.0", 50),
        ("user-🚀-unicode", "53.0.0", "53.0.0", 63),
    ];

    for (device_id, rt_ver, target_ver, pct) in cases {
        let c11_bytes = kernels::evaluate_rollout_json(device_id, rt_ver, target_ver, pct)
            .expect("C11 evaluate_rollout_json");

        let mut scope = vm.root_scope();
        let f = scope.vm().get_global("evaluateRolloutJson");
        let h_f = scope.root(f);
        let (dev_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), device_id.as_bytes()).unwrap();
        let h_dev = scope.root(dev_arr);
        let (rt_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), rt_ver.as_bytes()).unwrap();
        let h_rt = scope.root(rt_arr);
        let (tgt_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), target_ver.as_bytes()).unwrap();
        let h_tgt = scope.root(tgt_arr);
        let (out_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), &[0u8; 128]).unwrap();
        let h_out = scope.root(out_arr);

        let callee = scope.get(h_f);
        let args = [
            scope.get(h_dev),
            scope.get(h_rt),
            scope.get(h_tgt),
            Value::from_f64(f64::from(pct)),
            scope.get(h_out),
        ];
        let written_val = scope
            .vm()
            .call_value(callee, Value::UNDEFINED, &args)
            .unwrap_or_else(|exc| panic!("VM threw: {}", scope.vm().format_value(exc)));
        let written = written_val.as_f64().expect("numeric length") as usize;

        let out_val = scope.get(h_out);
        let vm_all = read_uint8_bytes(scope.vm(), out_val).expect("read out buffer");
        let vm_bytes = &vm_all[..written];

        assert_eq!(
            c11_bytes.as_slice(),
            vm_bytes,
            "C11 vs .ibc mismatch for ({device_id:?}, {rt_ver:?}, {target_ver:?}, {pct})"
        );
    }

    // Prove ibex-ts v0.14.0 `matchBytes` + `jsonFmt` (including JSON-injection channel input)
    // matches bit-for-bit between native C11 and ibex-vm `.ibc`!
    for (channel, expect_tier, expect_known) in [
        ("production", 1, true),
        ("staging", 2, true),
        ("preview", 3, true),
        ("canary", 4, true),
        ("prod\",\"evil\":true\n", 0, false),
    ] {
        let c11_bytes = kernels::evaluate_channel_policy_json(
            channel, "device-42", "53.0.0", "53.0.0", 50,
        )
        .expect("C11 evaluate_channel_policy_json");
        let parsed: serde_json::Value =
            serde_json::from_slice(&c11_bytes).expect("valid RFC 8259 JSON from jsonFmt");
        assert_eq!(parsed["channel"], channel);
        assert_eq!(parsed["tier"], expect_tier);
        assert_eq!(parsed["known"], expect_known);
        assert!(parsed.get("evil").is_none(), "jsonFmt must prevent JSON injection");

        let mut scope = vm.root_scope();
        let f = scope.vm().get_global("evaluateChannelPolicyJson");
        let h_f = scope.root(f);
        let (ch_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), channel.as_bytes()).unwrap();
        let h_ch = scope.root(ch_arr);
        let (dev_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), b"device-42").unwrap();
        let h_dev = scope.root(dev_arr);
        let (rt_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), b"53.0.0").unwrap();
        let h_rt = scope.root(rt_arr);
        let (tgt_arr, _) = alloc_uint8_array_from_bytes(scope.vm(), b"53.0.0").unwrap();
        let h_tgt = scope.root(tgt_arr);
        let (out_arr, _) =
            alloc_uint8_array_from_bytes(scope.vm(), &vec![0u8; 160 + 6 * channel.len()]).unwrap();
        let h_out = scope.root(out_arr);

        let callee = scope.get(h_f);
        let args = [
            scope.get(h_ch),
            scope.get(h_dev),
            scope.get(h_rt),
            scope.get(h_tgt),
            Value::from_f64(50.0),
            scope.get(h_out),
        ];
        let written_val = scope
            .vm()
            .call_value(callee, Value::UNDEFINED, &args)
            .unwrap_or_else(|exc| panic!("VM threw: {}", scope.vm().format_value(exc)));
        let written = written_val.as_f64().expect("numeric length") as usize;
        let out_val = scope.get(h_out);
        let vm_all = read_uint8_bytes(scope.vm(), out_val).expect("read out buffer");
        assert_eq!(
            c11_bytes.as_slice(),
            &vm_all[..written],
            "C11 <-> ibex-vm .ibc parity mismatch for v0.14 channel={channel:?}"
        );
    }
}

#[tokio::test]
async fn project_summary_async_ibex_vm_handler() {
    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())
        .expect("AppState");
    let app = build_router(state);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v1/projects/expo-go/summary?deviceId=device-42&runtimeVersion=53.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-capra-tier"], "ibex-vm-async");
    assert!(resp.headers().contains_key("x-capra-vm-exec-us"));
    assert!(resp.headers().contains_key("x-capra-vm-fuel"));

    let json: JsonValue = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(json["found"], true);
    assert_eq!(json["project"]["name"], "Expo Go");

    let updates = json["updates"].as_array().unwrap();
    assert_eq!(updates.len(), 3);
    assert_eq!(updates[0]["decision"], "incompatible");
    assert_eq!(updates[2]["decision"], "serve");

    let (expected_decision, expected_bucket) =
        kernels::evaluate_rollout("device-42", "53.0.0", "53.0.0", 50).unwrap();
    assert_eq!(updates[1]["decision"], expected_decision.as_str());
    assert_eq!(updates[1]["bucket"], expected_bucket);
    let expected_eligible = if expected_decision == RolloutDecision::Serve {
        "44444444-4444-4444-8444-444444444442"
    } else {
        "44444444-4444-4444-8444-444444444443"
    };
    assert_eq!(json["eligibleUpdateId"], expected_eligible);
    assert_eq!(
        updates[2]["manifestUrl"],
        "https://u.expo.dev/v1/manifests/expo-go/44444444-4444-4444-8444-444444444443?channel=production"
    );

    let resp_404 = app
        .oneshot(
            Request::builder()
                .uri("/v1/projects/does-not-exist/summary")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_404.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn project_summary_concurrent_burst_is_isolated() {
    let state = AppState::new(
        VmPoolConfig {
            worker_count: 4,
            ..Default::default()
        },
        tokio::runtime::Handle::current(),
    )
    .expect("AppState");
    let app = build_router(state);

    let mut handles = Vec::new();
    for i in 0..48 {
        let app = app.clone();
        handles.push(tokio::spawn(async move {
            let (slug, rt) = if i % 2 == 0 {
                ("expo-go", "53.0.0")
            } else {
                ("exact3-shop", "1.2.0")
            };
            let device_id = format!("burst-device-{i}");
            let uri = format!("/v1/projects/{slug}/summary?deviceId={device_id}&runtimeVersion={rt}");
            let resp = app
                .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let json: JsonValue = serde_json::from_slice(&body_bytes(resp).await).unwrap();
            assert_eq!(json["found"], true);
            assert_eq!(json["slug"], slug);
            assert!(json["eligibleUpdateId"].is_string());
        }));
    }

    for h in handles {
        h.await.unwrap();
    }
}

#[tokio::test]
async fn graphql_query_project_updates_and_ibx_rollout_kernel() {
    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())
        .expect("AppState");
    let app = build_router(state);

    let query = r#"
      query ProjectWithUpdates($slug: String!, $deviceId: String!, $rt: String!) {
        viewer {
          id
          isAuthenticated
        }
        project(slug: $slug) {
          id
          slug
          name
          plan
          isPublic
          updates {
            id
            channel
            runtimeVersion
            rolloutPct
            manifestUrl
            rolloutDecision(deviceId: $deviceId, runtimeVersion: $rt) {
              decision
              bucket
            }
          }
        }
      }
    "#;

    let (status, headers, json) = post_graphql(
        &app,
        None,
        json!({
            "query": query,
            "variables": {
                "slug": "expo-go",
                "deviceId": "device-42",
                "rt": "53.0.0"
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["x-capra-tier"], "ibex-vm-graphql-entity");
    assert!(json.get("errors").is_none(), "unexpected errors: {json}");
    assert_eq!(json["data"]["viewer"]["isAuthenticated"], false);
    assert_eq!(json["data"]["project"]["name"], "Expo Go");
    assert_eq!(json["data"]["project"]["isPublic"], true);

    let updates = json["data"]["project"]["updates"].as_array().unwrap();
    assert_eq!(updates.len(), 3);
    assert_eq!(updates[0]["rolloutDecision"]["decision"], "incompatible");
    assert_eq!(updates[2]["rolloutDecision"]["decision"], "serve");

    let (expected_decision, expected_bucket) =
        kernels::evaluate_rollout("device-42", "53.0.0", "53.0.0", 50).unwrap();
    assert_eq!(
        updates[1]["rolloutDecision"]["decision"],
        expected_decision.as_str()
    );
    assert_eq!(updates[1]["rolloutDecision"]["bucket"], expected_bucket);
    assert_eq!(
        updates[2]["manifestUrl"],
        "https://u.expo.dev/v1/manifests/expo-go/44444444-4444-4444-8444-444444444443?channel=production"
    );
}

#[tokio::test]
async fn graphql_entity_privacy_policy_enforced() {
    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())
        .expect("AppState");
    let app = build_router(state);

    let query = r#"
      query {
        project(slug: "secret-internal") {
          id
          name
          isPublic
          updates {
            id
            message
          }
        }
      }
    "#;

    // 1. Anonymous viewer -> denied by ProjectPrivacyPolicy
    let (status, _, anon_json) = post_graphql(&app, None, json!({ "query": query })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(anon_json["data"]["project"].is_null());
    assert!(
        anon_json["errors"].as_array().is_some_and(|e| !e.is_empty()),
        "expected authorization error for anonymous viewer, got: {anon_json}"
    );

    // 2. Alice (non-owner) -> denied by ProjectPrivacyPolicy
    let (status, _, alice_json) =
        post_graphql(&app, Some(ALICE_USER_ID), json!({ "query": query })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(alice_json["data"]["project"].is_null());
    assert!(
        alice_json["errors"].as_array().is_some_and(|e| !e.is_empty()),
        "expected authorization error for Alice, got: {alice_json}"
    );

    // 3. Bob (owner) -> allowed for both ProjectEntity and nested UpdateEntity!
    let (status, _, bob_json) =
        post_graphql(&app, Some(BOB_USER_ID), json!({ "query": query })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        bob_json.get("errors").is_none(),
        "unexpected error for owner Bob: {bob_json}"
    );
    assert_eq!(bob_json["data"]["project"]["name"], "Secret Internal");
    assert_eq!(bob_json["data"]["project"]["isPublic"], false);
    assert_eq!(
        bob_json["data"]["project"]["updates"][0]["message"],
        "Confidential internal build"
    );
}

#[tokio::test]
async fn graphql_dataloader_batches_queries_and_uses_read_through_cache() {
    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())
        .expect("AppState");
    let db = state.db.clone();
    let app = build_router(state);

    db.clear_cache();
    db.reset_select_count();

    let query = r#"
      query {
        projectsBySlugs(slugs: ["expo-go", "exact3-shop"]) {
          id
          slug
          updates {
            id
            channel
          }
        }
      }
    "#;

    // Cold request: 2 projects + 4 nested updates (each checking parent project privacy by ID)
    // would take 8 unbatched SQLite SELECTs, but DataLoader batches them into exactly 3:
    //   1. SELECT ... FROM projects WHERE slug IN (?, ?)
    //   2. SELECT ... FROM updates  WHERE project_id IN (?, ?)
    //   3. SELECT ... FROM projects WHERE id IN (?, ?)   (cross-entity UpdatePrivacyPolicy)
    let (status, _, json) = post_graphql(&app, None, json!({ "query": query })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(json.get("errors").is_none(), "unexpected errors: {json}");
    let projects = json["data"]["projectsBySlugs"].as_array().unwrap();
    assert_eq!(projects.len(), 2);
    assert_eq!(projects[0]["slug"], "expo-go");
    assert_eq!(projects[0]["updates"].as_array().unwrap().len(), 3);
    assert_eq!(projects[1]["slug"], "exact3-shop");
    assert_eq!(projects[1]["updates"].as_array().unwrap().len(), 1);

    let cold_selects = db.select_count();
    assert_eq!(
        cold_selects, 3,
        "expected DataLoader batching to emit exactly 3 batched SQLite SELECTs (down from 8 unbatched), got {cold_selects}"
    );

    // Warm request: cached ProjectEntity lookups (both by slug and by ID) hit the shared Rust
    // cache, leaving only 1 SQLite SELECT (the non-cached `updates WHERE project_id IN (...)`).
    db.reset_select_count();
    let (status, _, json2) = post_graphql(&app, None, json!({ "query": query })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(json2.get("errors").is_none(), "unexpected errors: {json2}");
    assert!(
        db.cache_hits() >= 4,
        "expected >= 4 entity cache hits on warm query (2 slug + 2 id), got {}",
        db.cache_hits()
    );
    assert_eq!(
        db.select_count(),
        1,
        "expected cached projects to skip project SQL SELECTs, leaving only 1 batched updates query"
    );
}

#[tokio::test]
async fn graphql_mutations_persist_to_sqlite_with_cross_entity_privacy() {
    let state = AppState::new(VmPoolConfig::default(), tokio::runtime::Handle::current())
        .expect("AppState");
    let app = build_router(state);

    let create_project = r#"
      mutation {
        createProject(slug: "capra-demo", name: "Capra Demo", plan: "pro", isPublic: false) {
          id
          slug
          ownerId
          name
          isPublic
        }
      }
    "#;

    // 1. Anonymous cannot create a project.
    let (_, _, anon_mut) = post_graphql(&app, None, json!({ "query": create_project })).await;
    assert!(
        anon_mut["errors"].as_array().is_some_and(|e| !e.is_empty()),
        "anonymous createProject should fail: {anon_mut}"
    );

    // 2. Alice creates a private project (mints real RFC 4122 v4 UUID via ibex-web-core crypto).
    let (_, _, created) =
        post_graphql(&app, Some(ALICE_USER_ID), json!({ "query": create_project })).await;
    assert!(
        created.get("errors").is_none(),
        "Alice createProject failed: {created}"
    );
    let project_id = created["data"]["createProject"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(project_id.len(), 36);
    assert_eq!(created["data"]["createProject"]["ownerId"], ALICE_USER_ID);
    assert_eq!(created["data"]["createProject"]["isPublic"], false);

    // 3. Bob cannot publish an update to Alice's project (cross-entity UpdatePrivacyPolicy!).
    let create_update = r#"
      mutation CreateUpd($pid: ID!) {
        createUpdate(
          projectId: $pid,
          channel: "preview",
          runtimeVersion: "54.0.0",
          rolloutPct: 75,
          message: "Published via @expo/entity"
        ) {
          id
          channel
          rolloutPct
          message
        }
      }
    "#;
    let (_, _, bob_upd) = post_graphql(
        &app,
        Some(BOB_USER_ID),
        json!({ "query": create_update, "variables": { "pid": project_id } }),
    )
    .await;
    assert!(
        bob_upd["errors"].as_array().is_some_and(|e| !e.is_empty()),
        "Bob createUpdate on Alice's project should be denied: {bob_upd}"
    );

    // 4. Alice publishes an update to her project.
    let (_, _, alice_upd) = post_graphql(
        &app,
        Some(ALICE_USER_ID),
        json!({ "query": create_update, "variables": { "pid": project_id } }),
    )
    .await;
    assert!(
        alice_upd.get("errors").is_none(),
        "Alice createUpdate failed: {alice_upd}"
    );
    assert_eq!(alice_upd["data"]["createUpdate"]["rolloutPct"], 75);

    // 5. Subsequent request as Alice reads back both persisted records from SQLite;
    //    anonymous viewer is still denied because `isPublic: false`.
    let read_back = r#"
      query {
        project(slug: "capra-demo") {
          name
          updates {
            channel
            message
          }
        }
      }
    "#;
    let (_, _, alice_read) =
        post_graphql(&app, Some(ALICE_USER_ID), json!({ "query": read_back })).await;
    assert!(alice_read.get("errors").is_none(), "{alice_read}");
    assert_eq!(alice_read["data"]["project"]["name"], "Capra Demo");
    assert_eq!(
        alice_read["data"]["project"]["updates"][0]["message"],
        "Published via @expo/entity"
    );

    let (_, _, anon_read) = post_graphql(&app, None, json!({ "query": read_back })).await;
    assert!(anon_read["data"]["project"].is_null());
    assert!(anon_read["errors"].as_array().is_some_and(|e| !e.is_empty()));
}

#[tokio::test]
async fn graphql_concurrent_burst_isolates_viewer_contexts() {
    let state = AppState::new(
        VmPoolConfig {
            worker_count: 4,
            ..Default::default()
        },
        tokio::runtime::Handle::current(),
    )
    .expect("AppState");
    let app = build_router(state);

    let query = r#"
      query {
        viewer { id isAuthenticated }
        project(slug: "secret-internal") { name }
      }
    "#;

    let mut handles = Vec::new();
    for i in 0..24 {
        let app = app.clone();
        handles.push(tokio::spawn(async move {
            let viewer = match i % 3 {
                0 => Some(BOB_USER_ID),
                1 => Some(ALICE_USER_ID),
                _ => None,
            };
            let (status, _, json) = post_graphql(&app, viewer, json!({ "query": query })).await;
            assert_eq!(status, StatusCode::OK);
            if viewer == Some(BOB_USER_ID) {
                assert!(json.get("errors").is_none(), "Bob failed: {json}");
                assert_eq!(json["data"]["project"]["name"], "Secret Internal");
            } else {
                assert!(json["data"]["project"].is_null(), "leaked private project to {viewer:?}: {json}");
                assert!(json["errors"].as_array().is_some_and(|e| !e.is_empty()));
            }
        }));
    }

    for h in handles {
        h.await.unwrap();
    }
}

#[tokio::test]
async fn graphql_multiplexes_slow_io_on_single_vm_worker() {
    let gc_stress = std::env::var("IBEX_GC_STRESS").is_ok();
    let db = capra::db::SqliteDb::in_memory_seeded()
        .expect("db")
        .with_simulated_delay(std::time::Duration::from_millis(25));
    let state = AppState::with_db(
        db,
        VmPoolConfig {
            worker_count: 1,
            request_timeout: if gc_stress {
                std::time::Duration::from_secs(30)
            } else {
                std::time::Duration::from_secs(3)
            },
            ..Default::default()
        },
        tokio::runtime::Handle::current(),
    )
    .expect("AppState");
    let app = build_router(state);

    let query = r#"
      query {
        projectsBySlugs(slugs: ["expo-go", "exact3-shop"]) {
          slug
          updates { id }
        }
      }
    "#;

    // Warm the parsed query cache first (also clears cold startup jitter).
    let (status, _, _) = post_graphql(&app, None, json!({ "query": query })).await;
    assert_eq!(status, StatusCode::OK);

    // Fire 16 concurrent GraphQL requests onto ONE single-threaded `ibex-vm` worker where
    // every SQLite fetch has a 25ms async sleep. Serialized execution would take >= 400ms;
    // multiplexed execution overlaps all 16 I/O waits and completes in ~1 round (~30-100ms).
    let t0 = std::time::Instant::now();
    let mut handles = Vec::new();
    for _ in 0..16 {
        let app = app.clone();
        handles.push(tokio::spawn(async move {
            let (status, _, json) = post_graphql(&app, None, json!({ "query": query })).await;
            assert_eq!(status, StatusCode::OK);
            assert!(json.get("errors").is_none(), "{json}");
            assert_eq!(json["data"]["projectsBySlugs"].as_array().unwrap().len(), 2);
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    if !gc_stress {
        let elapsed_ms = t0.elapsed().as_millis();
        assert!(
            elapsed_ms < 250,
            "16 concurrent 25ms-I/O requests on 1 worker took {elapsed_ms}ms — expected multiplexed overlap (< 250ms)"
        );
    }
}

#[tokio::test]
async fn graphql_rotating_drain_gc_collects_off_request_path() {
    let gc_stress = std::env::var_os("IBEX_GC_STRESS").is_some();
    let state = AppState::new(
        VmPoolConfig {
            worker_count: 4,
            rotating_drain_gc: true,
            drain_cb_threshold: 400,
            request_timeout: if gc_stress {
                std::time::Duration::from_secs(30)
            } else {
                std::time::Duration::from_secs(3)
            },
            ..Default::default()
        },
        tokio::runtime::Handle::current(),
    )
    .expect("AppState");
    let app = build_router(state);

    let query = r#"
      query {
        projectsBySlugs(slugs: ["expo-go", "exact3-shop"]) {
          slug
          updates { id channel }
        }
      }
    "#;

    // Issue enough requests across 4 workers to trigger multiple off-path rotating-drain GCs.
    for _ in 0..8 {
        let mut handles = Vec::new();
        for _ in 0..8 {
            let app = app.clone();
            handles.push(tokio::spawn(async move {
                let (status, _, json) = post_graphql(&app, None, json!({ "query": query })).await;
                assert_eq!(status, StatusCode::OK);
                assert!(json.get("errors").is_none(), "{json}");
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
    }

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/_debug/vm")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let stats: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(stats["rotatingDrainGc"], true);
    assert_eq!(stats["workerCount"], 4);
    assert!(
        stats["totalDrainGc"].as_u64().unwrap() >= 1,
        "expected rotating-drain GC to trigger off the request path: {stats}"
    );
    if !gc_stress {
        let drain = stats["totalDrainGc"].as_u64().unwrap();
        let in_flight = stats["totalInFlightMajorGc"].as_u64().unwrap();
        assert!(
            drain > in_flight,
            "expected rotating drain GC to handle majority of major GCs off-path (drain={drain}, in_flight={in_flight}): {stats}"
        );
    }
}
