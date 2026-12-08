use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use capra::kernels::{self, ROLLOUT_PARITY_IBC, RolloutDecision};
use capra::vm_pool::VmPoolConfig;
use capra::{AppState, build_router};
use http_body_util::BodyExt;
use ibex_seam::{alloc_uint8_array_from_bytes, read_uint8_bytes};
use ibex_value::Value;
use ibex_vm::{Vm, VmConfig};
use serde_json::Value as JsonValue;
use tower::ServiceExt;

async fn body_bytes(resp: axum::response::Response) -> Vec<u8> {
    resp.into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes()
        .to_vec()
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

    // 1. Compatible runtime + 100% rollout -> "serve"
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

    // 2. Incompatible runtime -> "incompatible"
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

    // 3. Out-of-range rolloutPct rejected by nominal Brand<Ranged<0, 100>, "RolloutPct">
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
    assert!(resp.headers().contains_key("x-capra-vm-reset-us"));
    assert!(resp.headers().contains_key("x-capra-vm-fuel"));

    let json: JsonValue = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(json["found"], true);
    assert_eq!(json["project"]["name"], "Expo Go");

    let updates = json["updates"].as_array().unwrap();
    assert_eq!(updates.len(), 3);
    assert_eq!(updates[0]["decision"], "incompatible"); // 54.0.0 != 53.0.0
    assert_eq!(updates[2]["decision"], "serve"); // 53.0.0 @ 100%

    // Verify exact agreement with direct C11 kernel call on the 50% staged rollout.
    let (expected_decision, expected_bucket) =
        kernels::evaluate_rollout("device-42", "53.0.0", "53.0.0", 50).unwrap();
    assert_eq!(updates[1]["decision"], expected_decision.as_str());
    assert_eq!(updates[1]["bucket"], expected_bucket);
    let expected_eligible = if expected_decision == RolloutDecision::Serve {
        "upd_staged_53"
    } else {
        "upd_stable_53"
    };
    assert_eq!(json["eligibleUpdateId"], expected_eligible);
    assert_eq!(
        updates[2]["manifestUrl"],
        "https://u.expo.dev/v1/manifests/expo-go/upd_stable_53?channel=production"
    );

    // 404 for unknown project slug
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
