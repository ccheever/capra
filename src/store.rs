//! Async project/update store standing in for Postgres (`sqlx`) / Redis.
//!
//! Uses `tokio::task::yield_now` so every lookup genuinely crosses Tokio's async
//! scheduler before settling the requesting `ibex-vm` `HostPromise`.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProjectRecord {
    pub id: String,
    pub slug: String,
    pub name: String,
    pub plan: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateRecord {
    pub id: String,
    pub channel: String,
    pub runtime_version: String,
    pub rollout_pct: i32,
    pub message: String,
}

#[derive(Clone)]
pub struct Store {
    projects: Arc<HashMap<String, ProjectRecord>>,
    updates: Arc<HashMap<String, Vec<UpdateRecord>>>,
}

impl Store {
    pub fn seeded() -> Self {
        let mut projects = HashMap::new();
        let mut updates = HashMap::new();

        projects.insert(
            "expo-go".to_owned(),
            ProjectRecord {
                id: "proj_01".to_owned(),
                slug: "expo-go".to_owned(),
                name: "Expo Go".to_owned(),
                plan: "enterprise".to_owned(),
            },
        );
        updates.insert(
            "expo-go".to_owned(),
            vec![
                UpdateRecord {
                    id: "upd_canary_54".to_owned(),
                    channel: "production".to_owned(),
                    runtime_version: "54.0.0".to_owned(),
                    rollout_pct: 25,
                    message: "SDK 54 canary rollout".to_owned(),
                },
                UpdateRecord {
                    id: "upd_staged_53".to_owned(),
                    channel: "production".to_owned(),
                    runtime_version: "53.0.0".to_owned(),
                    rollout_pct: 50,
                    message: "50% staged rollout for SDK 53".to_owned(),
                },
                UpdateRecord {
                    id: "upd_stable_53".to_owned(),
                    channel: "production".to_owned(),
                    runtime_version: "53.0.0".to_owned(),
                    rollout_pct: 100,
                    message: "100% stable SDK 53 release".to_owned(),
                },
            ],
        );

        projects.insert(
            "exact3-shop".to_owned(),
            ProjectRecord {
                id: "proj_02".to_owned(),
                slug: "exact3-shop".to_owned(),
                name: "Exact3 Shop".to_owned(),
                plan: "pro".to_owned(),
            },
        );
        updates.insert(
            "exact3-shop".to_owned(),
            vec![UpdateRecord {
                id: "upd_shop_1".to_owned(),
                channel: "production".to_owned(),
                runtime_version: "1.2.0".to_owned(),
                rollout_pct: 100,
                message: "Initial Exact3 Shop launch".to_owned(),
            }],
        );

        Self {
            projects: Arc::new(projects),
            updates: Arc::new(updates),
        }
    }

    pub async fn get_project(&self, slug: &str) -> Option<ProjectRecord> {
        tokio::task::yield_now().await;
        self.projects.get(slug).cloned()
    }

    pub async fn list_updates(&self, slug: &str) -> Vec<UpdateRecord> {
        tokio::task::yield_now().await;
        self.updates.get(slug).cloned().unwrap_or_default()
    }
}
