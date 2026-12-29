//! Fixtures shared by the Master integration scenarios.
#![allow(dead_code)]

use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicI64, Ordering},
};

use swarmit::store::*;

pub fn admin(request_id: &str) -> Call<'_> {
    Call {
        project: "survey",
        caller: "owner",
        role: Role::Admin,
        request_id,
    }
}

pub fn slave<'a>(caller: &'a str, request_id: &'a str) -> Call<'a> {
    Call {
        project: "survey",
        caller,
        role: Role::Slave,
        request_id,
    }
}

pub fn add(store: &mut Store, request: &str, payload: &[u8], deps: &[&str]) -> String {
    store
        .add_task(
            admin(request),
            &NewTask {
                payload: payload.to_vec(),
                scope: vec![],
                depends_on: deps.iter().map(|id| (*id).into()).collect(),
            },
        )
        .unwrap()
        .task_id
}

pub fn claim(store: &mut Store, who: &str, request: &str) -> Assignment {
    match store.claim_task(slave(who, request)).unwrap() {
        Claim::Assigned(a) => a,
        other => panic!("expected assignment, got {other:?}"),
    }
}

pub fn success(
    store: &mut Store,
    who: &str,
    request: &str,
    task: &Assignment,
    outputs: &[u8],
) -> Delivered {
    store
        .deliver_task(
            slave(who, request),
            &task.binding,
            &Outcome::Success {
                outputs: outputs.to_vec(),
            },
        )
        .unwrap()
}

#[derive(Clone, Default)]
pub struct Clock(Arc<AtomicI64>);

impl Clock {
    pub fn set(&self, time: i64) {
        self.0.store(time, Ordering::SeqCst);
    }

    pub fn open(&self, path: impl AsRef<Path>) -> Store {
        let time = self.0.clone();
        Store::open_with_clock(
            path,
            LeasePolicy {
                duration_ms: 100,
                max_attempts: 3,
            },
            move || time.load(Ordering::SeqCst),
        )
        .unwrap()
    }
}
