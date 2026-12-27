//! The serving side of the workload: subscriptions and handlers, and what they saw.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use link::error::Status;
use link::program::{Link, LinkError, Served, Stop, from_fn, stream_fn};
use tokio::task::JoinHandle;

use crate::plan::{self, Plan, number, payload};

/// What one link received as the serving side.
#[derive(Default)]
pub struct Callee {
    pubs: Mutex<[usize; 4]>,
    calls: Mutex<[HashMap<usize, usize>; 4]>,
    client: Mutex<[usize; 2]>,
    server: Mutex<[usize; 2]>,
    bidi: Mutex<[usize; 2]>,
    problems: Mutex<Vec<String>>,
}

type Moved = Arc<AtomicU64>;

fn tick(m: &Moved) {
    m.fetch_add(1, Ordering::Relaxed);
}

impl Callee {
    fn problem(&self, s: String) {
        self.problems.lock().unwrap().push(s);
    }

    /// Installs the subscriptions and handlers of the workload on `l`. The returned stops
    /// and tasks live as long as the run.
    pub fn install(
        self: &Arc<Self>,
        l: &dyn Link,
        moved: &Moved,
    ) -> (Vec<Stop>, Vec<JoinHandle<()>>) {
        let (mut stops, mut tasks) = (Vec::new(), Vec::new());
        for i in 0..4 {
            let mut sub = l.subscribe(plan::topic(i)).unwrap();
            let (c, m) = (self.clone(), moved.clone());
            tasks.push(tokio::spawn(async move {
                while let Some(d) = sub.next().await {
                    tick(&m);
                    let want = {
                        let mut p = c.pubs.lock().unwrap();
                        p[i] += 1;
                        p[i] - 1
                    };
                    if d.payload != payload(i as u8, want) {
                        c.problem(format!(
                            "channel {}: message {:?} arrived where {want} was due",
                            plan::topic(i).channel,
                            number(&d.payload)
                        ));
                    }
                }
            }));
            let (c, m) = (self.clone(), moved.clone());
            let h = from_fn(move |req: Vec<u8>| {
                let (c, m) = (c.clone(), m.clone());
                async move {
                    tick(&m);
                    *c.calls.lock().unwrap()[i]
                        .entry(number(&req).unwrap_or(0))
                        .or_default() += 1;
                    Ok(req)
                }
            });
            stops.push(l.serve(plan::call(i), h).unwrap());
        }
        for i in 0..2 {
            let (c, m) = (self.clone(), moved.clone());
            let up = stream_fn(move |s: Arc<Served>| upload(c.clone(), m.clone(), i, s));
            stops.push(l.serve_stream(plan::client(i), up).unwrap());
            let (c, m) = (self.clone(), moved.clone());
            let down = stream_fn(move |s: Arc<Served>| download(c.clone(), m.clone(), i, s));
            stops.push(l.serve_stream(plan::server(i), down).unwrap());
            let (c, m) = (self.clone(), moved.clone());
            let ex = stream_fn(move |s: Arc<Served>| exchange(c.clone(), m.clone(), i, s));
            stops.push(l.serve_stream(plan::bidi(i), ex).unwrap());
        }
        (stops, tasks)
    }

    /// What differs from the plan: every acknowledged message, call and item exactly once.
    pub fn verify(&self, p: &Plan) -> Vec<String> {
        let mut out = self.problems.lock().unwrap().clone();
        for i in 0..4 {
            let n = self.pubs.lock().unwrap()[i];
            if n != p.pubs {
                out.push(format!(
                    "topic {}: {n} publishes taken, want {}",
                    plan::topic(i).id,
                    p.pubs
                ));
            }
            let calls = self.calls.lock().unwrap();
            if calls[i].len() != p.calls || calls[i].values().any(|&t| t != 1) {
                out.push(format!(
                    "method {}: {} requests handled, want {} once each",
                    plan::call(i).id,
                    calls[i].len(),
                    p.calls
                ));
            }
        }
        for i in 0..2 {
            let got = (
                self.client.lock().unwrap()[i],
                self.server.lock().unwrap()[i],
                self.bidi.lock().unwrap()[i],
            );
            if got != (p.client, p.server, p.bidi) {
                out.push(format!(
                    "streams {i}: items client/server/bidi {got:?}, want {:?}",
                    (p.client, p.server, p.bidi)
                ));
            }
        }
        out
    }
}

fn status(_: LinkError) -> Status {
    Status::UNKNOWN
}

async fn upload(c: Arc<Callee>, m: Moved, i: usize, s: Arc<Served>) -> Result<Vec<u8>, Status> {
    let mut n = 0;
    while let Some(b) = s.recv().await.map_err(status)? {
        if b != payload(10 + i as u8, n) {
            c.problem(format!(
                "client stream {i}: item {:?} arrived where {n} was due",
                number(&b)
            ));
        }
        n += 1;
        tick(&m);
    }
    c.client.lock().unwrap()[i] += n;
    Ok(payload(20 + i as u8, n))
}

async fn download(c: Arc<Callee>, m: Moved, i: usize, s: Arc<Served>) -> Result<Vec<u8>, Status> {
    let n = number(&s.request).unwrap_or(0);
    for k in 0..n {
        s.send(&payload(30 + i as u8, k)).await.map_err(status)?;
        tick(&m);
    }
    c.server.lock().unwrap()[i] += n;
    Ok(Vec::new())
}

async fn exchange(c: Arc<Callee>, m: Moved, i: usize, s: Arc<Served>) -> Result<Vec<u8>, Status> {
    while let Some(b) = s.recv().await.map_err(status)? {
        s.send(&b).await.map_err(status)?;
        tick(&m);
        c.bidi.lock().unwrap()[i] += 1;
    }
    Ok(Vec::new())
}
