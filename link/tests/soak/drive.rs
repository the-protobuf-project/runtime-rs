//! The sending side of the workload: every publish, call and stream of the plan from
//! one link to its peer, which has installed the serving side.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use link::program::Link;
use tokio::task::JoinSet;

use crate::plan::{self, Plan, payload};

type Moved = Arc<AtomicU64>;
type Res = Result<(), String>;

fn tick(m: &Moved) {
    m.fetch_add(1, Ordering::Relaxed);
}

fn e<E: std::fmt::Display>(what: &str) -> impl FnOnce(E) -> String + '_ {
    move |x| format!("{what}: {x}")
}

/// Runs the plan from `from`; the errors, if any, are one line each.
pub async fn drive(from: Arc<dyn Link>, p: Plan, moved: Moved) -> Vec<String> {
    let mut set = JoinSet::new();
    for i in 0..4 {
        set.spawn(publish(from.clone(), i, p.pubs, moved.clone()));
        set.spawn(call(from.clone(), i, p.calls, moved.clone()));
    }
    for k in 0..2 {
        set.spawn(upload(from.clone(), k, p.client, moved.clone()));
        set.spawn(download(from.clone(), k, p.server, moved.clone()));
        set.spawn(exchange(from.clone(), k, p.bidi, moved.clone()));
    }
    let mut errs = Vec::new();
    while let Some(r) = set.join_next().await {
        match r {
            Ok(Ok(())) => {}
            Ok(Err(s)) => errs.push(s),
            Err(j) => errs.push(format!("task: {j}")),
        }
    }
    errs
}

async fn publish(l: Arc<dyn Link>, i: usize, n: usize, m: Moved) -> Res {
    for k in 0..n {
        l.publish(plan::topic(i), &payload(i as u8, k))
            .await
            .map_err(e("publish"))?;
        tick(&m);
    }
    Ok(())
}

async fn call(l: Arc<dyn Link>, i: usize, n: usize, m: Moved) -> Res {
    for k in 0..n {
        let want = payload(i as u8, k);
        let got = l.call(plan::call(i), &want).await.map_err(e("call"))?;
        if got != want {
            return Err("a reply came back changed".into());
        }
        tick(&m);
    }
    Ok(())
}

async fn upload(l: Arc<dyn Link>, k: usize, n: usize, m: Moved) -> Res {
    let s = l
        .open_stream(plan::client(k), &[])
        .await
        .map_err(e("client stream"))?;
    for i in 0..n {
        s.send(&payload(10 + k as u8, i))
            .await
            .map_err(e("client stream send"))?;
        tick(&m);
    }
    s.close_send().await.map_err(e("client stream end"))?;
    let got = s.result().await.map_err(e("client stream result"))?;
    if got != payload(20 + k as u8, n) {
        return Err("the reply of the client stream is wrong".into());
    }
    Ok(())
}

async fn download(l: Arc<dyn Link>, k: usize, n: usize, m: Moved) -> Res {
    let s = l
        .open_stream(plan::server(k), &payload(0, n))
        .await
        .map_err(e("server stream"))?;
    let mut next = 0;
    while let Some(got) = s.recv().await.map_err(e("server stream recv"))? {
        if got != payload(30 + k as u8, next) {
            return Err("an item of the server stream is out of order".into());
        }
        next += 1;
        tick(&m);
    }
    if next != n {
        return Err("the server stream ended early".into());
    }
    Ok(())
}

async fn exchange(l: Arc<dyn Link>, k: usize, n: usize, m: Moved) -> Res {
    let s = Arc::new(
        l.open_stream(plan::bidi(k), &[])
            .await
            .map_err(e("bidi stream"))?,
    );
    let sender = {
        let (s, m) = (s.clone(), m.clone());
        tokio::spawn(async move {
            for i in 0..n {
                s.send(&payload(40 + k as u8, i))
                    .await
                    .map_err(e("bidi send"))?;
                tick(&m);
            }
            s.close_send().await.map_err(e("bidi end"))
        })
    };
    let mut next = 0;
    while let Some(got) = s.recv().await.map_err(e("bidi recv"))? {
        if got != payload(40 + k as u8, next) {
            return Err("an echo of the bidi stream is out of order".into());
        }
        next += 1;
        tick(&m);
    }
    sender.await.map_err(e("bidi sender"))??;
    if next != n {
        return Err("the bidi stream ended early".into());
    }
    Ok(())
}
