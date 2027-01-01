//! The forget loop, mark-only half (wiki plan W12 and WO10 (f2) as amended by
//! docs#411; ADR-1918, yaadgaar #1505).
//!
//! While `graph.enqueue` is false, each tick lists the tombstones whose forget
//! marker is unset (`ListPendingForgets`, page size `B`) and records each
//! marker (`RecordForgetEnqueued`), so W11's sweep can erase them, and it
//! enqueues nothing. The enqueue arm waits for graph's allow-list (#1017), so
//! `graph.enqueue` true refuses the boot.
//!
//! `FakeDb` is the plan's `DbStub`; `FakeQueue` is its `QueueStub`.

mod support;

use std::time::Duration;

use support::fake_queue::producer;
use tonic::Code;
use yadgar_wiki::forget::{self, ForgetLoop, Mode, Tick};

fn mark_only(batch: u32) -> ForgetLoop {
    ForgetLoop {
        mode: Mode::MarkOnly,
        interval: Duration::from_secs(60),
        batch,
    }
}

fn tombstones(db: &support::fake_db::FakeDb, n: usize) -> Vec<String> {
    (0..n)
        .map(|i| {
            let id = format!("yadgar:wiki:t{i:02}");
            db.tombstone(&id, 3);
            id
        })
        .collect()
}

#[tokio::test]
async fn a_mark_only_tick_records_every_listed_marker_and_enqueues_nothing() {
    let p = producer().await;
    let ids = tombstones(&p.db, 3);

    let tick = p.wiki.forget_tick(&mark_only(100)).await;

    assert_eq!(
        tick,
        Tick {
            listed: 3,
            marked: 3,
            failed: 0
        }
    );
    assert_eq!(p.db.marked(), ids);
    let lists = p.db.pending_lists();
    assert_eq!(lists.len(), 1);
    assert_eq!(lists[0].page_size, 100, "the page size is the batch B");
    assert!(lists[0].page_token.is_empty());
    let records = p.db.records();
    assert_eq!(records.len(), 3);
    assert!(records.iter().all(|r| r.version == 3), "the listed version");
    assert!(p.queue.enqueued().is_empty(), "mark-only enqueues nothing");
}

#[tokio::test]
async fn one_tick_marks_at_most_b_and_the_next_tick_the_rest() {
    let p = producer().await;
    let b = 2;
    let ids = tombstones(&p.db, b as usize + 3);

    let first = p.wiki.forget_tick(&mark_only(b)).await;
    assert_eq!(first.marked, 2);
    assert_eq!(p.db.marked(), ids[..2]);
    let second = p.wiki.forget_tick(&mark_only(b)).await;
    assert_eq!(second.marked, 2);
    let third = p.wiki.forget_tick(&mark_only(b)).await;
    assert_eq!(third.marked, 1);
    assert_eq!(p.db.marked(), ids);
    let fourth = p.wiki.forget_tick(&mark_only(b)).await;
    assert_eq!(
        fourth,
        Tick::default(),
        "a set marker is never listed again"
    );
}

#[tokio::test]
async fn a_marker_write_that_fails_is_retried_by_a_later_tick() {
    let p = producer().await;
    let ids = tombstones(&p.db, 2);
    p.db.fail("RecordForgetEnqueued", Code::Unavailable, "down");

    let tick = p.wiki.forget_tick(&mark_only(100)).await;
    assert_eq!(
        tick,
        Tick {
            listed: 2,
            marked: 0,
            failed: 2
        },
        "one failure does not stop the rest of the batch"
    );
    assert_eq!(p.db.records().len(), 2);
    assert!(p.db.marked().is_empty());

    p.db.heal("RecordForgetEnqueued");
    let later = p.wiki.forget_tick(&mark_only(100)).await;
    assert_eq!(later.marked, 2);
    assert_eq!(p.db.marked(), ids);
}

#[tokio::test]
async fn a_list_that_fails_records_nothing() {
    let p = producer().await;
    tombstones(&p.db, 2);
    p.db.fail(
        "ListPendingForgets",
        Code::PermissionDenied,
        "not wiki-caller",
    );

    let tick = p.wiki.forget_tick(&mark_only(100)).await;
    assert_eq!(
        tick,
        Tick {
            listed: 0,
            marked: 0,
            failed: 1
        }
    );
    assert!(p.db.records().is_empty());
}

#[tokio::test]
async fn the_loop_ticks_every_interval() {
    let p = producer().await;
    tombstones(&p.db, 1);
    let config = ForgetLoop {
        mode: Mode::MarkOnly,
        interval: Duration::from_millis(50),
        batch: 10,
    };
    let task = tokio::spawn(forget::run(p.wiki.clone(), config));
    tokio::time::sleep(Duration::from_millis(400)).await;
    task.abort();
    assert!(
        p.db.pending_lists().len() >= 3,
        "a 50 ms interval ticks several times in 400 ms: {}",
        p.db.pending_lists().len()
    );
    assert_eq!(p.db.marked().len(), 1);
    assert!(p.queue.enqueued().is_empty());
}

fn env<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |key| {
        vars.iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| (*v).to_string())
    }
}

const GOOD: [(&str, &str); 3] = [
    ("GRAPH_ENQUEUE", "0"),
    ("WIKI_FORGET_LOOP_INTERVAL_SECONDS", "60"),
    ("WIKI_FORGET_LOOP_BATCH_SIZE", "100"),
];

fn with(key: &'static str, value: &'static str) -> Vec<(&'static str, &'static str)> {
    GOOD.iter()
        .map(|(k, v)| if *k == key { (*k, value) } else { (*k, *v) })
        .collect()
}

fn without(key: &str) -> Vec<(&'static str, &'static str)> {
    GOOD.iter().copied().filter(|(k, _)| *k != key).collect()
}

#[test]
fn graph_enqueue_off_reads_as_mark_only() {
    let config = ForgetLoop::from_lookup(env(&GOOD)).expect("good");
    assert_eq!(config, mark_only(100));
}

#[test]
fn graph_enqueue_on_is_refused_until_the_enqueue_arm_is_built() {
    let why = ForgetLoop::from_lookup(env(&with("GRAPH_ENQUEUE", "1"))).expect_err("on");
    assert!(why.contains("GRAPH_ENQUEUE"), "{why}");
    assert!(why.contains("graph.enqueue"), "{why}");
    assert!(why.contains("1017"), "{why}");
}

#[test]
fn every_knob_is_required_and_named() {
    for key in [
        "GRAPH_ENQUEUE",
        "WIKI_FORGET_LOOP_INTERVAL_SECONDS",
        "WIKI_FORGET_LOOP_BATCH_SIZE",
    ] {
        let why = ForgetLoop::from_lookup(env(&without(key))).expect_err(key);
        assert!(why.contains(key), "{why}");
        let empty = ForgetLoop::from_lookup(env(&with(key, ""))).expect_err(key);
        assert!(empty.contains(key), "{empty}");
    }
    let yes = ForgetLoop::from_lookup(env(&with("GRAPH_ENQUEUE", "true"))).expect_err("true");
    assert!(yes.contains("GRAPH_ENQUEUE"), "{yes}");
}

#[test]
fn the_knob_bounds_are_the_chart_bounds() {
    for (key, bad) in [
        ("WIKI_FORGET_LOOP_INTERVAL_SECONDS", "0"),
        ("WIKI_FORGET_LOOP_INTERVAL_SECONDS", "3601"),
        ("WIKI_FORGET_LOOP_INTERVAL_SECONDS", "x"),
        ("WIKI_FORGET_LOOP_BATCH_SIZE", "0"),
        ("WIKI_FORGET_LOOP_BATCH_SIZE", "501"),
    ] {
        let why = ForgetLoop::from_lookup(env(&with(key, bad))).expect_err(bad);
        assert!(why.contains(key), "{why}");
    }
    for (key, good) in [
        ("WIKI_FORGET_LOOP_INTERVAL_SECONDS", "1"),
        ("WIKI_FORGET_LOOP_INTERVAL_SECONDS", "3600"),
        ("WIKI_FORGET_LOOP_BATCH_SIZE", "1"),
        ("WIKI_FORGET_LOOP_BATCH_SIZE", "500"),
    ] {
        ForgetLoop::from_lookup(env(&with(key, good))).expect(good);
    }
    assert_eq!(forget::MIN_INTERVAL_SECS, 1);
    assert_eq!(forget::MAX_INTERVAL_SECS, 3600);
    assert_eq!(forget::MAX_BATCH, 500, "wiki-db's page cap");
}
