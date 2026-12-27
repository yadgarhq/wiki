//! The secret scan on every write (plans/the-wiki-module.md, W5, "Secret
//! scan"; ADR-1672, ADR-1702 QQ6; plans/the-secret-scan-crate.md, "The
//! refusal" and "Fields each consumer scans").
//!
//! The REAL handlers over the fake `wiki-db` and the D51 `TagStub`. `FLAGGED`
//! is `fixtures::flagged()`: a GitHub token in a sentence, rule `github-pat`.
//! Each refusal is pinned by its LITERAL prefix, so a rewritten token reds
//! here, and by the absence of the flagged text from the message.

mod support;

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::MetricKind;
use support::fake_db::{rig, Rig};
use support::req::{create_with, edit, patch};
use tonic::{Code, Request, Status};
use yadgar_secret_scan::fixtures;
use yadgar_wiki::pb::yadgar::wikiapi::v1 as api;
use yadgar_wiki::pb::yadgar::wikiapi::v1::wiki_service_server::WikiService;
use yadgar_wiki::scan;

const PAGE: &str = "yadgar:wiki:0190-a";

fn flagged() -> String {
    fixtures::flagged()
}

/// The GitHub token inside `FLAGGED`, for the fields too short for the
/// sentence.
fn token() -> String {
    flagged()
        .split_whitespace()
        .find(|w| w.starts_with("ghp_"))
        .expect("the fixture holds a token")
        .to_string()
}

/// The refusal for `FLAGGED` in `field`, up to the byte range.
fn detected(field: &str) -> String {
    format!("SECRET_DETECTED: field {field} matches secret rule github-pat at bytes ")
}

/// The refusal is `INVALID_ARGUMENT`, starts with the crate's token for
/// `field`, and never repeats the flagged text.
fn assert_refused(refused: &Status, field: &str) {
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    assert!(
        refused.message().starts_with(&detected(field)),
        "{refused:?}"
    );
    assert!(!refused.message().contains(&flagged()), "{refused:?}");
    assert!(!refused.message().contains("ghp_"), "{refused:?}");
}

async fn create(rig: &Rig, request: api::CreateWikiPageRequest) -> Result<(), Status> {
    rig.wiki
        .create_wiki_page(Request::new(request))
        .await
        .map(|_| ())
}

async fn edit_of(rig: &Rig, request: api::EditWikiPageRequest) -> Result<(), Status> {
    rig.wiki
        .edit_wiki_page(Request::new(request))
        .await
        .map(|_| ())
}

/// W5 (ADR-1672): `CreateWikiPage` with `FLAGGED` in `content`, or in
/// `title`: `INVALID_ARGUMENT` starting `SECRET_DETECTED:`, not containing
/// `FLAGGED`, and neither TagStub nor DbStub receives a call.
#[tokio::test]
async fn a_create_with_a_secret_in_content_or_title_is_refused_before_any_call() {
    for field in ["content", "title"] {
        let rig = rig().await;
        let mut request = create_with("the body", &["ops"], "k1");
        match field {
            "content" => request.content = flagged(),
            _ => request.title = flagged(),
        }

        let refused = create(&rig, request).await.expect_err("flagged");

        assert_refused(&refused, field);
        assert_eq!(rig.db.calls(), 0, "{field}");
        assert!(rig.stub.calls().is_empty(), "{field}");
    }
}

/// The other scanned create fields, in the crate plan's list: `name`,
/// `category` and each link are scanned too.
#[tokio::test]
async fn a_create_scans_name_category_and_each_link() {
    for field in ["name", "category", "links[1]"] {
        let rig = rig().await;
        let mut request = create_with("the body", &[], "k1");
        match field {
            "name" => request.name = flagged(),
            // The token alone: the sentence is over category's 64.
            "category" => request.category = token(),
            _ => request.links = vec!["yadgar:task:1".into(), format!("yadgar:note:{}", token())],
        }

        let refused = create(&rig, request).await.expect_err("flagged");

        assert_eq!(
            refused.code(),
            Code::InvalidArgument,
            "{field}: {refused:?}"
        );
        assert!(
            refused
                .message()
                .starts_with(&format!("SECRET_DETECTED: field {field} ")),
            "{field}: {refused:?}"
        );
        assert_eq!(rig.db.calls(), 0, "{field}");
    }
}

/// W5: `EditWikiPage` with mask `["content"]` and `FLAGGED` in `content`, or
/// a patch whose `new` holds `FLAGGED`: `INVALID_ARGUMENT` starting
/// `SECRET_DETECTED:`, and DbStub receives no call at all.
#[tokio::test]
async fn an_edit_with_a_secret_in_content_or_in_a_patch_new_is_refused_before_any_call() {
    let rig = rig().await;
    let mut content = edit(PAGE, 4, &["content"]);
    content.content = flagged();
    let refused = edit_of(&rig, content).await.expect_err("flagged content");
    assert_refused(&refused, "content");

    let refused = edit_of(&rig, patch(PAGE, 4, "alpha", &flagged(), 1))
        .await
        .expect_err("flagged new");
    assert_refused(&refused, "patch.new");

    assert_eq!(rig.db.calls(), 0, "no LookupWrite, no read, no write");
    assert!(rig.stub.calls().is_empty());
}

/// W5: a patch whose `old` and `new` hold no flagged text, but whose result
/// holds `FLAGGED` across the edge of the replaced text, is refused the same
/// way after the `GetWikiPage` read, and DbStub receives no `UpdateWikiPage`.
#[tokio::test]
async fn a_secret_formed_across_the_edge_of_the_patch_is_refused_after_the_read() {
    let rig = rig().await;
    let whole = flagged();
    let cut = whole.find("ghp_").expect("the token") + 8;
    let stored = format!("{}QQ{}", &whole[..cut], &whole[cut..]);
    rig.db.seed(PAGE, 4, &stored, &[]);

    let refused = edit_of(&rig, patch(PAGE, 4, "QQ", "", 1))
        .await
        .expect_err("the result holds the token");

    assert_refused(&refused, "content");
    assert_eq!(rig.db.gets().len(), 1, "refused after the read");
    assert!(rig.db.updates().is_empty(), "no UpdateWikiPage");
}

/// W5 (ADR-1672, ADR-1702 QQ6): `CreateWikiPage` or `EditWikiPage(mask
/// ["tags"])` with `FLAGGED` as one of `tags`: `INVALID_ARGUMENT` starting
/// `SECRET_DETECTED:`, and neither TagStub nor DbStub receives a call.
#[tokio::test]
async fn a_secret_tag_is_refused_before_resolve_tags() {
    let rig = rig().await;
    let refused = create(&rig, create_with("the body", &["ops", &flagged()], "k1"))
        .await
        .expect_err("a flagged tag on create");
    assert_refused(&refused, "tags[1]");

    let mut tags = edit(PAGE, 4, &["tags"]);
    tags.tags = vec![flagged()];
    let refused = edit_of(&rig, tags)
        .await
        .expect_err("a flagged tag on edit");
    assert_refused(&refused, "tags[0]");

    assert_eq!(rig.db.calls(), 0);
    assert!(rig.stub.calls().is_empty(), "no PROPOSED tag is added");
}

/// An edit scans only the fields its mask writes: `FLAGGED` in an unmasked
/// `content` is not stored, so it is not scanned, and the title edit runs.
#[tokio::test]
async fn an_edit_scans_only_the_fields_its_mask_writes() {
    let rig = rig().await;
    rig.db.seed(PAGE, 4, "body", &[]);
    let mut title = edit(PAGE, 4, &["title"]);
    title.title = "T2".into();
    title.content = flagged();

    edit_of(&rig, title).await.expect("content is not written");

    assert_eq!(rig.db.updates().len(), 1);
}

/// The crate's benign corpus is written: a lookalike is not a secret.
#[tokio::test]
async fn benign_text_is_written() {
    for (i, text) in fixtures::benign().into_iter().enumerate() {
        let rig = rig().await;
        create(&rig, create_with(&text, &[], &format!("k{i}")))
            .await
            .unwrap_or_else(|e| panic!("benign text {i} was refused: {e:?}"));
    }
}

/// A large write (over 16,384 bytes) is scanned off the runtime, with the
/// same refusal.
#[tokio::test]
async fn a_large_write_is_scanned_off_the_runtime_with_the_same_refusal() {
    let rig = rig().await;
    let content = format!("{}{}", "a ".repeat(20_000), flagged());

    let refused = create(&rig, create_with(&content, &[], "k1"))
        .await
        .expect_err("flagged");

    assert_refused(&refused, "content");
}

/// Each refusal counts once on `yadgar_wiki_secret_scan_refusals_total`,
/// labelled by rule and token (the crate plan, "False positives" 5).
#[test]
fn each_refusal_counts_once_by_rule_and_token() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        runtime.block_on(async {
            let rig = rig().await;
            let _ = create(&rig, create_with(&flagged(), &[], "k1")).await;
        });
    });
    let counted: Vec<_> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, _, _, _)| {
            key.kind() == MetricKind::Counter && key.key().name() == scan::REFUSALS
        })
        .collect();
    assert_eq!(counted.len(), 1, "{counted:?}");
    let (key, _, _, value) = &counted[0];
    let labels: Vec<(String, String)> = key
        .key()
        .labels()
        .map(|l| (l.key().to_string(), l.value().to_string()))
        .collect();
    assert_eq!(
        labels,
        [
            ("rule".to_string(), "github-pat".to_string()),
            ("token".to_string(), "SECRET_DETECTED".to_string())
        ]
    );
    assert_eq!(value, &DebugValue::Counter(1));
    assert_eq!(scan::REFUSALS, "yadgar_wiki_secret_scan_refusals_total");
}

/// The chart's `secretScan.deadlineMs` is the knob the binary reads:
/// required, 1..=59000, default 1000, rendered as
/// `WIKI_SECRET_SCAN_DEADLINE_MS`.
#[test]
fn the_chart_knob_matches_the_binary() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let schema: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(root.join("chart/values.schema.json")).expect("the schema"),
    )
    .expect("valid JSON");
    let block = &schema["properties"]["secretScan"];
    assert_eq!(block["required"], serde_json::json!(["deadlineMs"]));
    let leaf = &block["properties"]["deadlineMs"];
    let max = u64::try_from(scan::max_deadline().as_millis()).expect("fits");
    assert_eq!(
        leaf,
        &serde_json::json!({"type": "integer", "minimum": 1, "maximum": max})
    );
    assert_eq!(max, 59_000, "the ceiling moved");

    let values = std::fs::read_to_string(root.join("chart/values.yaml")).expect("values");
    assert!(
        values.contains("\nsecretScan:\n  deadlineMs: 1000\n"),
        "the default moved"
    );
    assert_eq!(scan::DEADLINE_CHART_KEY, "secretScan.deadlineMs");
    assert_eq!(scan::DEADLINE_VARIABLE, "WIKI_SECRET_SCAN_DEADLINE_MS");
    let deployment =
        std::fs::read_to_string(root.join("chart/templates/deployment.yaml")).expect("template");
    assert!(deployment.contains(
        "- name: WIKI_SECRET_SCAN_DEADLINE_MS\n              value: {{ .Values.secretScan.deadlineMs | int64 | quote }}"
    ));
}
