//! The forget loop's chart knobs (W12, WO10 (f2); yaadgaar #1505, ADR-1918):
//! `graph.enqueue` is a schema-`required` boolean with no default in
//! `values.yaml`; `forgetLoop.intervalSeconds` (1..=3600) and
//! `forgetLoop.batchSize` (1..=500) are schema-`required` integers with
//! defaults of 60 and 100. The bounds are the binary's own
//! (`yadgar_wiki::forget`), pinned here by literals (ADR-0599).

use std::path::PathBuf;

use serde_json::{json, Value};
use yadgar_wiki::forget;

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

fn schema() -> Value {
    serde_json::from_str(&read("chart/values.schema.json")).expect("valid JSON")
}

#[test]
fn graph_enqueue_is_a_required_boolean_with_no_default() {
    let block = &schema()["properties"]["graph"];
    assert_eq!(block["required"], json!(["enqueue"]));
    assert_eq!(block["properties"]["enqueue"], json!({"type": "boolean"}));
    let values = read("chart/values.yaml");
    assert!(
        values.contains("\ngraph:\n  enqueue:\n"),
        "graph.enqueue is a null leaf: no default, and a block the chart-required-defaults scan reads"
    );
    let ci = read("chart/ci/values.yaml");
    assert!(
        ci.contains("\ngraph:\n  enqueue: false\n"),
        "CI renders mark-only"
    );
}

#[test]
fn the_loop_knobs_are_required_and_bounded_as_the_binary() {
    let block = &schema()["properties"]["forgetLoop"];
    assert_eq!(block["required"], json!(["intervalSeconds", "batchSize"]));
    assert_eq!(
        block["properties"]["intervalSeconds"],
        json!({"type": "integer", "minimum": forget::MIN_INTERVAL_SECS, "maximum": forget::MAX_INTERVAL_SECS})
    );
    assert_eq!(
        block["properties"]["batchSize"],
        json!({"type": "integer", "minimum": 1, "maximum": forget::MAX_BATCH})
    );
    assert_eq!(forget::MAX_INTERVAL_SECS, 3600, "the ceiling moved");
    assert_eq!(forget::MAX_BATCH, 500, "the cap moved");
    let values = read("chart/values.yaml");
    assert!(
        values.contains("\nforgetLoop:\n  intervalSeconds: 60\n  batchSize: 100\n"),
        "the defaults moved"
    );
}

#[test]
fn the_deployment_renders_the_three_variables() {
    let deployment = read("chart/templates/deployment.yaml");
    for (variable, value) in [
        (
            forget::ENQUEUE_VARIABLE,
            r#"{{ ternary "1" "0" (eq (toString .Values.graph.enqueue) "true") | quote }}"#,
        ),
        (
            forget::INTERVAL_VARIABLE,
            "{{ .Values.forgetLoop.intervalSeconds | int64 | quote }}",
        ),
        (
            forget::BATCH_VARIABLE,
            "{{ .Values.forgetLoop.batchSize | int64 | quote }}",
        ),
    ] {
        let rendered = format!("- name: {variable}\n              value: {value}");
        assert!(deployment.contains(&rendered), "{rendered}");
    }
    assert_eq!(forget::ENQUEUE_VARIABLE, "GRAPH_ENQUEUE");
    assert_eq!(
        forget::INTERVAL_VARIABLE,
        "WIKI_FORGET_LOOP_INTERVAL_SECONDS"
    );
    assert_eq!(forget::BATCH_VARIABLE, "WIKI_FORGET_LOOP_BATCH_SIZE");
}
