//! `ingress = "filetail"` blocks resolve to inputs from the document alone,
//! with no venue code.

#![cfg(feature = "filetail")]

use dz_adapter_core::ConnectionId;
use dz_ingress_core::Kind;
use dz_venue_composition::context::AdapterSection;
use dz_venue_composition::filetail::{open, FileTailInputs};
use dz_venue_composition::prometheus::{Encoder, Registry, TextEncoder};
use dz_venue_composition::{AdapterContext, ReplayConfig, Source, SourceRole};

/// An `[adapter]` section with nothing in it: the file-tail blocks need
/// nothing of the venue's.
struct Section {
    empty: toml::Table,
    replay: ReplayConfig,
}

impl AdapterSection for Section {
    fn kind(&self) -> &str {
        "a-venue"
    }
    fn upstream(&self) -> &toml::Table {
        &self.empty
    }
    fn credentials(&self) -> &toml::Table {
        &self.empty
    }
    fn replay(&self) -> &ReplayConfig {
        &self.replay
    }
}

/// The `[[source]]` blocks of a document, resolved as the runtime resolves
/// them: the name as the connection, the transport, the role, the table.
fn blocks_of(document: &str) -> Vec<Source> {
    let document: toml::Table = toml::from_str(document).expect("the document parses");
    document["source"]
        .as_array()
        .expect("[[source]] blocks")
        .iter()
        .map(|block| {
            let block = block.as_table().expect("a table");
            let name: &'static str = Box::leak(
                block["name"]
                    .as_str()
                    .expect("a name")
                    .to_string()
                    .into_boxed_str(),
            );
            Source {
                connection: ConnectionId::new(name),
                kind: kind(block["ingress"].as_str().expect("ingress")),
                role: SourceRole::resolve(block["role"].as_str().expect("role")).expect("a role"),
                upstream: block
                    .get("upstream")
                    .and_then(toml::Value::as_table)
                    .cloned()
                    .unwrap_or_default(),
                credentials: toml::Table::new(),
            }
        })
        .collect()
}

/// The transport a block names. `filetail` resolves, because this test links
/// the transport; the polled block stands for one the venue builds itself,
/// whose crate this test does not link, so it is looked up by token.
fn kind(token: &str) -> Kind {
    if token == "filetail" {
        return Kind::resolve(token).expect("linked through the `filetail` feature");
    }
    Kind::ALL
        .into_iter()
        .find(|kind| kind.as_token() == token)
        .expect("a token in the family")
}

fn opened(blocks: &[Source], ingress_kind: Option<Kind>) -> Result<FileTailInputs, String> {
    let section = Section {
        empty: toml::Table::new(),
        replay: ReplayConfig::default(),
    };
    let cx = AdapterContext::new(&section, ingress_kind, "test-venue", blocks, &[]);
    open(&cx).map_err(|error| error.to_string())
}

fn render(inputs: FileTailInputs) -> String {
    let registry = Registry::new();
    registry.register(inputs.collector).expect("registers");
    let mut out = Vec::new();
    TextEncoder::new()
        .encode(&registry.gather(), &mut out)
        .expect("encodes");
    String::from_utf8(out).expect("UTF-8")
}

const TWO_BLOCKS: &str = r#"
[[source]]
name    = "book-a"
ingress = "filetail"
role    = "primary"

[source.upstream]
path = "/srv/venue-node/book-a/hourly/{yyyy}{mm}{dd}/{H}"

[[source]]
name    = "catalogue"
ingress = "poll"
role    = "upstream-partition"

[[source]]
name    = "book-b"
ingress = "filetail"
role    = "upstream-partition"

[source.upstream]
path = "/srv/venue-node/book-b/hourly/{yyyy}{mm}{dd}/{H}"
"#;

#[test]
fn a_filetail_block_resolves_from_the_document_with_no_venue_code() {
    let blocks = blocks_of(TWO_BLOCKS);
    let tails = opened(&blocks, None).expect("opens");
    let names: Vec<&str> = tails
        .inputs
        .iter()
        .map(|input| input.connection().as_str())
        .collect();
    // In document order, and only the file-tail blocks: the polled one is the
    // venue's to build.
    assert_eq!(names, ["book-a", "book-b"]);
    let rendered = render(tails);
    for name in names {
        let line = format!("dz_ingress_filetail_lines_total{{connection=\"{name}\"}} 0");
        assert!(
            rendered.contains(&line),
            "`{line}` missing from:\n{rendered}"
        );
    }
}

#[test]
fn the_collector_renders_all_eleven_series_per_connection_at_zero() {
    let rendered = render(opened(&blocks_of(TWO_BLOCKS), None).expect("opens"));
    let series = [
        ("dz_ingress_filetail_bytes_read_total", "counter"),
        ("dz_ingress_filetail_lines_total", "counter"),
        ("dz_ingress_filetail_rotations_total", "counter"),
        ("dz_ingress_filetail_late_lines_total", "counter"),
        ("dz_ingress_filetail_abandoned_bytes_total", "counter"),
        ("dz_ingress_filetail_jumps_total", "counter"),
        ("dz_ingress_filetail_skipped_bytes_total", "counter"),
        ("dz_ingress_filetail_oversize_lines_total", "counter"),
        ("dz_ingress_filetail_slow_reads_total", "counter"),
        ("dz_ingress_filetail_lag_bytes", "gauge"),
        ("dz_ingress_filetail_lag_files", "gauge"),
    ];
    for (name, kind) in series {
        let type_line = format!("# TYPE {name} {kind}");
        assert!(rendered.contains(&type_line), "`{type_line}` missing");
        for connection in ["book-a", "book-b"] {
            let line = format!("{name}{{connection=\"{connection}\"}} 0");
            assert!(
                rendered.contains(&line),
                "`{line}` missing from:\n{rendered}"
            );
        }
    }
    let samples = rendered
        .lines()
        .filter(|line| line.starts_with("dz_ingress_filetail_"))
        .count();
    assert_eq!(samples, 22, "eleven series, two connections, nothing else");
}

#[test]
fn two_blocks_tailing_one_file_series_are_refused_naming_both() {
    let document = TWO_BLOCKS.replace("book-b/hourly", "book-a/hourly");
    let error = opened(&blocks_of(&document), None).expect_err("one series twice");
    assert!(error.contains("\"book-a\""), "{error}");
    assert!(error.contains("\"book-b\""), "{error}");
    assert!(error.contains("tail one file series"), "{error}");
}

#[test]
fn a_document_level_filetail_kind_with_no_block_is_refused() {
    let error = opened(&[], Some(Kind::FileTail)).expect_err("no block to tail");
    assert!(error.contains("[ingress] kind = \"filetail\""), "{error}");
    assert!(error.contains("[[source]]"), "{error}");
}

#[test]
fn a_table_the_transport_refuses_is_refused_naming_the_block_and_the_key() {
    let document = TWO_BLOCKS.replace(
        "[source.upstream]\npath = \"/srv/venue-node/book-b",
        "[source.upstream]\nmax_line = 5\npath = \"/srv/venue-node/book-b",
    );
    let error = opened(&blocks_of(&document), None).expect_err("an unknown key");
    assert!(error.contains("\"book-b\""), "{error}");
    assert!(error.contains("max_line"), "{error}");

    let document = TWO_BLOCKS.replace("/srv/venue-node/book-b/", "srv/venue-node/book-b/");
    let error = opened(&blocks_of(&document), None).expect_err("a relative path");
    assert!(error.contains("\"book-b\""), "{error}");
    assert!(error.contains("absolute"), "{error}");
}
