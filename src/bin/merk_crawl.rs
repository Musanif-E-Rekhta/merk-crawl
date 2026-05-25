//! Thin CLI wrapper over the merk admin GraphQL surface.
//!
//! Every subcommand is a single GraphQL POST against `/api/graphql`
//! with `Authorization: Bearer $MERK_ADMIN_TOKEN`. There is no direct
//! database access — the CLI uses the exact same auth + RBAC path
//! the admin web UI does.
//!
//! ```text
//! export MERK_API_URL=http://localhost:8000
//! export MERK_ADMIN_TOKEN=ey…
//!
//! merk-crawl source list
//! merk-crawl source upsert rekhta https://www.rekhta.org
//! merk-crawl source pause   rekhta
//! merk-crawl source resume  rekhta
//! merk-crawl run start      rekhta --query queries/ghalib.json
//! merk-crawl run list       --kind rekhta
//! merk-crawl run cancel     <run-id>
//! merk-crawl target list    --kind rekhta --status downloaded
//! merk-crawl target requeue <target-id>
//! merk-crawl target takedown <target-id>
//! merk-crawl target blacklist <target-id> --reason "rights cleared invalid"
//! ```

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use serde_json::{Value, json};

#[derive(Parser)]
#[command(name = "merk-crawl", version, about = "Crawler admin CLI")]
struct Cli {
    /// Base URL of the merk server.
    #[arg(long, env = "MERK_API_URL", default_value = "http://localhost:8000")]
    api: String,
    /// Admin bearer token (JWT).
    #[arg(long, env = "MERK_ADMIN_TOKEN")]
    token: String,
    /// Print the raw GraphQL JSON instead of the pretty table.
    #[arg(long)]
    raw: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Source {
        #[command(subcommand)]
        action: SourceCmd,
    },
    Run {
        #[command(subcommand)]
        action: RunCmd,
    },
    Target {
        #[command(subcommand)]
        action: TargetCmd,
    },
}

#[derive(Subcommand)]
enum SourceCmd {
    List,
    Upsert {
        kind: String,
        base_url: String,
        #[arg(long)]
        disabled: bool,
    },
    Pause {
        kind: String,
    },
    Resume {
        kind: String,
    },
}

#[derive(Subcommand)]
enum RunCmd {
    /// Launch a run. `query` is a path to a JSON file; absent = `{}`.
    Start {
        kind: String,
        #[arg(long)]
        query: Option<PathBuf>,
    },
    List {
        #[arg(long)]
        kind: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: i64,
    },
    Cancel {
        id: String,
    },
}

#[derive(Subcommand)]
enum TargetCmd {
    List {
        #[arg(long)]
        kind: Option<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },
    Get {
        id: String,
    },
    Requeue {
        id: String,
    },
    Takedown {
        id: String,
    },
    Blacklist {
        id: String,
        #[arg(long)]
        reason: String,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    load_dotenv();
    let cli = Cli::parse();
    match dispatch(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

/// Walk up from cwd looking for `.env.local`; load the first one
/// found, then fall back to a plain `.env`. Mirrors the convention
/// used by `merk-migrations`'s `migrate` binary so `MERK_API_URL`
/// and `MERK_ADMIN_TOKEN` come from the same workspace-root file as
/// everything else.
fn load_dotenv() {
    let mut dir = std::env::current_dir().ok();
    while let Some(d) = dir {
        let f = d.join(".env.local");
        if f.exists() {
            let _ = dotenvy::from_path(&f);
            break;
        }
        dir = d.parent().map(std::path::Path::to_path_buf);
    }
    let _ = dotenvy::dotenv();
}

async fn dispatch(cli: Cli) -> Result<(), String> {
    match &cli.cmd {
        Cmd::Source { action } => match action {
            SourceCmd::List => {
                let body = gql_query(
                    "query { crawlSources { id kind baseUrl enabled paused } }",
                    json!({}),
                );
                run_and_print(&cli, body, "crawlSources").await
            }
            SourceCmd::Upsert {
                kind,
                base_url,
                disabled,
            } => {
                let body = gql_query(
                    "mutation($i: UpsertCrawlSourceInput!) { \
                       upsertCrawlSource(input: $i) { id kind baseUrl enabled paused } }",
                    json!({"i": {"kind": kind, "baseUrl": base_url, "enabled": !disabled}}),
                );
                run_and_print(&cli, body, "upsertCrawlSource").await
            }
            SourceCmd::Pause { kind } => {
                set_paused(&cli, kind, true).await
            }
            SourceCmd::Resume { kind } => {
                set_paused(&cli, kind, false).await
            }
        },
        Cmd::Run { action } => match action {
            RunCmd::Start { kind, query } => {
                let q_str = match query {
                    Some(p) => std::fs::read_to_string(p)
                        .map_err(|e| format!("read {}: {e}", p.display()))?,
                    None => "{}".into(),
                };
                let body = gql_query(
                    "mutation($k: String!, $q: String) { startCrawlRun(kind: $k, query: $q) }",
                    json!({"k": kind, "q": q_str}),
                );
                run_and_print(&cli, body, "startCrawlRun").await
            }
            RunCmd::List { kind, limit } => {
                let body = gql_query(
                    "query($k: String, $l: Int) { \
                       crawlRuns(sourceKind: $k, limit: $l) { \
                         id sourceKind status startedAt finishedAt \
                         candidatesSeen candidatesSkipped \
                         targetsDownloaded targetsHandedOff } }",
                    json!({"k": kind, "l": limit}),
                );
                run_and_print(&cli, body, "crawlRuns").await
            }
            RunCmd::Cancel { id } => {
                let body = gql_query(
                    "mutation($id: String!) { cancelCrawlRun(id: $id) }",
                    json!({"id": id}),
                );
                run_and_print(&cli, body, "cancelCrawlRun").await
            }
        },
        Cmd::Target { action } => match action {
            TargetCmd::List {
                kind,
                status,
                limit,
            } => {
                let body = gql_query(
                    "query($k: String, $s: String, $l: Int) { \
                       crawlTargets(sourceKind: $k, status: $s, limit: $l) { \
                         id sourceUrl status skipReason titleRaw authorNameRaw \
                         ingestJobId bookId } }",
                    json!({"k": kind, "s": status, "l": limit}),
                );
                run_and_print(&cli, body, "crawlTargets").await
            }
            TargetCmd::Get { id } => {
                let body = gql_query(
                    "query($id: String!) { \
                       crawlTarget(id: $id) { \
                         id sourceUrl pdfUrl pdfSha256 status skipReason \
                         titleRaw authorNameRaw ingestJobId bookId takedownAt attempts } }",
                    json!({"id": id}),
                );
                run_and_print(&cli, body, "crawlTarget").await
            }
            TargetCmd::Requeue { id } => {
                let body = gql_query(
                    "mutation($id: String!) { requeueCrawlTarget(id: $id) }",
                    json!({"id": id}),
                );
                run_and_print(&cli, body, "requeueCrawlTarget").await
            }
            TargetCmd::Takedown { id } => {
                let body = gql_query(
                    "mutation($id: String!) { recordTakedown(id: $id) }",
                    json!({"id": id}),
                );
                run_and_print(&cli, body, "recordTakedown").await
            }
            TargetCmd::Blacklist { id, reason } => {
                let body = gql_query(
                    "mutation($id: String!, $r: String!) { \
                       blacklistCrawlTarget(id: $id, reason: $r) }",
                    json!({"id": id, "r": reason}),
                );
                run_and_print(&cli, body, "blacklistCrawlTarget").await
            }
        },
    }
}

async fn set_paused(cli: &Cli, kind: &str, paused: bool) -> Result<(), String> {
    let body = gql_query(
        "mutation($k: String!, $p: Boolean!) { setCrawlSourcePaused(kind: $k, paused: $p) }",
        json!({"k": kind, "p": paused}),
    );
    run_and_print(cli, body, "setCrawlSourcePaused").await
}

fn gql_query(q: &str, variables: Value) -> Value {
    json!({"query": q, "variables": variables})
}

async fn run_and_print(cli: &Cli, body: Value, top: &str) -> Result<(), String> {
    let url = format!("{}/api/graphql", cli.api.trim_end_matches('/'));
    let resp = reqwest::Client::new()
        .post(&url)
        .bearer_auth(&cli.token)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("POST {url}: {e}"))?;
    let status = resp.status();
    let v: Value = resp.json().await.map_err(|e| format!("decode: {e}"))?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {v}"));
    }
    if let Some(errs) = v.get("errors") {
        return Err(format!("GraphQL: {errs}"));
    }
    let data = v
        .get("data")
        .and_then(|d| d.get(top))
        .cloned()
        .unwrap_or(Value::Null);
    if cli.raw {
        println!("{}", serde_json::to_string_pretty(&data).unwrap_or_default());
    } else {
        print_pretty(&data);
    }
    Ok(())
}

fn print_pretty(v: &Value) {
    match v {
        Value::Array(rows) if rows.is_empty() => {
            println!("(no rows)");
        }
        Value::Array(rows) => {
            for (i, row) in rows.iter().enumerate() {
                if i > 0 {
                    println!("---");
                }
                print_object(row);
            }
        }
        Value::Object(_) => print_object(v),
        other => println!("{other}"),
    }
}

fn print_object(v: &Value) {
    let Value::Object(map) = v else {
        println!("{v}");
        return;
    };
    let key_width = map.keys().map(|k| k.len()).max().unwrap_or(0);
    for (k, val) in map {
        let pretty = match val {
            Value::Null => "—".to_string(),
            Value::String(s) => s.clone(),
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.to_string(),
            other => other.to_string(),
        };
        println!("  {k:<width$}  {pretty}", width = key_width);
    }
}
