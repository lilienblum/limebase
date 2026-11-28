use std::io::Write;

use anyhow::{Result, bail, ensure};
use libsql_hrana::proto as p;
use serde_json::json;

use crate::{DatabaseTarget, env_setting};

pub(super) async fn query(
    sql: String,
    target: DatabaseTarget,
    url: Option<reqwest::Url>,
) -> Result<()> {
    let result = match url {
        Some(url) => {
            let url = match &target.database {
                Some(name) => name.member_url(&url)?,
                None => url,
            };
            remote_query(url, sql).await?
        }
        None => {
            limebase::sql::query_once(
                target
                    .open()?
                    .with_paged_checkpoints()
                    .with_cleanup_tracking(),
                sql,
            )
            .await?
        }
    };
    let columns: Vec<_> = result.cols.into_iter().map(|c| c.name).collect();
    let rows: Vec<Vec<_>> = result
        .rows
        .into_iter()
        .map(|row| {
            row.values
                .into_iter()
                .map(|value| match value {
                    p::Value::Null | p::Value::None => serde_json::Value::Null,
                    p::Value::Integer { value } => json!(value),
                    p::Value::Float { value } => json!(value),
                    p::Value::Text { value } => json!(&*value),
                    p::Value::Blob { .. } => json!(value),
                })
                .collect()
        })
        .collect();
    let mut out = std::io::stdout().lock();
    serde_json::to_writer(
        &mut out,
        &json!({ "columns": columns, "rows": rows, "affected_rows": result.affected_row_count }),
    )?;
    writeln!(out)?;
    Ok(())
}

async fn remote_query(mut url: reqwest::Url, sql: String) -> Result<p::StmtResult> {
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "expected an HTTP(S) database base URL"
    );
    url.path_segments_mut()
        .unwrap()
        .pop_if_empty()
        .extend(["v1", "pipeline"]);
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()?;
    let requests = vec![
        p::StreamRequest::Execute(p::ExecuteStreamReq {
            stmt: p::Stmt::new(sql, true),
        }),
        p::StreamRequest::GetAutocommit(p::GetAutocommitStreamReq {}),
        p::StreamRequest::Close(p::CloseStreamReq {}),
    ];
    let response = client
        .post(url)
        .bearer_auth(env_setting("LIMEBASE_AUTH_TOKEN")?)
        .json(&p::PipelineReqBody {
            baton: None,
            requests,
        })
        .send()
        .await?;
    if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE
        && let Some(receipt) = local_commit_receipt(response.headers())
    {
        bail!(
            "HTTP 503. Local commit succeeded (revision {}, ID {}). Bucket confirmation is unavailable. Check the transaction before retrying.",
            receipt.revision,
            receipt.id
        );
    }
    let response = response
        .error_for_status()?
        .json::<p::PipelineRespBody>()
        .await?;
    let mut results = response.results.into_iter();
    let statement = match results.next() {
        Some(p::StreamResult::Ok {
            response: p::StreamResponse::Execute(done),
        }) => done.result,
        Some(p::StreamResult::Error { error }) => bail!("{}: {}", error.code, error.message),
        _ => bail!("missing execute result"),
    };
    ensure!(
        matches!(results.next(), Some(p::StreamResult::Ok { response: p::StreamResponse::GetAutocommit(state) }) if state.is_autocommit),
        "query expects one autocommit statement"
    );
    ensure!(
        matches!(
            results.next(),
            Some(p::StreamResult::Ok {
                response: p::StreamResponse::Close(_)
            })
        ),
        "invalid close response"
    );
    Ok(statement)
}

fn local_commit_receipt(headers: &reqwest::header::HeaderMap) -> Option<limebase::Receipt> {
    let value = |name: &'static str| headers.get(name)?.to_str().ok();
    Some(limebase::Receipt {
        revision: value("x-limebase-commit-revision")?.parse().ok()?,
        id: value("x-limebase-commit-id")?.parse().ok()?,
    })
}
