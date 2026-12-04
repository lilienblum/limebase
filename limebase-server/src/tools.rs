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
            let url = sql_url(url, target.database.as_ref())?;
            remote_query(url, sql).await?
        }
        None => {
            let connection = target.connect()?;
            match &connection.backend {
                crate::Backend::Local(_) => {
                    limebase::sql::query_once(
                        connection
                            .database(target.local_path(), Some(&target.name()))
                            .await?,
                        sql,
                    )
                    .await?
                }
                #[cfg(feature = "s3")]
                crate::Backend::Bucket { .. } => {
                    let temporary = tempfile::tempdir()?;
                    let replica = connection
                        .open(target.archive_path()?)
                        .open_archive_replica(temporary.path())
                        .await?;
                    let snapshot = replica
                        .snapshot()
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("archive has no confirmed snapshot"))?;
                    limebase::sql::query_archive(&snapshot, &sql).await?
                }
            }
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

pub(crate) fn sql_url(
    url: reqwest::Url,
    name: Option<&limebase::cluster::DatabaseName>,
) -> Result<reqwest::Url> {
    match name {
        Some(name) => name.member_url(&url),
        None if url.path() == "/" => limebase::cluster::DatabaseName::default().member_url(&url),
        None => Ok(url),
    }
}

pub(crate) fn endpoint(mut url: reqwest::Url, path: &[&str]) -> Result<reqwest::Url> {
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "expected an HTTP(S) database base URL"
    );
    url.path_segments_mut().unwrap().pop_if_empty().extend(path);
    Ok(url)
}

pub(crate) fn http_builder() -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    #[cfg(feature = "replication-tls")]
    if std::env::var_os("SSL_CERT_FILE").is_some() || std::env::var_os("SSL_CERT_DIR").is_some() {
        // Keep the explicit CA override when reqwest uses the platform verifier by default.
        let roots = rustls_native_certs::load_native_certs()
            .certs
            .into_iter()
            .filter_map(|cert| reqwest::Certificate::from_der(cert.as_ref()).ok());
        return builder.tls_backend_rustls().tls_certs_only(roots);
    }
    builder
}

pub(crate) fn http_client() -> Result<reqwest::Client> {
    Ok(http_builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()?)
}

async fn remote_query(url: reqwest::Url, sql: String) -> Result<p::StmtResult> {
    let url = endpoint(url, &["v1", "pipeline"])?;
    let client = http_client()?;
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
