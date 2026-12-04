//! S3-compatible storage settings for the standalone CLI.
use std::{env, sync::Arc};

use anyhow::{Context, Result, ensure};

use crate::Backend;

fn bucket_name() -> Result<String> {
    let name = env::var("LIMEBASE_STORAGE_BUCKET")
        .context("set LIMEBASE_STORAGE_BUCKET to the object storage bucket name")?;
    ensure!(
        !matches!(name.as_str(), "" | "." | "..")
            && name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_')),
        "LIMEBASE_STORAGE_BUCKET must be a bucket name without a path (use --storage-prefix for the storage path)"
    );
    Ok(name)
}

fn parse_endpoint(value: &str) -> Result<reqwest::Url> {
    let url = reqwest::Url::parse(value)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none(),
        "expected an HTTP(S) endpoint without credentials, query, or fragment"
    );
    Ok(url)
}

fn optional_env(name: &str) -> Result<Option<String>> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be valid UTF-8"),
    }
}

pub(super) fn from_env() -> Result<Backend> {
    use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey as Key};
    let bucket = bucket_name()?;
    let region = optional_env("LIMEBASE_STORAGE_REGION")?.unwrap_or_else(|| "us-east-1".into());
    ensure!(
        !region.is_empty(),
        "LIMEBASE_STORAGE_REGION must be nonempty"
    );
    let endpoint = optional_env("LIMEBASE_STORAGE_ENDPOINT")?
        .map(|value| parse_endpoint(&value))
        .transpose()?;
    // Keep deletes compatible with endpoints that only support single-object requests.
    let mut builder = AmazonS3Builder::new()
        .with_disable_bulk_delete(true)
        .with_bucket_name(&bucket)
        .with_region(&region);
    let mut address_endpoint = String::new();
    if let Some(url) = endpoint {
        address_endpoint = url.as_str().trim_end_matches('/').to_owned();
        builder = builder.with_endpoint(&address_endpoint);
    }
    for (name, key) in [
        (
            "LIMEBASE_STORAGE_ALLOW_HTTP",
            Key::Client(object_store::ClientConfigKey::AllowHttp),
        ),
        (
            "LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST",
            Key::VirtualHostedStyleRequest,
        ),
    ] {
        if let Some(value) = optional_env(name)? {
            builder = builder.with_config(key, value);
        }
    }
    let access = optional_env("LIMEBASE_STORAGE_ACCESS_KEY_ID")?;
    let secret = optional_env("LIMEBASE_STORAGE_SECRET_ACCESS_KEY")?;
    let token = optional_env("LIMEBASE_STORAGE_SESSION_TOKEN")?;
    match (access, secret, token) {
        (Some(id), Some(secret), token) if !id.is_empty() && !secret.is_empty() => {
            builder = builder
                .with_access_key_id(id)
                .with_secret_access_key(secret);
            if let Some(token) = token {
                ensure!(
                    !token.is_empty(),
                    "LIMEBASE_STORAGE_SESSION_TOKEN must be nonempty"
                );
                builder = builder.with_token(token);
            }
        }
        (None, None, None) => {
            // ECS and EKS inject these into the process when they assign a workload role.
            // The provider also discovers EC2 instance and web-identity roles itself.
            for (name, key) in [
                (
                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                    Key::ContainerCredentialsRelativeUri,
                ),
                (
                    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                    Key::ContainerCredentialsFullUri,
                ),
                (
                    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
                    Key::ContainerAuthorizationTokenFile,
                ),
                ("AWS_ROLE_SESSION_NAME", Key::RoleSessionName),
            ] {
                if let Some(value) = optional_env(name)? {
                    builder = builder.with_config(key, value);
                }
            }
        }
        _ => anyhow::bail!(
            "set both LIMEBASE_STORAGE_ACCESS_KEY_ID and LIMEBASE_STORAGE_SECRET_ACCESS_KEY to use explicit credentials"
        ),
    }
    let virtual_host = builder
        .get_config_value(&Key::VirtualHostedStyleRequest)
        .unwrap_or_else(|| "false".into());
    Ok(Backend::Bucket {
        store: Arc::new(builder.build()?),
        address: [bucket, address_endpoint, region, virtual_host],
    })
}
