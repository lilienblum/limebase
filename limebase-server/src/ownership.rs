use std::{fmt, str::FromStr};

use anyhow::{Result, ensure};
use clap::Args;
use limebase::{Database, Receipt};

#[derive(Clone, Copy)]
struct Epoch(Receipt);

impl fmt::Display for Epoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.0.revision, self.0.id)
    }
}

impl FromStr for Epoch {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let (revision, id) = value
            .split_once(':')
            .ok_or_else(|| anyhow::anyhow!("expected REVISION:UUID"))?;
        let revision = revision.parse()?;
        ensure!(revision > 0, "epoch revision must be positive");
        Ok(Self(Receipt {
            revision,
            id: id.parse()?,
        }))
    }
}

#[derive(Clone)]
enum Expected {
    Unowned,
    Epoch(Epoch),
}

impl FromStr for Expected {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == "unowned" {
            Ok(Self::Unowned)
        } else {
            Ok(Self::Epoch(value.parse()?))
        }
    }
}

#[derive(Args)]
pub struct Ownership {
    /// Assume ownership if the bucket's epoch matches REVISION:UUID (or "unowned").
    #[arg(long, value_name = "EXPECTED", conflicts_with_all = ["primary_epoch", "replica_of"])]
    promote_from: Option<Expected>,
    /// Serve with the exact epoch received at handoff.
    #[arg(long, value_name = "REVISION:UUID", conflicts_with = "replica_of")]
    primary_epoch: Option<Epoch>,
    /// On SIGTERM or Ctrl-C, drain requests, publish a handoff and print the successor epoch.
    #[arg(long, conflicts_with = "replica_of")]
    pub handoff_on_shutdown: bool,
}

impl Ownership {
    pub fn manually_managed(&self) -> bool {
        self.promote_from.is_some() || self.primary_epoch.is_some() || self.handoff_on_shutdown
    }

    pub async fn attach(&self, db: Database) -> Result<Database> {
        let epoch = if let Some(expected) = &self.promote_from {
            let expected = match expected {
                Expected::Unowned => None,
                Expected::Epoch(epoch) => Some(epoch.0),
            };
            Epoch(db.promote(expected).await?)
        } else if let Some(epoch) = self.primary_epoch {
            ensure!(
                db.primary_epoch().await? == Some(epoch.0),
                "primary epoch is no longer current"
            );
            epoch
        } else {
            return Ok(db);
        };
        eprintln!("Primary epoch {epoch}");
        Ok(db.with_primary_epoch(epoch.0))
    }
}

pub async fn show_epoch(db: &Database) -> Result<()> {
    match db.primary_epoch().await? {
        None => println!("unowned"),
        Some(epoch) => println!("{}", Epoch(epoch)),
    }
    Ok(())
}

pub async fn handoff(db: &Database) -> Result<()> {
    let epoch = Epoch(db.handoff().await?);
    eprintln!("Handoff complete. Start the successor with --primary-epoch {epoch}");
    Ok(())
}

#[cfg(unix)]
pub fn shutdown_signal() -> Result<impl Future<Output = std::io::Result<()>>> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            received = interrupt.recv() => received,
            received = terminate.recv() => received,
        }
        .ok_or_else(|| std::io::Error::other("shutdown signal handler closed"))
    })
}

#[cfg(not(unix))]
pub fn shutdown_signal() -> Result<impl Future<Output = std::io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}
