//! Test-only driver for e2e/manual/ha.ts. Turso exclusively owns the live
//! journal, so the competing writer must run in this process. Only this
//! example reads fault instructions from the parent over stdin.
#[path = "../src/main.rs"]
mod server;

use anyhow::{Context, Result};
use std::{io::BufRead, path::PathBuf, sync::Arc};
use turso::core::{ConnectOpts, Database, OpenFlags, OpenOptions, PlatformIO, SessionRole};
use turso_sqlite::SqliteDialect;

fn inject(path: PathBuf) -> Result<()> {
    let mut writer = None;
    for line in std::io::stdin().lock().lines() {
        let command = line?;
        if writer.is_none() {
            // The fixture sends its first command after the server is ready.
            let db = Database::open(
                Arc::new(PlatformIO::new()?),
                path.to_str().context("invalid journal path")?,
                OpenOptions::new(Arc::new(SqliteDialect)).flags(OpenFlags::None),
            )?;
            let connection = db.connect(ConnectOpts::new(SessionRole::Superuser))?;
            connection.set_busy_timeout(std::time::Duration::from_secs(5));
            writer = Some(connection);
        }
        writer.as_ref().unwrap().execute(&command)?;
        println!("ok");
    }
    Ok(())
}

fn main() -> Result<()> {
    if let Some(dir) = std::env::args_os().skip_while(|arg| arg != "--dir").nth(1) {
        std::thread::spawn(move || {
            if let Err(e) = inject(PathBuf::from(dir).join("raft.sqlite")) {
                eprintln!("failed to inject journal fault: {e:#}");
                std::process::exit(1);
            }
        });
    }
    server::main()
}
