#[cfg(unix)]
pub fn signal() -> anyhow::Result<impl Future<Output = std::io::Result<()>>> {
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
pub fn signal() -> anyhow::Result<impl Future<Output = std::io::Result<()>>> {
    Ok(tokio::signal::ctrl_c())
}
