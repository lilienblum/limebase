use super::*;

#[tokio::test]
async fn simultaneous_stream_failures_wake_the_shared_election_once() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let authority = Database::new(
        Arc::new(crate::object_store::memory::InMemory::new()),
        "notes".into(),
        [7; 32],
    );
    let cluster = Cluster::open(
        authority,
        directory.path(),
        Url::parse("http://127.0.0.1:1/")?,
        "cluster-secret".into(),
    )
    .await?;
    let control = cluster.0.state.control();
    let mut wake = control.hints.subscribe();
    control.hint();
    assert!(wake.has_changed()?);
    wake.borrow_and_update();
    for _ in 0..100 {
        control.hint();
    }
    assert!(!wake.has_changed()?);
    *control.last_hint.lock().unwrap() = Some(Instant::now() - TICK);
    control.hint();
    assert!(wake.has_changed()?);
    Ok(())
}

#[test]
fn an_established_remote_feed_waits_for_a_confirmed_successor() {
    let owner = Url::parse("http://west.test/").unwrap();
    let route = Route::Remote(owner.clone());
    let term = Receipt {
        revision: 1,
        id: uuid::Uuid::new_v4(),
    };
    let mut view = DatabaseRole::default();
    // A failed lease GET withdraws the SQL route. A silent lease may
    // still carry the previous term. Neither identifies a new source.
    assert!(!view.ends_replication(&route, term));
    view.epoch = Some(term);
    assert!(!view.ends_replication(&route, term));
    view.leader = Some(owner.clone());
    assert!(!view.ends_replication(&route, term));

    view.leader = Some(Url::parse("http://east.test/").unwrap());
    assert!(view.ends_replication(&route, term));
    // A restarted owner may advertise the identical URL. Positive evidence
    // of the new term closes the old stream even before routing resumes.
    view.epoch = Some(Receipt {
        revision: 2,
        id: uuid::Uuid::new_v4(),
    });
    view.leader = Some(owner);
    assert!(view.ends_replication(&route, term));
    view.leader = None;
    assert!(view.ends_replication(&route, term));
}
