use super::campaign::next_probe_at;
use super::*;

#[test]
fn align_only_the_last_probe_before_expiry() {
    let scheduled = Instant::now();
    let just_after = scheduled + Duration::from_millis(1);
    assert_eq!(next_probe_at(scheduled, Some(just_after)), just_after);
    for expiry in [None, Some(scheduled - TICK), Some(scheduled + TICK)] {
        assert_eq!(next_probe_at(scheduled, expiry), scheduled);
    }
}

#[test]
fn repeated_or_stale_votes_cannot_supply_a_majority() {
    let ids = ["a", "b", "c", "d", "e", "unknown"].map(|_| Uuid::new_v4());
    let now = Instant::now();
    let proposal = Proposal {
        epoch: Receipt {
            revision: 42,
            id: Uuid::new_v4(),
        },
        directory: Receipt {
            revision: 1,
            id: Uuid::new_v4(),
        },
        incumbent: "a".into(),
        candidate: "c".into(),
        challenge: Uuid::new_v4(),
    };
    let mut ballots = BallotBox {
        proposal: proposal.clone(),
        since: now - FAILOVER,
        sampled: now,
        issued: now,
        voters: HashMap::new(),
    };
    let members = ClusterDirectory {
        version: proposal.directory,
        members: ids
            .into_iter()
            .zip(["a", "b", "c", "d", "e"])
            .map(|(id, address)| {
                (
                    id,
                    ClusterMember {
                        voter: true,
                        address: Some(address.into()),
                    },
                )
            })
            .collect(),
    };
    let vote = |i: usize| Vote {
        voter: ids[i],
        proposal: proposal.clone(),
    };
    assert!(ballots.record(vote(1), &members));
    assert!(ballots.record(vote(1), &members));
    for invalid in [0, 2, 5] {
        assert!(!ballots.record(vote(invalid), &members));
    }
    let mut stale = vote(3);
    stale.proposal.epoch.id = Uuid::new_v4();
    assert!(!ballots.record(stale, &members));
    let mut mismatch = vote(3);
    mismatch.proposal.directory.id = Uuid::new_v4();
    assert!(!ballots.record(mismatch, &members));
    assert!(!ballots.majority(5));
    assert!(ballots.record(vote(3), &members));
    assert!(ballots.majority(5));
    ballots.proposal.challenge = Uuid::new_v4();
    assert!(!ballots.record(vote(4), &members));
    for expiry in ballots.voters.values_mut() {
        *expiry = Instant::now();
    }
    assert!(!ballots.majority(5));
}
