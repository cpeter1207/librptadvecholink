//! Recheck lifecycle and ownership at the timing publication boundary.
use super::*;
use crate::owner::peer::tests::DirectPeer;
use std::panic::{AssertUnwindSafe, catch_unwind};

const TIMING: JitterTimingMs = JitterTimingMs {
    minimum_ms: 20,
    initial_ms: 40,
    maximum_ms: 100,
};

fn proposed_epoch(current: &PreparedSettings) -> Arc<Epoch> {
    let mut proposed = current.clone();
    proposed.timing.as_mut().unwrap().initial_ms = 60;
    Arc::new(Epoch {
        settings: Arc::new(proposed),
    })
}

fn new_pair(
    target: Weak<Mutex<State>>,
    candidate: Weak<Mutex<State>>,
    binding: &Arc<Binding>,
) -> Arc<Exchange> {
    Arc::new(Exchange {
        target,
        candidate,
        binding: Arc::clone(binding),
        loss_epoch: binding.loss_epoch.load(Ordering::Acquire),
        id: 1,
        inverse: false,
        outcome: AtomicU32::new(PENDING),
        stop: watch::channel(false).0,
        task: Mutex::new(None),
        worker_joined: AtomicBool::new(false),
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Changed {
    TargetGone,
    CandidateGone,
    Terminal,
    TerminalPoisoned,
    Stop,
    BindingLost,
    TargetLease,
    CandidateLease,
    TargetBinding,
    Epoch,
    Witness,
}

#[test]
fn settlement_keeps_the_current_settings_if_an_owner_changes() {
    for changed in [
        Changed::TargetGone,
        Changed::CandidateGone,
        Changed::Terminal,
        Changed::TerminalPoisoned,
        Changed::Stop,
        Changed::BindingLost,
        Changed::TargetLease,
        Changed::CandidateLease,
        Changed::TargetBinding,
        Changed::Epoch,
        Changed::Witness,
    ] {
        let fixture = DirectPeer::registered(false, Some(TIMING), false);
        let target = unsafe { &*fixture.account.cast::<Account>() };
        let binding = target.binding().unwrap();
        let current = binding.current.load_full();
        let epoch = proposed_epoch(&current);
        let candidate = Account::new(
            Arc::clone(&target.runtime),
            target.resources.clone(),
            Some(Arc::clone(&epoch.settings)),
        );
        let pair = new_pair(
            if changed == Changed::TargetGone {
                Weak::new()
            } else {
                Arc::downgrade(&target.state)
            },
            if changed == Changed::CandidateGone {
                Weak::new()
            } else {
                Arc::downgrade(&candidate.state)
            },
            &binding,
        );
        let mut active = None;
        target.state.lock().unwrap().lease = Some(Arc::clone(&pair));
        candidate.state.lock().unwrap().lease = Some(Arc::clone(&pair));
        binding.epoch.store(Some(Arc::clone(&epoch)));
        match changed {
            Changed::TargetGone | Changed::CandidateGone => {}
            Changed::Terminal => *binding.control.terminal.ended.lock().unwrap() = true,
            Changed::TerminalPoisoned => {
                assert!(
                    catch_unwind(AssertUnwindSafe(|| {
                        let _guard = binding.control.terminal.ended.lock().unwrap();
                        panic!("fixture terminal state update failed");
                    }))
                    .is_err()
                );
            }
            Changed::Stop => {
                pair.stop.send_replace(true);
            }
            Changed::BindingLost => binding.live.store(false, Ordering::Release),
            Changed::TargetLease => target.state.lock().unwrap().lease = None,
            Changed::CandidateLease => candidate.state.lock().unwrap().lease = None,
            Changed::TargetBinding => active = target.state.lock().unwrap().active.take(),
            Changed::Epoch => binding.epoch.store(None),
            Changed::Witness => {
                let (_sender, receiver) =
                    crate::transport::mailbox::channel(binding.generation).unwrap();
                let driver = PeerDriver::attach(
                    Arc::clone(&binding.runtime),
                    Arc::new(crate::transport::driver::Control::default()),
                    receiver,
                    |_| None,
                );
                binding.drivers.lock().unwrap().push(Member {
                    driver: Arc::new(driver),
                    witness: Default::default(),
                });
            }
        }

        assert!(
            !pair.settle(&epoch, Arc::clone(&current), EXCHANGED),
            "{changed:?}"
        );
        assert_eq!(pair.outcome.load(Ordering::Acquire), PENDING, "{changed:?}");
        assert!(
            Arc::ptr_eq(&binding.current.load_full(), &current),
            "{changed:?}"
        );
        assert!(
            Arc::ptr_eq(
                candidate.state.lock().unwrap().settings.as_ref().unwrap(),
                &epoch.settings
            ),
            "{changed:?}"
        );
        if changed == Changed::TargetGone {
            assert_eq!(finalize(&candidate, &pair), Status::Failed);
        }
        if matches!(changed, Changed::TargetLease | Changed::CandidateLease) {
            assert_eq!(finalize(&candidate, &pair), Status::Full);
        }

        if changed == Changed::Witness {
            let member = binding.drivers.lock().unwrap().pop().unwrap();
            assert!(member.driver.wait());
        }
        if let Some(active) = active {
            target.state.lock().unwrap().active = Some(active);
        }
        pair.stop.send_replace(false);
        binding.control.terminal.ended.clear_poison();
        *binding.control.terminal.ended.lock().unwrap() = false;
        binding.live.store(true, Ordering::Release);
        binding.epoch.store(None);
        target.state.lock().unwrap().lease = None;
        candidate.state.lock().unwrap().lease = None;
    }
}

#[test]
fn unsettled_exchange_cannot_replace_the_pin_or_publish_compensation_after_cancel() {
    for stopping in [false, true] {
        let fixture = DirectPeer::registered(false, Some(TIMING), false);
        let target = unsafe { &*fixture.account.cast::<Account>() };
        let binding = target.binding().unwrap();
        let current = binding.current.load_full();
        let epoch = proposed_epoch(&current);
        let candidate = Account::new(
            Arc::clone(&target.runtime),
            target.resources.clone(),
            Some(Arc::clone(&epoch.settings)),
        );
        let pair = new_pair(
            Arc::downgrade(&target.state),
            Arc::downgrade(&candidate.state),
            &binding,
        );
        target.state.lock().unwrap().lease = Some(Arc::clone(&pair));
        binding.epoch.store(Some(Arc::clone(&epoch)));
        // The live network can accept the new backing, but the candidate is no
        // longer reserved. The worker must not report successful settlement.
        if stopping {
            pair.stop.send_replace(true);
        }
        target.runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(3),
                pair.work(Arc::clone(&epoch), Arc::clone(&current)),
            )
            .await
            .expect("bounded local exchange work");
        });
        assert!(Arc::ptr_eq(&binding.current.load_full(), &current));
        assert_eq!(
            pair.outcome.load(Ordering::Acquire),
            if stopping { PENDING } else { UNCERTAIN }
        );
        let retained = binding.epoch.load_full().unwrap();
        if stopping {
            assert!(Arc::ptr_eq(&retained, &epoch));
        } else {
            assert!(Arc::ptr_eq(&retained.settings, &current));
        }
        target.state.lock().unwrap().lease = None;
        binding.epoch.store(None);
    }
}

#[test]
fn exchange_refuses_stale_active_binding_and_previous_lease() {
    let fixture = DirectPeer::registered(false, Some(TIMING), false);
    let target = unsafe { &*fixture.account.cast::<Account>() };
    let binding = target.binding().unwrap();
    let current = binding.current.load_full();
    let epoch = proposed_epoch(&current);
    let candidate = Account::new(
        Arc::clone(&target.runtime),
        target.resources.clone(),
        Some(Arc::clone(&epoch.settings)),
    );
    let poll = |id| {
        let mut receipt = ExchangeReceipt::default();
        // SAFETY: This call only borrows the fixture's two live owners.
        unsafe {
            account_exchange_prepared(
                fixture.account,
                ptr::from_ref(&candidate).cast_mut().cast(),
                id,
                &mut receipt,
            )
        }
    };
    binding.live.store(false, Ordering::Release);
    assert_eq!(poll(1), Status::Closed);
    binding.live.store(true, Ordering::Release);

    binding.available.store(false, Ordering::Release);
    assert_eq!(poll(1), Status::Closed);
    binding.available.store(true, Ordering::Release);

    target.state.lock().unwrap().generation += 1;
    assert_eq!(poll(1), Status::Closed);
    target.state.lock().unwrap().generation = binding.generation;

    binding.current.store(Arc::clone(&epoch.settings));
    assert_eq!(poll(1), Status::Closed);
    binding.current.store(Arc::clone(&current));

    let pair = new_pair(
        Arc::downgrade(&target.state),
        Arc::downgrade(&candidate.state),
        &binding,
    );
    pair.outcome.store(EXCHANGED, Ordering::Release);
    target.state.lock().unwrap().lease = Some(Arc::clone(&pair));
    candidate.state.lock().unwrap().lease = Some(Arc::clone(&pair));
    binding.loss_epoch.fetch_add(1, Ordering::AcqRel);
    assert_eq!(poll(2), Status::Closed);
    assert!(binding.epoch.load().is_none());
    assert!(Arc::ptr_eq(&binding.current.load_full(), &current));
    target.state.lock().unwrap().lease = None;
    candidate.state.lock().unwrap().lease = None;
}

#[test]
fn target_stop_retains_the_pair_when_its_worker_cannot_join() {
    let fixture = DirectPeer::registered(false, Some(TIMING), false);
    let target = unsafe { &*fixture.account.cast::<Account>() };
    let binding = target.binding().unwrap();
    let candidate = Account::new(Arc::clone(&target.runtime), target.resources.clone(), None);
    let pair = new_pair(
        Arc::downgrade(&target.state),
        Arc::downgrade(&candidate.state),
        &binding,
    );
    let worker = target.runtime.spawn(std::future::pending());
    worker.abort();
    *pair.task.lock().unwrap() = Some(worker);
    target.state.lock().unwrap().lease = Some(Arc::clone(&pair));
    candidate.state.lock().unwrap().lease = Some(Arc::clone(&pair));

    assert_eq!(stop(target), Status::Failed);
    assert_eq!(pair.outcome.load(Ordering::Acquire), UNCERTAIN);
    assert_eq!(finalize(&candidate, &pair), Status::Full);
    assert!(!binding.live.load(Ordering::Acquire));
    assert!(binding.epoch.load().is_none());

    // This fixture's canceled worker never touched native owners. The network
    // was retired by stop; clear the deliberately retained fixture pair.
    let mut state = target.state.lock().unwrap();
    assert!(state.active.is_none() && state.undrained.is_none());
    state.lease = None;
    state.drain = Some(Status::Ok);
    candidate.state.lock().unwrap().lease = None;
}
