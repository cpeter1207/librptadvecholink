//! Timing contract checks through owned in-process accounts and serial QSOs.
use super::*;
use crate::owner::{Account, exchange::Epoch};
use std::sync::atomic::{AtomicBool, AtomicU32};

fn tuple(initial_ms: u32) -> ffi::JitterTimingMs {
    ffi::JitterTimingMs {
        minimum_ms: 20,
        initial_ms,
        maximum_ms: 100,
    }
}

fn target(f: &DirectPeer) -> &Account {
    unsafe { &*f.account.cast::<Account>() }
}

fn observe(f: &DirectPeer) -> crate::account::network::Observation {
    let owner = target(f);
    let binding = owner.binding().unwrap();
    owner.runtime.block_on(binding.control.observe()).unwrap()
}

fn candidate(
    f: &DirectPeer,
    initial: u32,
    refresh: u32,
    aprs: &str,
    inactive_proxy: &str,
) -> *mut ffi::Account {
    let base = target(f).binding().unwrap().current.load_full();
    let mut config = unsafe { ptr::read(base.as_abi()) };
    config.policy.directory_refresh_ms = refresh;
    config.aprs_server = span(aprs);
    let mut secret = secrets("fixture-password");
    secret.proxy_password = span(inactive_proxy);
    let mut result = ptr::null_mut();
    assert_eq!(
        unsafe { f.api.account_prepare.unwrap()(f.context, &config, &secret, &mut result) },
        Status::Ok
    );
    assert_eq!(
        unsafe { f.api.account_set_prepared_jitter.unwrap()(result, &tuple(initial)) },
        Status::Ok
    );
    result
}

fn poll(f: &DirectPeer, other: *mut ffi::Account, id: u64) -> (Status, u64, u64, u32) {
    let mut receipt = ffi::ExchangeReceipt::default();
    let status =
        unsafe { f.api.account_exchange_prepared.unwrap()(f.account, other, id, &mut receipt) };
    (
        status,
        receipt.attempt,
        receipt.account_generation,
        receipt.outcome,
    )
}

fn expect_receipt(f: &DirectPeer, other: *mut ffi::Account, id: u64, status: Status, outcome: u32) {
    let generation = target(f).state.lock().unwrap().generation;
    assert!(proxy_login::wait(
        || poll(f, other, id) == (status, id, generation, outcome)
    ));
}

fn finalize(f: &DirectPeer, other: *mut ffi::Account) {
    let owner = unsafe { &*other.cast::<Account>() };
    let released = Arc::downgrade(&owner.state);
    assert_eq!(unsafe { f.api.account_stop.unwrap()(other) }, Status::Ok);
    unsafe { f.api.account_destroy.unwrap()(other) };
    assert_eq!(released.strong_count(), 0);
}

fn finish(f: DirectPeer) {
    let released = Arc::downgrade(&target(&f).state);
    assert_eq!(
        unsafe { f.api.account_stop.unwrap()(f.account) },
        Status::Ok
    );
    drop(f); // Joins the directory fixture after the acknowledged logout and account stop.
    assert_eq!(released.strong_count(), 0);
}

struct Step {
    api: &'static ffi::Descriptor,
    qso: *mut ffi::Qso,
    hold: std::sync::Mutex<bool>,
    resume: std::sync::Condvar,
    parked: AtomicBool,
    failed: AtomicBool,
    delay: AtomicU32,
}

unsafe extern "C" fn sample(context: *mut c_void) -> i32 {
    let step = unsafe { &*context.cast::<Step>() };
    let mut out = ffi::PeerObservation {
        struct_size: size_of::<ffi::PeerObservation>() as u32,
        abi_version: 1,
        ..Default::default()
    };
    if unsafe { step.api.peer_observe.unwrap()(step.qso, &mut out) } != Status::Ok {
        step.failed.store(true, Ordering::Release);
        return -1;
    }
    step.delay
        .store(out.jitter.delay_samples, Ordering::Release);
    let held = step.hold.lock().unwrap();
    if *held {
        step.parked.store(true, Ordering::Release);
        // A deliberately held callback remains a live owner until its test releases it.
        drop(step.resume.wait_while(held, |hold| *hold).unwrap());
        step.parked.store(false, Ordering::Release);
    }
    0
}

struct Station {
    step: Option<Box<Step>>,
    reg: *mut ffi::Registration,
}

impl Station {
    fn dial(f: &DirectPeer, node: u32, hold: bool) -> Self {
        let mut qso = ptr::null_mut();
        assert_eq!(
            unsafe { f.api.dial.unwrap()(f.account, node, &mut qso) },
            Status::Ok
        );
        Self {
            step: Some(Box::new(Step {
                api: f.api,
                qso,
                hold: std::sync::Mutex::new(hold),
                resume: Default::default(),
                parked: Default::default(),
                failed: Default::default(),
                delay: AtomicU32::new(u32::MAX),
            })),
            reg: ptr::null_mut(),
        }
    }

    fn step(&self) -> &Step {
        self.step.as_deref().unwrap()
    }

    fn attach(&mut self, f: &DirectPeer) -> Status {
        assert!(self.reg.is_null());
        let opaque = ptr::from_ref(self.step()).cast_mut().cast();
        unsafe {
            f.api.peer_attach.unwrap()(
                f.context,
                self.step().qso,
                Some(sample),
                opaque,
                &mut self.reg,
            )
        }
    }

    fn peer(&self) -> &Peer {
        unsafe { &*self.step().qso.cast::<Peer>() }
    }

    fn release(&self) {
        *self.step().hold.lock().unwrap() = false;
        self.step().resume.notify_one();
    }

    fn park(&self) {
        *self.step().hold.lock().unwrap() = true;
        unsafe { self.step().api.peer_wake.unwrap()(self.reg) };
        assert!(proxy_login::wait(|| self
            .step()
            .parked
            .load(Ordering::Acquire)));
    }

    fn wait_delay(&self, delay: u32) {
        assert!(proxy_login::wait(|| self
            .step()
            .delay
            .load(Ordering::Acquire)
            == delay));
    }

    fn teardown(&mut self) -> bool {
        self.release();
        let step = self.step.take().unwrap();
        let mut peer = None;
        if !self.reg.is_null() {
            let registration = unsafe { &*self.reg.cast::<Registration>() };
            let driver = registration.driver.clone();
            let witness = registration.peer.witness.clone();
            peer = Some(Arc::downgrade(&registration.peer));
            unsafe { step.api.peer_detach.unwrap()(self.reg) };
            self.reg = ptr::null_mut();
            if !driver.joined() || !witness.cleaned.load(Ordering::Acquire) {
                // An unconfirmed callback retains its storage and caller-owned QSO.
                std::mem::forget(step);
                return false;
            }
        }
        unsafe { step.api.peer_destroy.unwrap()(step.qso) };
        peer.is_none_or(|p| p.strong_count() == 0) && !step.failed.load(Ordering::Acquire)
    }

    fn close(mut self) {
        assert!(self.teardown(), "serial owner disposal unconfirmed");
    }
}

impl Drop for Station {
    fn drop(&mut self) {
        if self.step.is_some() && !self.teardown() {
            eprintln!("serial owner disposal unconfirmed");
        }
    }
}

#[test]
fn cleaned_peer_releases_displaced_backing_after_inverse() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let binding = target(&f).binding().unwrap();
    let b = candidate(&f, 80, 240_000, "", "unused-B");
    let mut station = Station::dial(&f, 123456, false);
    assert_eq!(station.attach(&f), Status::Ok);
    station.wait_delay(320);
    expect_receipt(&f, b, 1, Status::Ok, 2);
    station.wait_delay(640);
    let released = binding.current.load_full().backing_released_probe();
    station.close();
    assert!(proxy_login::wait(|| observe(&f).admitted == 0));
    expect_receipt(&f, b, 2, Status::Ok, 2);
    finalize(&f, b);
    assert!(Arc::ptr_eq(&binding.current.load_full(), &binding.settings));
    assert!(observe(&f).fresh);
    let expired_while_live = released();
    finish(f);
    println!("CLEANED_BACKING_CLOSED expired_while_live={expired_while_live}");
    assert!(
        expired_while_live,
        "cleaned QSO retained displaced backing after finalization"
    );
}

#[test]
fn equivalent_network_inputs_release_noninitial_backing_without_restart() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let binding = target(&f).binding().unwrap();
    let local = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let endpoint = local.local_addr().unwrap().to_string();
    let b = candidate(&f, 60, 241_000, &endpoint, "unused-B");
    expect_receipt(&f, b, 1, Status::Ok, 2);
    let released = binding.current.load_full().backing_released_probe();
    finalize(&f, b);
    let before = observe(&f);
    assert!(before.fresh && before.directory.registered && before.aprs_due.is_some());
    assert_eq!(
        (before.admitted, before.pending, before.route_policy_updates),
        (0, 0, 1)
    );
    let c = candidate(&f, 80, 241_000, &endpoint, "");
    expect_receipt(&f, c, 2, Status::Ok, 2);
    finalize(&f, c);
    let after = observe(&f);
    assert!(after.fresh && after.directory.registered);
    assert_eq!(after.aprs_due, before.aprs_due);
    assert_eq!(after.directory.operations, before.directory.operations);
    assert_eq!(after.route_policy_updates, before.route_policy_updates);
    assert_eq!((after.admitted, after.pending), (0, 0));
    assert_eq!(binding.current.load().timing.unwrap().initial_ms, 80);
    let expired_while_live = released();
    finish(f);
    println!("NETWORK_BACKING_CLOSED expired_while_live={expired_while_live}");
    assert!(
        expired_while_live,
        "equivalent edit retained superseded noninitial network backing"
    );
}

#[test]
fn membership_fence_preserves_unconsumed_attach_and_rejects_old_generation_ack() {
    let f = DirectPeer::registered(false, Some(tuple(40)), true);
    let binding = target(&f).binding().unwrap();
    let mut first = Station::dial(&f, 123456, true);
    let mut late = Station::dial(&f, 123457, false);
    let retired_generation = first.peer().generation;
    assert_eq!(first.attach(&f), Status::Ok);
    first.park();
    first.wait_delay(320);
    let c = candidate(&f, 80, 240_000, "", "");
    let competing = candidate(&f, 60, 240_000, "", "");
    expect_receipt(&f, c, 1, Status::Pending, 1);
    // The current pair can be polled repeatedly. A different pair cannot inherit
    // its receipt, and a new ticket cannot start an inverse before settlement.
    assert_eq!(poll(&f, competing, 1), (Status::Invalid, 0, 0, 0));
    assert_eq!(poll(&f, competing, 2), (Status::Full, 0, 0, 0));
    assert_eq!(poll(&f, c, 2), (Status::Full, 0, 0, 0));
    let old = binding.epoch.load_full().unwrap();
    let unconsumed = late.step().qso;
    assert_eq!(late.attach(&f), Status::Pending);
    assert!(late.reg.is_null());
    assert!(late.peer().pending.lock().unwrap().is_some());
    assert!(first.peer().witness.observed_for_test(&old).is_none());
    first.release();
    expect_receipt(&f, c, 1, Status::Ok, 2);
    first.wait_delay(640);
    let retired_witness = first.peer().witness.clone();
    assert_eq!(retired_witness.observed_for_test(&old), Some(true));
    assert_eq!(late.step().qso, unconsumed);
    assert_eq!(late.attach(&f), Status::Ok);
    late.wait_delay(640);
    first.close();
    assert!(proxy_login::wait(|| observe(&f).admitted == 1));
    let mut replacement = Station::dial(&f, 123456, true);
    assert_ne!(replacement.peer().generation, retired_generation);
    assert_eq!(replacement.attach(&f), Status::Ok);
    replacement.park();
    replacement.wait_delay(640);
    expect_receipt(&f, c, 2, Status::Pending, 1);
    let inverse = binding.epoch.load_full().unwrap();
    assert!(!Arc::ptr_eq(&old, &inverse));
    // An acknowledgement on the retired member identity cannot count for its
    // replacement. Its actual old forward epoch cannot count there either.
    assert!(!Arc::ptr_eq(&retired_witness, &replacement.peer().witness));
    retired_witness.record(&inverse, true);
    replacement.peer().witness.record(&old, true);
    binding.changed.notify_one();
    late.wait_delay(320);
    assert_eq!(late.peer().witness.observed_for_test(&inverse), Some(true));
    assert_eq!(replacement.peer().witness.observed_for_test(&inverse), None);
    expect_receipt(&f, c, 2, Status::Pending, 1);
    replacement.release();
    expect_receipt(&f, c, 2, Status::Ok, 2);
    assert_eq!(poll(&f, c, 1), (Status::Invalid, 0, 0, 0));
    assert_eq!(poll(&f, c, 3), (Status::Full, 0, 0, 0));
    replacement.wait_delay(320);
    late.close();
    replacement.close();
    finalize(&f, c);
    assert_eq!(poll(&f, competing, 2), (Status::Invalid, 0, 0, 0));
    expect_receipt(&f, competing, 3, Status::Ok, 2);
    finalize(&f, competing);
    finish(f);
    println!("MEMBERSHIP_CLOSED retry_initial=640 stale_inverse_credit=false restored=320");
}

#[test]
fn compensation_waits_for_both_divergent_serial_owners() {
    let f = DirectPeer::registered(false, Some(tuple(40)), true);
    let binding = target(&f).binding().unwrap();
    let mut applied = Station::dial(&f, 123456, false);
    let mut held = Station::dial(&f, 123457, true);
    assert_eq!(applied.attach(&f), Status::Ok);
    assert_eq!(held.attach(&f), Status::Ok);
    held.park();
    applied.wait_delay(320);
    held.wait_delay(320);
    let c = candidate(&f, 80, 240_000, "", "");
    expect_receipt(&f, c, 1, Status::Pending, 1);
    let forward = binding.epoch.load_full().unwrap();
    applied.wait_delay(640);
    applied.park();
    assert_eq!(
        applied.peer().witness.observed_for_test(&forward),
        Some(true)
    );
    assert_eq!(held.peer().witness.observed_for_test(&forward), None);
    // A controlled negative witness requests compensation. The first peer has
    // actually applied 80 ms and both restore acknowledgements must be fresh.
    let gated = binding.timing_gate.write().unwrap();
    held.peer().witness.record(&forward, false);
    binding.changed.notify_one();
    // Keep the forward refusal stable without holding both serial callbacks during compensation.
    held.release();
    let mut restore: Option<Arc<Epoch>> = None;
    assert!(proxy_login::wait(|| {
        restore = binding
            .epoch
            .load_full()
            .filter(|e| !Arc::ptr_eq(e, &forward));
        restore.is_some()
    }));
    let restore = restore.unwrap();
    drop(gated);
    unsafe { f.api.peer_wake.unwrap()(held.reg) };
    assert!(proxy_login::wait(|| held
        .peer()
        .witness
        .observed_for_test(&restore)
        == Some(true)));
    assert_eq!(applied.peer().witness.observed_for_test(&restore), None);
    expect_receipt(&f, c, 1, Status::Pending, 1);
    applied.release();
    expect_receipt(&f, c, 1, Status::Failed, 3);
    applied.wait_delay(320);
    held.wait_delay(320);
    assert_eq!(
        applied.peer().witness.observed_for_test(&restore),
        Some(true)
    );
    held.close();
    applied.close();
    finalize(&f, c);
    finish(f);
    println!("DIVERGENT_CLOSED applied=640 held=320 restored=320 receipt=3");
}

struct Bridge {
    held: AtomicBool,
    hold_terminal: AtomicBool,
    entered: AtomicBool,
    terminal_delivered: AtomicBool,
    expired: AtomicBool,
}

unsafe extern "C" fn event(context: *mut c_void, event: *const ffi::Event) {
    let bridge = unsafe { &*context.cast::<Bridge>() };
    let event = unsafe { &*event };
    if event.kind != 0 {
        return;
    }
    if event.status == Status::Failed {
        bridge.terminal_delivered.store(true, Ordering::Release);
    }
    let gate = if event.status == Status::Ok {
        bridge.entered.store(true, Ordering::Release);
        &bridge.held
    } else if event.status == Status::Failed {
        &bridge.hold_terminal
    } else {
        return;
    };
    if gate.load(Ordering::Acquire) {
        let deadline = Instant::now() + Duration::from_secs(12);
        while gate.load(Ordering::Acquire) {
            if Instant::now() >= deadline {
                bridge.expired.store(true, Ordering::Release);
                return;
            }
            std::thread::park_timeout(Duration::from_millis(1));
        }
    }
}

fn terminal_observation_case(after_begin: bool, network_edit: bool) {
    use crate::account::network::{NetworkError, test_support};
    let bridge = Arc::new(Bridge {
        held: AtomicBool::new(true),
        entered: Default::default(),
        hold_terminal: AtomicBool::new(after_begin),
        terminal_delivered: Default::default(),
        expired: Default::default(),
    });
    // The host's raw callback lease survives an unconfirmed account teardown.
    let callback_owner = Arc::into_raw(Arc::clone(&bridge));
    let f = DirectPeer::registered_with_callback(
        false,
        Some(tuple(40)),
        false,
        Some(event),
        callback_owner.cast_mut().cast(),
    );
    struct Release<'a>(&'a Bridge);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.held.store(false, Ordering::Release);
            self.0.hold_terminal.store(false, Ordering::Release);
        }
    }
    let guard = Release(&bridge);
    assert!(proxy_login::wait(|| bridge.entered.load(Ordering::Acquire)));
    let binding = target(&f).binding().unwrap();
    let generation = binding.generation;
    let c = candidate(&f, 80, if network_edit { 241_000 } else { 240_000 }, "", "");
    let station = if after_begin {
        let mut station = Station::dial(&f, 123456, true);
        assert_eq!(station.attach(&f), Status::Ok);
        station.park();
        expect_receipt(&f, c, 17, Status::Pending, 1);
        Some(station)
    } else {
        assert_eq!(observe(&f).admitted, 0);
        None
    };
    test_support::observe_direct_terminal(&binding.control);
    assert!(proxy_login::wait(|| test_support::owner_commands_closed(
        &binding.control
    )));
    assert!(matches!(
        target(&f).runtime.block_on(binding.control.observe()),
        Err(NetworkError::Stopped)
    ));
    if network_edit {
        let peerless = unsafe { &*c.cast::<Account>() };
        let settings = peerless.state.lock().unwrap().settings.clone().unwrap();
        assert!(matches!(
            binding.control.begin_reconfigure(settings),
            Err(NetworkError::Stopped)
        ));
    }
    if let Some(station) = station {
        station.close(); // Real detach, owner cleanup and driver join after the network closure.
    }
    let mut result = (Status::Pending, 0, 0, 1);
    assert!(proxy_login::wait(|| {
        result = poll(&f, c, 17);
        !matches!(result.0, Status::Full | Status::Pending)
    }));
    assert!(bridge.held.load(Ordering::Acquire));
    assert!(!bridge.expired.load(Ordering::Acquire));
    assert!(!bridge.terminal_delivered.load(Ordering::Acquire));
    if result.3 == 4 {
        assert_eq!(unsafe { f.api.account_stop.unwrap()(c) }, Status::Full);
    }
    bridge.held.store(false, Ordering::Release);
    assert!(proxy_login::wait(|| bridge
        .terminal_delivered
        .load(Ordering::Acquire)));
    if after_begin {
        let stop = f.api.account_stop.unwrap();
        let address = f.account.addr();
        std::thread::scope(|scope| {
            let stopped = scope.spawn(move || unsafe { stop(address as *mut ffi::Account) });
            let release_on_exit = Release(&bridge);
            assert!(proxy_login::wait(|| target(&f)
                .state
                .lock()
                .unwrap()
                .stopped));
            assert!(!stopped.is_finished() && !bridge.expired.load(Ordering::Acquire));
            assert!(proxy_login::wait(|| poll(&f, c, 17) == result));
            drop(release_on_exit);
            assert_eq!(stopped.join().unwrap(), Status::Ok);
        });
    } else {
        assert_eq!(
            unsafe { f.api.account_stop.unwrap()(f.account) },
            Status::Ok
        );
    }
    drop(guard);
    let drained = poll(&f, c, 17);
    finalize(&f, c);
    finish(f);
    drop(unsafe { Arc::from_raw(callback_owner) });
    println!(
        "OWNER_TERMINAL_CLOSED after_begin={after_begin} network_edit={network_edit} before={result:?} after={drained:?}"
    );
    if after_begin {
        assert_eq!(
            (result, drained),
            (
                (Status::Failed, 17, generation, 4),
                (Status::Closed, 17, generation, 5)
            ),
            "accepted receipt must remain unsettled until actual drain"
        );
    } else {
        assert_eq!(
            result,
            (Status::Closed, 0, 0, 0),
            "terminal owner must refuse before reservation"
        );
    }
}

#[test]
fn terminal_owner_refuses_peerless_timing_before_bridge_delivery() {
    terminal_observation_case(false, false);
}

#[test]
fn terminal_owner_refuses_closed_network_coedit_before_bridge_delivery() {
    terminal_observation_case(false, true);
}

#[test]
fn terminal_owner_prevents_settlement_after_pending_before_bridge_delivery() {
    terminal_observation_case(true, false);
}

#[test]
fn fresh_begin_refuses_busy_terminal_writer_without_reserving_id() {
    use crate::account::network::test_support;
    use std::sync::{TryLockError, mpsc};

    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let owner = target(&f);
    let binding = owner.binding().unwrap();
    let c = candidate(&f, 80, 240_000, "", "");
    let fresh = candidate(&f, 60, 240_000, "", "");
    let candidate_owner = unsafe { &*c.cast::<Account>() };
    let (entered, held) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let writer = test_support::hold_terminal_writer(&binding.control, entered, gate);
    held.recv_timeout(Duration::from_secs(2)).unwrap();

    let begin = f.api.account_exchange_prepared.unwrap();
    // The fixture retains both ABI handles until the scoped caller has joined.
    let target_addr = f.account.expose_provenance();
    let candidate_addr = c.expose_provenance();
    let (early, returned, busy, untouched) = std::thread::scope(|scope| {
        let (started, ready) = mpsc::channel();
        let (sent, received) = mpsc::channel();
        let caller = scope.spawn(move || {
            let mut receipt = ffi::ExchangeReceipt::default();
            started.send(()).unwrap();
            let status = unsafe {
                begin(
                    ptr::with_exposed_provenance_mut(target_addr),
                    ptr::with_exposed_provenance_mut(candidate_addr),
                    19,
                    &mut receipt,
                )
            };
            let result = (
                status,
                receipt.attempt,
                receipt.account_generation,
                receipt.outcome,
            );
            sent.send(result).unwrap();
            result
        });
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        let early = match received.recv_timeout(Duration::from_millis(350)) {
            Ok(result) => Some(result),
            Err(mpsc::RecvTimeoutError::Timeout) => None,
            Err(error) => panic!("begin caller disconnected: {error}"),
        };
        // After the response window, establish that a delayed caller actually
        // reached all three locks immediately preceding the contested fence.
        let busy = early.is_none()
            && matches!(owner.state.try_lock(), Err(TryLockError::WouldBlock))
            && matches!(
                candidate_owner.state.try_lock(),
                Err(TryLockError::WouldBlock)
            )
            && matches!(binding.drivers.try_lock(), Err(TryLockError::WouldBlock));
        let untouched = early.is_some()
            && owner
                .state
                .try_lock()
                .is_ok_and(|s| s.high_water == 0 && s.lease.is_none())
            && candidate_owner
                .state
                .try_lock()
                .is_ok_and(|s| s.lease.is_none())
            && binding.epoch.load().is_none();

        release.send(()).unwrap();
        owner.runtime.block_on(writer).unwrap().unwrap();
        (early, caller.join().unwrap(), busy, untouched)
    });

    expect_receipt(&f, c, 19, Status::Ok, 2);
    let retry = poll(&f, c, 19);
    finalize(&f, c);
    test_support::observe_direct_terminal(&binding.control);
    assert!(proxy_login::wait(|| test_support::owner_commands_closed(
        &binding.control
    )));
    let terminal = poll(&f, fresh, 20);
    finalize(&f, fresh);
    finish(f);
    assert_eq!(retry, (Status::Ok, 19, binding.generation, 2));
    assert_eq!(terminal, (Status::Closed, 0, 0, 0));
    assert!(
        early.is_some() || busy,
        "no evidence the caller reached the contended fence"
    );
    println!(
        "FENCE_BUSY_CLOSED early={early:?} returned={returned:?} busy={busy} untouched={untouched} retry={retry:?} terminal={terminal:?}"
    );
    let full = (Status::Full, 0, 0, 0);
    assert_eq!(
        (early, returned, untouched),
        (Some(full), full, true),
        "fresh begin must return empty Full before the terminal writer is released"
    );
}

#[test]
fn live_exchange_rejects_unprepared_and_handoff_candidates_without_spending_the_ticket() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let binding = target(&f).binding().unwrap();
    let original = binding.current.load_full();
    let stage = f.api.account_set_prepared_jitter.unwrap();
    let prepare = |config: &ffi::AccountConfig| {
        let mut handle = ptr::null_mut();
        assert_eq!(
            unsafe {
                f.api.account_prepare.unwrap()(
                    f.context,
                    config,
                    &secrets("fixture-password"),
                    &mut handle,
                )
            },
            Status::Ok
        );
        handle
    };
    let invalid = (Status::Invalid, 0, 0, 0);
    let id = 19;
    let disabled = prepare(&ffi::AccountConfig::default());
    assert_eq!(unsafe { stage(disabled, &tuple(40)) }, Status::Invalid);
    assert_eq!(poll(&f, disabled, id), invalid);
    finalize(&f, disabled);

    let mut config = unsafe { ptr::read(original.as_abi()) };
    config.transport.kind = 1;
    let proxy = prepare(&config);
    assert_eq!(unsafe { stage(proxy, &tuple(40)) }, Status::Invalid);
    finalize(&f, proxy);

    let mut config = unsafe { ptr::read(original.as_abi()) };
    config.local_node = span("524951");
    let handoff = prepare(&config);
    assert_eq!(unsafe { stage(handoff, &tuple(60)) }, Status::Ok);
    assert_eq!(poll(&f, handoff, id), invalid);
    finalize(&f, handoff);

    let dormant = prepare(original.as_abi());
    assert_eq!(poll(&f, dormant, id), invalid);
    assert_eq!(unsafe { stage(f.account, &tuple(60)) }, Status::Invalid);
    assert_eq!(unsafe { stage(dormant, &tuple(120)) }, Status::Invalid);
    assert_eq!(unsafe { stage(dormant, &tuple(60)) }, Status::Ok);
    assert_eq!(unsafe { f.api.account_stop.unwrap()(dormant) }, Status::Ok);
    assert_eq!(unsafe { stage(dormant, &tuple(80)) }, Status::Closed);
    assert_eq!(poll(&f, dormant, id), (Status::Closed, 0, 0, 0));
    finalize(&f, dormant);

    assert!(Arc::ptr_eq(&original, &binding.current.load_full()));
    let next = candidate(&f, 80, 240_000, "", "");
    expect_receipt(&f, next, id, Status::Ok, 2);
    finalize(&f, next);
    finish(f);
}

#[test]
fn detached_timing_cannot_convert_an_active_legacy_account() {
    let f = DirectPeer::registered(false, None, false);
    let next = candidate(&f, 60, 240_000, "", "");
    let stage = f.api.account_set_prepared_jitter.unwrap();
    let exchange = f.api.account_exchange_prepared.unwrap();

    // SAFETY: The fixture holds both account allocations and the receipt is live.
    unsafe {
        let mut receipt = ffi::ExchangeReceipt::default();
        assert_eq!(
            exchange(f.account, next, 1, ptr::null_mut()),
            Status::Invalid
        );
        assert_eq!(exchange(f.account, next, 0, &mut receipt), Status::Invalid);
        assert_eq!(
            exchange(f.account, f.account, 1, &mut receipt),
            Status::Invalid
        );
        assert_eq!(stage(next, ptr::null()), Status::Invalid);
        assert_eq!(stage(ptr::null_mut(), &tuple(60)), Status::Invalid);
    }
    assert_eq!(poll(&f, next, u64::MAX), (Status::Invalid, 0, 0, 0));
    assert_eq!(poll(&f, next, 1), (Status::Invalid, 0, 0, 0));
    let binding = target(&f).binding().unwrap();
    assert!(binding.current.load().timing.is_none());
    assert!(binding.epoch.load().is_none());
    finalize(&f, next);
    finish(f);
}

#[test]
fn timing_exchange_rejects_handles_outside_their_activation_phase() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let next = candidate(&f, 60, 240_000, "", "");
    let fresh = candidate(&f, 80, 240_000, "", "");
    let activate = f.api.account_activate.unwrap();
    let stage = f.api.account_set_prepared_jitter.unwrap();
    let exchange = f.api.account_exchange_prepared.unwrap();
    let invalid = (Status::Invalid, 0, 0, 0);
    let id = 25;
    let disabled = ffi::AccountConfig::default();
    let mut activated = ptr::null_mut();

    // SAFETY: The fixture owns both prepared handles and the writable receipt.
    unsafe {
        let mut receipt = ffi::ExchangeReceipt::default();
        assert_eq!(exchange(next, fresh, id, &mut receipt), Status::Invalid);
        assert_eq!(
            f.api.account_prepare.unwrap()(
                f.context,
                &disabled,
                &secrets("fixture-password"),
                &mut activated,
            ),
            Status::Ok
        );
        assert_eq!(activate(activated, None, ptr::null_mut()), Status::Ok);
        // The live fixture already owns the UDP pair copied into this candidate.
        assert_eq!(activate(next, None, ptr::null_mut()), Status::Failed);
        assert_eq!(stage(next, &tuple(60)), Status::Invalid);
    }
    assert_eq!(poll(&f, activated, id), invalid);
    assert_eq!(poll(&f, next, id), invalid);
    finalize(&f, activated);
    finalize(&f, next);
    expect_receipt(&f, fresh, id, Status::Ok, 2);
    finalize(&f, fresh);
    finish(f);
}

#[test]
fn legacy_jitter_descriptor_cannot_stage_managed_timing() {
    let api = unsafe { &*crate::rptadv_echolink_descriptor_v1() };
    let context = context::resource_context(api);
    // SAFETY: The unpublished fixture context is exclusively owned by this test.
    let resources = unsafe { &mut *context.cast::<crate::Context>() }
        .resources
        .as_mut()
        .unwrap();
    Arc::get_mut(resources).unwrap().keep_legacy_jitter_prefix();

    let servers = [span("127.0.0.1:1")];
    let config = settings("K1ABC-R", "Loopback", &servers, &[]);
    let mut prepared = ptr::null_mut();
    // SAFETY: Both handles and all sized inputs remain live through the calls.
    unsafe {
        assert_eq!(
            api.account_prepare.unwrap()(
                context,
                &config,
                &secrets("fixture-password"),
                &mut prepared,
            ),
            Status::Ok
        );
        assert_eq!(
            api.account_set_prepared_jitter.unwrap()(prepared, &tuple(60)),
            Status::Unsupported
        );
        api.account_destroy.unwrap()(prepared);
        api.context_destroy.unwrap()(context);
    }
}

#[test]
fn poisoned_terminal_fence_refuses_a_timing_exchange() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let next = candidate(&f, 60, 240_000, "", "");
    let owner = target(&f);
    let binding = owner.binding().unwrap();
    let terminal = &binding.control.terminal;
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _writer = terminal.ended.lock().unwrap();
            panic!("fixture terminal writer failed");
        }))
        .is_err()
    );
    assert_eq!(poll(&f, next, 26), (Status::Closed, 0, 0, 0));
    assert!(binding.epoch.load().is_none());
    assert!(owner.state.lock().unwrap().lease.is_none());
    assert_eq!(binding.current.load().timing.unwrap().initial_ms, 40);
    finalize(&f, next);
    finish(f);
}

#[test]
fn failed_target_drain_retains_a_settled_exchange() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let next = candidate(&f, 60, 240_000, "", "");
    let owner = target(&f);
    let binding = owner.binding().unwrap();
    let id = 27;
    expect_receipt(&f, next, id, Status::Ok, 2);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _writer = binding.timing_gate.write().unwrap();
            panic!("fixture timing writer failed");
        }))
        .is_err()
    );

    // SAFETY: Both owners are allocated until the fixture verifies their cleanup.
    unsafe {
        assert_eq!(f.api.account_stop.unwrap()(f.account), Status::Failed);
        assert_eq!(f.api.account_stop.unwrap()(next), Status::Full);
    }
    assert_eq!(poll(&f, next, id).0, Status::Ok);
    {
        let mut state = owner.state.lock().unwrap();
        assert!(state.active.is_none() && state.undrained.is_none());
        assert_eq!(state.drain, Some(Status::Failed));
        // The real network and peer-free timing worker have finished. Only the fixture's
        // deliberately poisoned verification guard denied the drain acknowledgment.
        state.drain = Some(Status::Ok);
    }
    binding.timing_gate.clear_poison();
    finalize(&f, next);
    finish(f);
}

#[test]
fn network_policy_disagreement_cannot_commit_new_timing() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let next = candidate(&f, 60, 240_000, "", "");
    let different = candidate(&f, 40, 120_000, "", "");
    let owner = target(&f);
    let binding = owner.binding().unwrap();
    let original = binding.current.load_full();
    // SAFETY: The other prepared owner stays allocated until its settings are copied.
    let policy = unsafe { &*different.cast::<Account>() }
        .state
        .lock()
        .unwrap()
        .settings
        .clone()
        .unwrap();
    owner
        .runtime
        .block_on(binding.control.reconfigure(policy))
        .unwrap();
    finalize(&f, different);

    let id = 28;
    expect_receipt(&f, next, id, Status::Failed, 4);
    assert!(Arc::ptr_eq(&binding.current.load_full(), &original));
    // SAFETY: The fixture owns the accounts through the ordered drain and finalization.
    unsafe {
        assert_eq!(f.api.account_stop.unwrap()(next), Status::Full);
        assert_eq!(f.api.account_stop.unwrap()(f.account), Status::Ok);
    }
    expect_receipt(&f, next, id, Status::Closed, 5);
    finalize(&f, next);
    finish(f);
}

#[test]
fn network_backpressure_and_lost_replies_do_not_commit_new_timing() {
    use crate::account::network::{NetworkError, tests::Harness};

    for (drop_reply, block_restore) in [(false, false), (true, false), (true, true)] {
        let f = DirectPeer::registered(false, Some(tuple(40)), false);
        let next = candidate(&f, 60, 240_000, "", "");
        let owner = target(&f);
        let original = owner.binding().unwrap();
        let settings = original.current.load_full();
        let mut harness = owner.runtime.block_on(Harness::new(Arc::clone(&settings)));
        let replacement =
            binding_for_test(&original, harness.control.clone(), Arc::clone(&settings));
        owner.state.lock().unwrap().active.as_mut().unwrap().binding = Arc::clone(&replacement);
        let control = harness.control.clone();
        let fill = || loop {
            match control.begin_rebase(Arc::clone(&settings)) {
                Ok(_) => (),
                Err(NetworkError::Full) => break,
                Err(error) => panic!("reserve test network command credit: {error:?}"),
            }
        };

        let id = 29;
        if drop_reply {
            assert_eq!(poll(&f, next, id).0, Status::Pending);
            owner.runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(3), async {
                    harness
                        .lose_reply(|| {
                            if block_restore {
                                fill();
                            }
                        })
                        .await;
                    if !block_restore {
                        harness.service().await;
                    }
                })
                .await
                .expect("restore only after accounting for the lost forward reply");
            });
        } else {
            fill();
        }
        expect_receipt(
            &f,
            next,
            id,
            Status::Failed,
            if block_restore { 4 } else { 3 },
        );
        assert!(Arc::ptr_eq(&replacement.current.load_full(), &settings));
        if block_restore {
            assert_eq!(unsafe { f.api.account_stop.unwrap()(next) }, Status::Full);
            assert_eq!(
                unsafe { f.api.account_stop.unwrap()(f.account) },
                Status::Ok
            );
            expect_receipt(&f, next, id, Status::Closed, 5);
            finalize(&f, next);
        } else {
            assert!(replacement.epoch.load().is_none());
            finalize(&f, next);
            owner.state.lock().unwrap().active.as_mut().unwrap().binding = original;
        }
        finish(f);
    }
}

#[test]
fn exchange_worker_refuses_terminal_owner_before_first_dispatch() {
    for poison in [false, true] {
        let f = DirectPeer::registered(false, Some(tuple(40)), false);
        let next = candidate(&f, 60, 240_000, "", "");
        let owner = target(&f);
        let binding = owner.binding().unwrap();
        let (ready, entered) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        // The fixture has one executor worker. Hold it across lease publication so the
        // terminal state is visible as soon as the exchange task first runs.
        let worker = owner.runtime.spawn(async move {
            ready.send(()).unwrap();
            let _ = blocked.recv_timeout(Duration::from_secs(3));
        });
        entered.recv_timeout(Duration::from_secs(3)).unwrap();
        let id = 30;
        assert_eq!(poll(&f, next, id).0, Status::Pending);
        if poison {
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    let _writer = binding.control.terminal.ended.lock().unwrap();
                    panic!("fixture terminal writer failed");
                }))
                .is_err()
            );
        } else {
            *binding.control.terminal.ended.lock().unwrap() = true;
        }
        release.send(()).unwrap();
        owner.runtime.block_on(worker).unwrap();
        expect_receipt(&f, next, id, Status::Failed, 4);
        assert_eq!(binding.current.load().timing.unwrap().initial_ms, 40);
        assert_eq!(
            unsafe { f.api.account_stop.unwrap()(f.account) },
            Status::Ok
        );
        expect_receipt(&f, next, id, Status::Closed, 5);
        finalize(&f, next);
        finish(f);
    }
}

#[test]
fn a_cancelled_exchange_join_cannot_release_or_reverse_retained_owners() {
    for inverse in [false, true] {
        let f = DirectPeer::registered(false, Some(tuple(40)), false);
        let next = candidate(&f, 60, 240_000, "", "");
        let owner = target(&f);
        let binding = owner.binding().unwrap();
        let id = 31;
        expect_receipt(&f, next, id, Status::Ok, 2);
        let settled = binding.current.load_full();
        let exchange = owner.state.lock().unwrap().lease.clone().unwrap();
        let worker = owner.runtime.spawn(std::future::pending::<()>());
        worker.abort();
        exchange.replace_fixture_worker(&owner.runtime, worker);

        if inverse {
            expect_receipt(&f, next, id + 1, Status::Failed, 4);
            assert_eq!(unsafe { f.api.account_stop.unwrap()(next) }, Status::Full);
            assert_eq!(
                unsafe { f.api.account_stop.unwrap()(f.account) },
                Status::Ok
            );
            expect_receipt(&f, next, id + 1, Status::Closed, 5);
        } else {
            assert_eq!(unsafe { f.api.account_stop.unwrap()(next) }, Status::Failed);
            let candidate = unsafe { &*next.cast::<Account>() };
            {
                let mut state = candidate.state.lock().unwrap();
                assert!(state.lease.is_some());
                assert_eq!(state.drain.take(), Some(Status::Failed));
            }
            assert!(owner.state.lock().unwrap().lease.is_some());
            // The real worker was joined before the fixture injected the cancelled handle.
            exchange.replace_fixture_worker(&owner.runtime, owner.runtime.spawn(async {}));
        }
        assert!(Arc::ptr_eq(&binding.current.load_full(), &settled));
        finalize(&f, next);
        finish(f);
    }
}

#[test]
fn busy_account_owners_can_retry_the_same_exchange_ticket() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let next = candidate(&f, 60, 240_000, "", "");
    let dormant = unsafe { &*next.cast::<Account>() };
    let binding = target(&f).binding().unwrap();
    let stage = f.api.account_set_prepared_jitter.unwrap();
    let busy = (Status::Full, 0, 0, 0);
    let id = 21;
    {
        let _held = target(&f).state.lock().unwrap();
        assert_eq!(poll(&f, next, id), busy);
    }
    {
        let _held = dormant.state.lock().unwrap();
        assert_eq!(unsafe { stage(next, &tuple(80)) }, Status::Full);
        assert_eq!(poll(&f, next, id), busy);
    }
    {
        let _held = binding.drivers.lock().unwrap();
        assert_eq!(poll(&f, next, id), busy);
    }
    {
        let _active_operation = target(&f).legacy().unwrap();
        assert_eq!(poll(&f, next, id), busy);
    }
    {
        let _active_operation = dormant.legacy().unwrap();
        assert_eq!(unsafe { stage(next, &tuple(80)) }, Status::Full);
        assert_eq!(poll(&f, next, id), busy);
    }
    assert!(binding.epoch.load().is_none());
    assert_eq!(unsafe { stage(next, &tuple(80)) }, Status::Ok);
    expect_receipt(&f, next, id, Status::Ok, 2);
    let other = candidate(&f, 60, 240_000, "", "");
    // SAFETY: The candidate remains reserved by the first exchange in this context.
    let status = unsafe {
        let mut receipt = ffi::ExchangeReceipt::default();
        f.api.account_exchange_prepared.unwrap()(other, next, id, &mut receipt)
    };
    assert_eq!(status, Status::Full);
    finalize(&f, other);
    finalize(&f, next);
    finish(f);
}

#[test]
fn completed_timing_exchange_waits_for_target_lifecycle_before_releasing_candidate() {
    let f = DirectPeer::registered(false, Some(tuple(40)), false);
    let owner = target(&f);
    let next = candidate(&f, 60, 240_000, "", "");
    let id = 23;
    expect_receipt(&f, next, id, Status::Ok, 2);
    let settled = poll(&f, next, id);
    // SAFETY: The prepared owner remains allocated until the exchange is finalized.
    let restage = unsafe { f.api.account_set_prepared_jitter.unwrap()(next, &tuple(80)) };
    assert_eq!(restage, Status::Full);

    {
        // A legacy caller still holds the active account lease while cleanup is requested.
        let _target_operation = owner.legacy().unwrap();
        // SAFETY: The fixture owns the candidate and its context through cleanup.
        let status = unsafe { f.api.account_stop.unwrap()(next) };
        assert_eq!(status, Status::Full);
        assert_eq!(poll(&f, next, id), settled);
    }

    finalize(&f, next);
    let binding = owner.binding().unwrap();
    assert_eq!(binding.current.load().timing.unwrap().initial_ms, 60);
    finish(f);
}

#[test]
fn account_destroy_keeps_the_owner_when_lifecycle_lock_is_poisoned() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let owner = Box::new(Account::new(Arc::new(runtime), None, None));
    let lifetime = Arc::downgrade(&owner.state);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _operation = owner.operation.lock().unwrap();
            panic!("fixture lifecycle operation failed");
        }))
        .is_err()
    );
    let account = Box::into_raw(owner);

    // SAFETY: The first cleanup call receives the live account allocation.
    unsafe { crate::account_destroy(account.cast()) };
    assert_eq!(lifetime.strong_count(), 1);

    // SAFETY: The lifetime witness confirms the account still owns its state.
    unsafe {
        (*account).operation.clear_poison();
        crate::account_destroy(account.cast());
    }
    assert_eq!(lifetime.strong_count(), 0);
}
