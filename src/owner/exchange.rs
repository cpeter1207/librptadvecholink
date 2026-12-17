//! Live account exchanges. Only the serial QSO task touches its jitter context.
use super::*;
use crate::ffi::{ExchangeReceipt, JitterTimingMs};
use crate::transport::driver::PeerDriver;
use std::sync::atomic::AtomicU32;
use tokio::sync::watch;

#[cfg(test)]
#[path = "../../tests/unit/owner_exchange.rs"]
mod tests;

const PENDING: u32 = 1;
const EXCHANGED: u32 = 2;
const RESTORED: u32 = 3;
const UNCERTAIN: u32 = 4;
const DRAINED: u32 = 5;

/// Each direction, including internal compensation, gets a unique retained epoch.
pub(super) struct Epoch {
    pub(super) settings: Arc<PreparedSettings>,
}
struct Ack {
    // Identity survives cleanup without owning the displaced settings.
    epoch: Weak<Epoch>,
    applied: bool,
}
#[derive(Default)]
pub(super) struct Witness {
    ack: arc_swap::ArcSwapOption<Ack>,
    pub(super) cleaned: AtomicBool,
}
impl Witness {
    #[cfg(test)]
    pub(super) fn observed_for_test(&self, epoch: &Arc<Epoch>) -> Option<bool> {
        self.result(epoch)
    }

    pub(super) fn record(&self, epoch: &Arc<Epoch>, applied: bool) {
        self.ack.store(Some(Arc::new(Ack {
            epoch: Arc::downgrade(epoch),
            applied,
        })));
    }
    fn result(&self, epoch: &Arc<Epoch>) -> Option<bool> {
        if self.cleaned.load(Ordering::Acquire) {
            return Some(true);
        }
        self.ack
            .load()
            .as_ref()
            .filter(|ack| ptr::eq(ack.epoch.as_ptr(), Arc::as_ptr(epoch)))
            .map(|ack| ack.applied)
    }
}
pub(super) struct Member {
    pub(super) driver: Arc<PeerDriver>,
    pub(super) witness: Arc<Witness>,
}

pub(super) struct Exchange {
    target: Weak<Mutex<State>>,
    candidate: Weak<Mutex<State>>,
    binding: Arc<Binding>,
    loss_epoch: u64,
    id: u64,
    inverse: bool,
    outcome: AtomicU32,
    stop: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
    worker_joined: AtomicBool,
}
impl Exchange {
    #[cfg(test)]
    pub(super) fn replace_fixture_worker(&self, runtime: &Runtime, worker: JoinHandle<()>) {
        if let Some(previous) = self.task.lock().unwrap().replace(worker) {
            runtime.block_on(previous).unwrap();
        }
    }

    fn join(&self, runtime: &Runtime) -> bool {
        let mut task = self.task.lock().unwrap();
        if let Some(task) = task.take() {
            self.worker_joined
                .store(runtime.block_on(task).is_ok(), Ordering::Release);
        }
        self.worker_joined.load(Ordering::Acquire)
    }
    fn receipt(&self, out: &mut ExchangeReceipt) -> Status {
        out.attempt = self.id;
        out.account_generation = self.binding.generation;
        out.outcome = self.outcome.load(Ordering::Acquire);
        match out.outcome {
            PENDING => Status::Pending,
            EXCHANGED => Status::Ok,
            DRAINED => Status::Closed,
            _ => Status::Failed,
        }
    }
    fn available(&self) -> bool {
        self.binding.live.load(Ordering::Acquire)
            && self.binding.available.load(Ordering::Acquire)
            && self.binding.loss_epoch.load(Ordering::Acquire) == self.loss_epoch
    }
    fn settle(&self, epoch: &Arc<Epoch>, other: Arc<PreparedSettings>, disposition: u32) -> bool {
        let (Some(target), Some(candidate)) = (self.target.upgrade(), self.candidate.upgrade())
        else {
            return false;
        };
        let mut target = target.lock().unwrap();
        let mut candidate = candidate.lock().unwrap();
        let members = self.binding.drivers.lock().unwrap();
        let Ok(ended) = self.binding.control.terminal.ended.lock() else {
            return false;
        };
        if *ended
            || *self.stop.borrow()
            || !self.available()
            || !target.lease.as_ref().is_some_and(|p| ptr::eq(&**p, self))
            || !candidate
                .lease
                .as_ref()
                .is_some_and(|p| ptr::eq(&**p, self))
            || !target
                .active
                .as_ref()
                .is_some_and(|a| Arc::ptr_eq(&a.binding, &self.binding))
            || !self
                .binding
                .epoch
                .load()
                .as_ref()
                .is_some_and(|e| Arc::ptr_eq(e, epoch))
            || members
                .iter()
                .any(|m| m.witness.result(epoch) != Some(true))
        {
            return false;
        }
        self.binding.current.store(epoch.settings.clone());
        target.settings = Some(epoch.settings.clone());
        candidate.settings = Some(other);
        self.binding.epoch.store(None);
        self.outcome.store(disposition, Ordering::Release);
        drop(ended);
        true
    }

    async fn owners(&self, epoch: &Arc<Epoch>, restoring: bool) -> bool {
        loop {
            // notify_one retains a permit between this check and await.
            let ready = {
                let members = self.binding.drivers.lock().unwrap();
                if !self.available() {
                    return false;
                }
                let mut ready = true;
                for member in members.iter() {
                    match member.witness.result(epoch) {
                        Some(false) if restoring => {
                            self.outcome.store(UNCERTAIN, Ordering::Release);
                            ready = false;
                        }
                        Some(false) => return false,
                        Some(true) => {}
                        None => ready = false,
                    }
                }
                ready
            };
            if ready {
                return true;
            }
            self.binding.changed.notified().await;
        }
    }
    async fn work(&self, forward: Arc<Epoch>, old: Arc<PreparedSettings>) {
        let next = forward.settings.clone();
        let equivalent = old.same_network_policy(&next);
        let update = |settings| {
            if equivalent {
                self.binding.control.begin_rebase(settings)
            } else {
                self.binding.control.begin_reconfigure(settings)
            }
        };
        let (network_ok, network_may_have_changed) = match update(next.clone()) {
            Err(_) => (false, false), // Refused before enqueue.
            Ok(reply) => match reply.await {
                Ok(Ok(())) => (true, true),
                // A refused rebase means the owner's actual policy disagrees
                // with our basis. Require its acknowledgement of restoration.
                Ok(Err(_)) => (false, equivalent),
                Err(_) => (false, true), // Lost reply after dispatch.
            },
        };
        if network_ok
            && self.owners(&forward, false).await
            && self.settle(&forward, old.clone(), EXCHANGED)
        {
            return;
        }
        let restore = Arc::new(Epoch {
            settings: old.clone(),
        });
        {
            let members = self.binding.drivers.lock().unwrap();
            if *self.stop.borrow() {
                return;
            }
            self.binding.epoch.store(Some(restore.clone()));
            for member in members.iter() {
                member.driver.wake();
            }
        }
        let network_restored = !network_may_have_changed
            || match update(old) {
                Ok(reply) => matches!(reply.await, Ok(Ok(()))),
                Err(_) => false,
            };
        if network_restored
            && self.owners(&restore, true).await
            && self.settle(&restore, next, RESTORED)
        {
            return;
        }
        self.outcome.store(UNCERTAIN, Ordering::Release);
    }
}

pub(crate) unsafe extern "C" fn account_set_prepared_jitter(
    prepared: *mut ffi::Account,
    timing: *const JitterTimingMs,
) -> Status {
    let (Some(account), Some(tuple)) = (unsafe { prepared.cast::<Account>().as_ref() }, unsafe {
        timing.as_ref()
    }) else {
        return Status::Invalid;
    };
    let Some(resources) = &account.resources else {
        return Status::Unsupported;
    };
    let Ok(mut state) = account.state.try_lock() else {
        return Status::Full;
    };
    if state.lease.is_some() || state.legacy_busy {
        return Status::Full;
    }
    if state.stopped {
        return Status::Closed;
    }
    if state.activated || state.generation != 0 {
        return Status::Invalid;
    }
    let Some(settings) = state.settings.as_mut() else {
        return Status::Invalid;
    };
    if settings.as_abi().transport.kind != 0 {
        return Status::Invalid;
    }
    let probe = unsafe {
        rptadv_jitter_client::Jitter::with_delays(
            resources.jitter_descriptor(),
            8000,
            160,
            253,
            tuple.delays(),
        )
    };
    match probe {
        Ok(probe) if probe.supports_delay_update() => {
            Arc::make_mut(settings).timing = Some(*tuple);
            Status::Ok
        }
        Ok(_) => Status::Unsupported,
        Err(_) => Status::Invalid,
    }
}

pub(crate) unsafe extern "C" fn account_exchange_prepared(
    target: *mut ffi::Account,
    candidate: *mut ffi::Account,
    id: u64,
    out: *mut ExchangeReceipt,
) -> Status {
    // A short declared output may have storage for only its size. Never form a full
    // Rust reference or read the revision until the declared extent covers it.
    if out.is_null()
        || unsafe { ptr::addr_of!((*out).struct_size).read() } < size_of::<ExchangeReceipt>() as u32
        || unsafe { ptr::addr_of!((*out).abi_version).read() } != 1
    {
        return Status::Invalid;
    }
    unsafe {
        out.write(ExchangeReceipt::default());
    }
    let out = unsafe { &mut *out };
    if id == 0 || target == candidate {
        return Status::Invalid;
    }
    let (Some(target), Some(candidate)) = (unsafe { target.cast::<Account>().as_ref() }, unsafe {
        candidate.cast::<Account>().as_ref()
    }) else {
        return Status::Invalid;
    };
    if !Arc::ptr_eq(&target.runtime, &candidate.runtime) {
        return Status::Invalid;
    }
    // Account preparation clones the runtime and optional resources from the same context.
    if target.resources.is_none() {
        return Status::Unsupported;
    }
    let Ok(mut ts) = target.state.try_lock() else {
        return Status::Full;
    };
    let previous = ts.lease.clone();
    let inverse = if let Some(p) = previous.as_ref() {
        if !p.target.ptr_eq(&Arc::downgrade(&target.state))
            || !p.candidate.ptr_eq(&Arc::downgrade(&candidate.state))
        {
            return if id <= ts.high_water {
                Status::Invalid
            } else {
                Status::Full
            };
        }
        if id == p.id {
            return p.receipt(out);
        }
        if id <= ts.high_water {
            return Status::Invalid;
        }
        if p.inverse || p.outcome.load(Ordering::Acquire) != EXCHANGED {
            return Status::Full;
        }
        true
    } else {
        if id <= ts.high_water || id == u64::MAX {
            return Status::Invalid;
        }
        false
    };
    let Ok(mut cs) = candidate.state.try_lock() else {
        return Status::Full;
    };
    if ts.legacy_busy || cs.legacy_busy || cs.lease.is_some() != inverse {
        return Status::Full;
    }
    if ts.stopped || cs.stopped {
        return Status::Closed;
    }
    if !ts.activated || cs.activated || cs.generation != 0 {
        return Status::Invalid;
    }
    let (Some(old), Some(next), Some(active)) = (&ts.settings, &cs.settings, &ts.active) else {
        return Status::Invalid;
    };
    // Keep Direct's managed timing contract. Proxy retains its native default
    // jitter; its unchanged transport can exchange only untouched timing.
    let managed_timing = old.as_abi().transport.kind != 1;
    let timing_compatible =
        (old.timing.is_some(), next.timing.is_some()) == (managed_timing, managed_timing);
    if !timing_compatible || old.requires_handoff(next) {
        return Status::Invalid;
    }
    let binding = active.binding.clone();
    let Ok(members) = binding.drivers.try_lock() else {
        return Status::Full;
    };
    let ended = match binding.control.terminal.ended.try_lock() {
        Ok(guard) => guard,
        Err(std::sync::TryLockError::WouldBlock) => return Status::Full,
        Err(std::sync::TryLockError::Poisoned(_)) => return Status::Closed,
    };
    if *ended
        || !binding.live.load(Ordering::Acquire)
        || !binding.available.load(Ordering::Acquire)
        || ts.generation != binding.generation
        || !Arc::ptr_eq(old, &binding.current.load_full())
        || previous
            .as_ref()
            .is_some_and(|p| !p.available() || !Arc::ptr_eq(&binding, &p.binding))
    {
        return Status::Closed;
    }
    let old = old.clone();
    let forward = Arc::new(Epoch {
        settings: next.clone(),
    });
    let (stop, mut stopping) = watch::channel(false);
    let pair = Arc::new(Exchange {
        target: Arc::downgrade(&target.state),
        candidate: Arc::downgrade(&candidate.state),
        loss_epoch: binding.loss_epoch.load(Ordering::Acquire),
        binding: binding.clone(),
        id,
        inverse,
        outcome: AtomicU32::new(PENDING),
        stop,
        task: Mutex::new(None),
        worker_joined: AtomicBool::new(false),
    });
    ts.high_water = id;
    ts.lease = Some(pair.clone());
    cs.lease = Some(pair.clone());
    binding.epoch.store(Some(forward.clone()));
    drop(ended);
    for member in members.iter() {
        member.driver.wake();
    }
    let work = pair.clone();
    let prior = previous.and_then(|p| p.task.lock().unwrap().take());
    *pair.task.lock().unwrap() = Some(target.runtime.spawn(async move {
        struct Unfinished<'a>(&'a Exchange);
        impl Drop for Unfinished<'_> {
            fn drop(&mut self) {
                if !*self.0.stop.borrow() {
                    let _ = self.0.outcome.compare_exchange(
                        PENDING,
                        UNCERTAIN,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    );
                }
            }
        }
        let _unfinished = Unfinished(&work);
        if let Some(prior) = prior {
            if prior.await.is_err() {
                work.outcome.store(UNCERTAIN, Ordering::Release);
                return;
            }
        }
        // An inverse joins its predecessor before taking over as the sole waiter.
        // The lifetime bit also covers loss while that predecessor was finishing.
        if !matches!(work.binding.control.terminal.ended.lock(), Ok(ended) if !*ended) {
            work.outcome.store(UNCERTAIN, Ordering::Release);
            return;
        }
        tokio::select! {
            biased;
            _ = stopping.changed() => {}
            _ = work.binding.control.terminal.changed.notified() => {
                work.outcome.store(UNCERTAIN, Ordering::Release);
            }
            () = work.work(forward, old) => {}
        }
    }));
    pair.receipt(out)
}

/// Called with the account lifecycle operation reserved, outside executor threads.
pub(super) fn stop(account: &Account) -> Status {
    let pair = {
        let state = account.state.lock().unwrap();
        if let Some(result) = state.drain {
            return result;
        }
        let pair = state.lease.clone();
        if let Some(p) = &pair {
            if p.candidate.ptr_eq(&Arc::downgrade(&account.state)) {
                drop(state);
                return finalize(account, p);
            }
            p.stop.send_replace(true);
        }
        pair
    };
    // Lifecycle ownership excludes pair replacement. Keep target state available
    // to exact polls while a previously claimed synchronous native call finishes.
    let write = pair.as_ref().map(|p| p.binding.timing_gate.write());
    let gate_confirmed = write.as_ref().is_none_or(Result::is_ok);
    let exclusive = write.map(|guard| guard.unwrap_or_else(std::sync::PoisonError::into_inner));
    let (active, unsettled) = {
        let mut state = account.state.lock().unwrap();
        if let Some(p) = &pair {
            let _members = p.binding.drivers.lock().unwrap();
            p.binding.live.store(false, Ordering::Release);
            p.binding.epoch.store(None);
        }
        let unsettled = pair
            .as_ref()
            .is_some_and(|p| matches!(p.outcome.load(Ordering::Acquire), PENDING | UNCERTAIN));
        state.stopped = true;
        (state.active.take(), unsettled)
    };
    drop(exclusive);
    let joined = pair.as_ref().is_none_or(|p| p.join(&account.runtime));
    let mut status = active.map_or(Status::Ok, |active| account.retire(active));
    if !gate_confirmed || !joined {
        status = Status::Failed;
    }
    let mut state = account.state.lock().unwrap();
    state.drain = Some(status);
    if let Some(p) = pair {
        if unsettled {
            p.outcome.store(
                if status == Status::Ok {
                    DRAINED
                } else {
                    UNCERTAIN
                },
                Ordering::Release,
            );
        }
    }
    status
}

fn finalize(account: &Account, pair: &Arc<Exchange>) -> Status {
    let Some(target) = pair.target.upgrade() else {
        return Status::Failed;
    };
    let mut target = target.lock().unwrap();
    let mut candidate = account.state.lock().unwrap();
    if !candidate
        .lease
        .as_ref()
        .is_some_and(|p| Arc::ptr_eq(p, pair))
        || !target.lease.as_ref().is_some_and(|p| Arc::ptr_eq(p, pair))
        || !matches!(
            pair.outcome.load(Ordering::Acquire),
            EXCHANGED | RESTORED | DRAINED
        )
        || target.legacy_busy
        || target.drain.is_some_and(|s| s != Status::Ok)
    {
        return Status::Full;
    }
    // Settlement is published under these same state locks after the last owner action.
    // No worker needs a subsequent state lock to return from that publication.
    if !pair.join(&account.runtime) {
        candidate.drain = Some(Status::Failed);
        return Status::Failed;
    }
    target.lease = None;
    candidate.lease = None;
    candidate.stopped = true;
    candidate.drain = Some(Status::Ok);
    Status::Ok
}
