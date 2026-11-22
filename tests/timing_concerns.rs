//! Two direct-account regressions through the public provider descriptor.
use libloading::Library;
use rptadv_echolink::ffi::*;
use std::{
    ffi::c_void,
    io::{BufRead, BufReader, Write},
    mem::size_of,
    net::{Ipv4Addr, TcpListener, UdpSocket},
    path::PathBuf,
    ptr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicPtr, AtomicU32, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
#[path = "support/context.rs"]
mod context;
#[path = "support/settings.rs"]
mod settings_fixture;
const WAIT: Duration = Duration::from_secs(12);
const UNSEEN: u32 = u32::MAX;
// The two fixture accounts both use the prescribed direct UDP endpoints.
static DIRECT_PORTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn wait(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "loopback owner did not reach the required state"
        );
        thread::sleep(Duration::from_millis(2));
    }
}

fn directory(listener: TcpListener, remote: Ipv4Addr) {
    let stations = format!("@@@\n1\nN0CALL\nTest peer\n123456\n{remote}\n+++\n");
    listener.set_nonblocking(true).unwrap();
    for (fields, reply) in [(4, b"OK".as_slice()), (1, stations.as_bytes()), (3, b"OK")] {
        let mut socket = None;
        wait(|| match listener.accept() {
            Ok((stream, _)) => {
                socket = Some(stream);
                true
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(_) => panic!("loopback directory accept failed"),
        });
        let mut socket = socket.unwrap();
        socket.set_read_timeout(Some(WAIT)).unwrap();
        let mut reader = BufReader::new(&socket);
        for index in 0..fields {
            let mut field = Vec::new();
            assert!(reader.read_until(b'\r', &mut field).unwrap() != 0);
            if index == 0 {
                let matches = if fields == 1 {
                    field == b"F0\r"
                } else {
                    field == b"lK1ABC-R\xac\xactest-only\r"
                };
                assert!(matches, "unexpected loopback directory request");
            } else if index == 1 {
                let expected_status = if fields == 3 {
                    field.as_slice() == b"OFF-V3.40\r"
                } else {
                    field.starts_with(b"ONLINE")
                };
                assert!(expected_status, "unexpected loopback registration state");
            }
        }
        socket.write_all(reply).unwrap();
    }
}

struct Callbacks {
    api: Descriptor,
    qso: AtomicPtr<Qso>,
    hold_bridge: AtomicBool,
    bridge_entered: AtomicBool,
    hold_peer: AtomicBool,
    calls: AtomicU32,
    first: AtomicU32,
    following: AtomicU32,
    invalid: AtomicBool,
}

impl Callbacks {
    fn release(&self) {
        self.hold_peer.store(false, Ordering::Release);
        self.hold_bridge.store(false, Ordering::Release);
    }
}

unsafe extern "C" fn bridge(opaque: *mut c_void, event: *const Event) {
    let state = unsafe { &*opaque.cast::<Callbacks>() };
    let event = unsafe { &*event };
    if event.kind == 0 && event.status == Status::Ok && state.hold_bridge.load(Ordering::Acquire) {
        state.bridge_entered.store(true, Ordering::Release);
        while state.hold_bridge.load(Ordering::Acquire) {
            thread::park_timeout(Duration::from_millis(1));
        }
    }
}

unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
    let state = unsafe { &*opaque.cast::<Callbacks>() };
    let mut out = PeerObservation {
        struct_size: size_of::<PeerObservation>() as u32,
        abi_version: 1,
        ..Default::default()
    };
    let qso = state.qso.load(Ordering::Acquire);
    if unsafe { state.api.peer_observe.unwrap()(qso, &mut out) } != Status::Ok
        || out.transport != 0
        || out.jitter.queued_packets != 0
        || out.jitter.buffered_samples != 0
    {
        state.invalid.store(true, Ordering::Release);
        return -1;
    }
    if state.calls.fetch_add(1, Ordering::AcqRel) == 0 {
        state
            .first
            .store(out.jitter.delay_samples, Ordering::Release);
        while state.hold_peer.load(Ordering::Acquire) {
            thread::park_timeout(Duration::from_millis(1));
        }
    } else {
        let _ = state.following.compare_exchange(
            UNSEEN,
            out.jitter.delay_samples,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
    0
}

struct Fixture {
    api: Descriptor,
    library: Arc<Option<Library>>,
    callbacks: Arc<Callbacks>,
    context: *mut Context,
    target: *mut Account,
    candidate: *mut Account,
    qso: *mut Qso,
    reg: *mut Registration,
    endpoint: String,
    server: Option<thread::JoinHandle<()>>,
    _remote: [UdpSocket; 2],
}

impl Fixture {
    fn new(held: bool) -> Self {
        let selected = std::env::var_os("TASK70_ECHO_DSO").map(PathBuf::from);
        let library = Arc::new(
            selected
                .as_ref()
                .map(|path| unsafe { Library::new(path) }.unwrap()),
        );
        let raw = if let Some(module) = library.as_ref() {
            let entry = unsafe {
                module.get::<unsafe extern "C" fn() -> *const Descriptor>(
                    b"rptadv_echolink_descriptor_v1\0",
                )
            }
            .unwrap();
            unsafe { entry() }
        } else {
            rptadv_echolink::rptadv_echolink_descriptor_v1()
        };
        assert!(!raw.is_null());
        let prefix = unsafe { ptr::read_unaligned(raw.cast::<[u32; 2]>()) };
        assert!(prefix[0] as usize >= size_of::<Descriptor>() && prefix[1] == 1);
        let api = unsafe { *raw };
        assert!(
            api.account_set_prepared_jitter.is_some() && api.account_exchange_prepared.is_some()
        );
        let context = if held {
            context::resource_context_with_threads(&api, 2)
        } else {
            context::resource_context(&api)
        };
        let sdk = PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap());
        let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
        for path in selected.into_iter().chain([
            sdk.join("librptadv_codec_gsm.so.1"),
            sdk.join("librptadv_codec_speex.so.1"),
            sdk.join("rpt_advanced/librptadv_jitter_adapter.so.1"),
        ]) {
            let canonical = path.canonicalize().unwrap();
            assert!(
                maps.lines()
                    .any(|l| l.ends_with(&format!(" {}", canonical.display())))
            );
            println!("mapped {}", canonical.display());
        }
        let remote = Ipv4Addr::new(127, 0, 0, 2);
        let sockets = [
            UdpSocket::bind((remote, 5198)).unwrap(),
            UdpSocket::bind((remote, 5199)).unwrap(),
        ];
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let endpoint = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let sessions = if held { 1 } else { 2 };
            for _ in 0..sessions {
                directory(listener.try_clone().unwrap(), remote);
            }
        });
        let callbacks = Arc::new(Callbacks {
            api,
            qso: AtomicPtr::new(ptr::null_mut()),
            hold_bridge: AtomicBool::new(held),
            bridge_entered: Default::default(),
            hold_peer: AtomicBool::new(held),
            calls: Default::default(),
            first: AtomicU32::new(UNSEEN),
            following: AtomicU32::new(UNSEEN),
            invalid: Default::default(),
        });
        Self {
            api,
            library,
            callbacks,
            context,
            target: ptr::null_mut(),
            candidate: ptr::null_mut(),
            qso: ptr::null_mut(),
            reg: ptr::null_mut(),
            endpoint,
            server: Some(server),
            _remote: sockets,
        }
    }

    fn prepare(&self, gain: f64) -> *mut Account {
        let servers = [settings_fixture::span(&self.endpoint)];
        let mut config = settings_fixture::settings("K1ABC-R", "Loopback", &servers, &[]);
        config.transport.audio_port = 5198;
        config.policy.receive_gain_db = gain;
        let mut keys = settings_fixture::secrets("test-only");
        keys.proxy_password = ByteSpan::default();
        let mut out = ptr::null_mut();
        assert_eq!(
            unsafe { self.api.account_prepare.unwrap()(self.context, &config, &keys, &mut out) },
            Status::Ok
        );
        out
    }

    fn observe(&self, account: *mut Account) -> AccountObservation {
        let mut out = AccountObservation {
            struct_size: size_of::<AccountObservation>() as u32,
            abi_version: 1,
            ..Default::default()
        };
        assert_eq!(
            unsafe { self.api.account_observe.unwrap()(account, &mut out) },
            Status::Ok
        );
        out
    }

    fn activate(&self, account: *mut Account, gate_bridge: bool) -> u64 {
        let opaque = Arc::as_ptr(&self.callbacks).cast_mut().cast();
        let callback = if gate_bridge {
            Some(bridge as EventFn)
        } else {
            None
        };
        assert_eq!(
            unsafe { self.api.account_activate.unwrap()(account, callback, opaque) },
            Status::Ok
        );
        wait(|| {
            let o = self.observe(account);
            o.registered == 1 && o.fresh == 1 && o.available == 1
        });
        self.observe(account).generation
    }

    fn attach(&mut self, account: *mut Account, generation: u64) -> u32 {
        self.callbacks.calls.store(0, Ordering::Release);
        self.callbacks.first.store(UNSEEN, Ordering::Release);
        self.callbacks.following.store(UNSEEN, Ordering::Release);
        assert_eq!(
            unsafe { self.api.dial.unwrap()(account, 123456, &mut self.qso) },
            Status::Ok
        );
        let mut identity: PeerInfo = unsafe { std::mem::zeroed() };
        identity.struct_size = size_of::<PeerInfo>() as u32;
        identity.abi_version = 1;
        assert_eq!(
            unsafe { self.api.peer_info.unwrap()(self.qso, &mut identity) },
            Status::Ok
        );
        assert_eq!(
            (identity.account_generation, identity.node_number),
            (generation, 123456)
        );
        assert_ne!(identity.qso_generation, 0);
        self.callbacks.qso.store(self.qso, Ordering::Release);
        let opaque = Arc::as_ptr(&self.callbacks).cast_mut().cast();
        assert_eq!(
            unsafe {
                self.api.peer_attach.unwrap()(
                    self.context,
                    self.qso,
                    Some(step),
                    opaque,
                    &mut self.reg,
                )
            },
            Status::Ok
        );
        wait(|| {
            self.callbacks.first.load(Ordering::Acquire) != UNSEEN
                || self.callbacks.invalid.load(Ordering::Acquire)
        });
        assert!(!self.callbacks.invalid.load(Ordering::Acquire));
        self.callbacks.first.load(Ordering::Acquire)
    }

    fn detach(&mut self) {
        if !self.reg.is_null() {
            unsafe {
                self.api.peer_detach.unwrap()(std::mem::replace(&mut self.reg, ptr::null_mut()))
            };
        }
        if !self.qso.is_null() {
            unsafe {
                self.api.peer_destroy.unwrap()(std::mem::replace(&mut self.qso, ptr::null_mut()))
            };
        }
    }

    fn close(&mut self) -> Result<(), Status> {
        self.callbacks.release();
        self.detach();
        for account in [self.target, self.candidate] {
            if !account.is_null() {
                let result = unsafe { self.api.account_stop.unwrap()(account) };
                if result != Status::Ok {
                    return Err(result);
                }
            }
        }
        for handle in [&mut self.candidate, &mut self.target] {
            if !handle.is_null() {
                unsafe {
                    self.api.account_destroy.unwrap()(std::mem::replace(handle, ptr::null_mut()))
                };
            }
        }
        if !self.context.is_null() {
            unsafe {
                self.api.context_destroy.unwrap()(std::mem::replace(
                    &mut self.context,
                    ptr::null_mut(),
                ))
            };
        }
        if let Some(server) = self.server.take() {
            if server.join().is_err() {
                return Err(Status::Failed);
            }
        }
        Ok(())
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if self.close().is_err() {
            eprintln!("fixture disposal unconfirmed");
            std::mem::forget(self.library.clone());
            std::mem::forget(self.callbacks.clone());
        }
    }
}

fn tuple(initial_ms: u32) -> JitterTimingMs {
    JitterTimingMs {
        minimum_ms: 20,
        initial_ms,
        maximum_ms: 100,
    }
}

#[test]
fn dormant_shared_legacy_snapshot_can_stage_independently() {
    let _ports = DIRECT_PORTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut f = Fixture::new(false);
    f.target = f.prepare(-3.0);
    let generation = f.activate(f.target, false);
    assert_ne!(generation, 0);
    f.candidate = f.prepare(-6.0);
    assert_eq!(
        unsafe { f.api.account_apply_prepared.unwrap()(f.target, f.candidate) },
        Status::Ok
    );
    assert_eq!(f.observe(f.target).generation, generation);
    let dormant = f.observe(f.candidate);
    assert_eq!(
        (dormant.generation, dormant.state, dormant.transport),
        (0, 0, 0)
    );
    let status = unsafe { f.api.account_set_prepared_jitter.unwrap()(f.candidate, &tuple(40)) };
    let incumbent = f.attach(f.target, generation);
    f.detach();
    assert_eq!(incumbent, 1440);
    assert_eq!(unsafe { f.api.account_stop.unwrap()(f.target) }, Status::Ok);
    let next = f.activate(f.candidate, false);
    assert_ne!(next, 0);
    let displaced = f.attach(f.candidate, next);
    f.close().expect("shared candidate disposal");
    println!("SHARED_DORMANT_CLOSED incumbent={incumbent} staged={status:?} displaced={displaced}");
    assert_eq!(
        (status, displaced),
        (Status::Ok, 320),
        "eligible shared dormant snapshot must stage independently"
    );
}

#[test]
fn closed_target_gate_prevents_late_native_serial_timing() {
    let _ports = DIRECT_PORTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut f = Fixture::new(true);
    f.target = f.prepare(-3.0);
    f.candidate = f.prepare(-3.0);
    let stage = f.api.account_set_prepared_jitter.unwrap();
    assert_eq!(unsafe { stage(f.target, &tuple(40)) }, Status::Ok);
    assert_eq!(unsafe { stage(f.candidate, &tuple(80)) }, Status::Ok);
    let generation = f.activate(f.target, true);
    wait(|| f.callbacks.bridge_entered.load(Ordering::Acquire));
    assert_eq!(f.attach(f.target, generation), 320);
    let exchange = f.api.account_exchange_prepared.unwrap();
    let mut receipt = ExchangeReceipt::default();
    let poll = |out: &mut ExchangeReceipt| unsafe { exchange(f.target, f.candidate, 1, out) };
    assert_eq!(poll(&mut receipt), Status::Pending);
    assert_eq!(
        (receipt.attempt, receipt.account_generation, receipt.outcome),
        (1, generation, 1)
    );
    let address = f.target.addr();
    let stop = f.api.account_stop.unwrap();
    let after = thread::scope(|scope| {
        let worker = scope.spawn(move || unsafe { stop(address as *mut Account) });
        struct Release<'a>(&'a Callbacks);
        impl Drop for Release<'_> {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        let release = Release(&f.callbacks);
        wait(|| {
            let o = f.observe(f.target);
            o.generation == generation && o.state == 5 && o.available == 0
        });
        assert!(!worker.is_finished());
        assert_eq!(poll(&mut receipt), Status::Pending);
        assert_eq!(
            (receipt.attempt, receipt.account_generation, receipt.outcome),
            (1, generation, 1)
        );
        assert_eq!(unsafe { stop(f.candidate) }, Status::Full);
        assert_eq!(f.callbacks.calls.load(Ordering::Acquire), 1);
        f.callbacks.hold_peer.store(false, Ordering::Release);
        unsafe { f.api.peer_wake.unwrap()(f.reg) };
        wait(|| {
            f.callbacks.following.load(Ordering::Acquire) != UNSEEN
                || f.callbacks.invalid.load(Ordering::Acquire)
        });
        assert!(!f.callbacks.invalid.load(Ordering::Acquire) && !worker.is_finished());
        assert!(f.callbacks.hold_bridge.load(Ordering::Acquire));
        let value = f.callbacks.following.load(Ordering::Acquire);
        drop(release);
        assert_eq!(worker.join().unwrap(), Status::Ok);
        value
    });
    assert_eq!(poll(&mut receipt), Status::Closed);
    assert_eq!(
        (receipt.attempt, receipt.account_generation, receipt.outcome),
        (1, generation, 5)
    );
    f.close().expect("terminal gate disposal");
    println!("TERMINAL_DIRECT_CLOSED first=320 post_gate={after} receipt=5");
    assert_eq!(
        after, 320,
        "terminal gate must invalidate a pending native timing write"
    );
}
