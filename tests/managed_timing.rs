//! Real direct directory, UDP and PCM coverage for the optional timing exchange.
//! Each named case runs alone in ROOT's isolated loopback network.
use libloading::Library;
use rptadv_echolink::{
    ffi::*,
    wire::{Channel, ControlPacket, WirePacket, parse_datagram, write_control},
};
use std::{
    ffi::c_void,
    io::{BufRead, BufReader, Write},
    mem::size_of,
    net::{Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
    ptr,
    sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

#[path = "support/context.rs"]
mod context;
#[path = "support/settings.rs"]
mod settings_fixture;

const WAIT: Duration = Duration::from_secs(6);
const UNOBSERVED: u32 = u32::MAX;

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

struct Trace {
    api: *const Descriptor,
    qso: *mut Qso,
    started: Instant,
    packet: std::sync::OnceLock<([u8; 264], u32)>,
    initial: AtomicU32,
    samples: AtomicUsize,
    connected: AtomicBool,
    sent: AtomicBool,
    failed: AtomicBool,
    held: AtomicBool,
    entered: AtomicBool,
    end: AtomicU64,
    decoded_turns: AtomicUsize,
    block_pcm: AtomicBool,
    retained: std::sync::Mutex<Option<(u64, Vec<f32>)>>,
    resumed: AtomicBool,
    expected_priming: AtomicU32,
    primed: AtomicBool,
    burst_finished: AtomicBool,
}

unsafe extern "C" fn audio(
    opaque: *mut c_void,
    start: u64,
    pcm: *const f32,
    count: usize,
    concealed: u32,
) -> usize {
    let trace = unsafe { &*opaque.cast::<Trace>() };
    if concealed == 0 && !pcm.is_null() && count != 0 {
        let input = unsafe { std::slice::from_raw_parts(pcm, count) };
        if trace.block_pcm.load(Ordering::Acquire) {
            let mut retained = trace.retained.lock().unwrap();
            if retained.is_none() {
                *retained = Some((start, input.to_vec()));
            }
            return 0;
        }
        if let Some((position, retained)) = trace.retained.lock().unwrap().take() {
            if position != start || retained.as_slice() != input {
                trace.failed.store(true, Ordering::Release);
            }
            trace.resumed.store(true, Ordering::Release);
        }
        if input.iter().any(|x| x.is_finite() && x.abs() > 0.00001) {
            let end = trace.end.swap(start + count as u64, Ordering::AcqRel);
            if start < end {
                trace.failed.store(true, Ordering::Release);
            }
            trace.decoded_turns.fetch_add(1, Ordering::Release);
            trace.samples.fetch_add(count, Ordering::Release);
        }
    }
    count
}

unsafe extern "C" fn gap(_: *mut c_void, _: u64, count: u32) -> u32 {
    count
}

unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
    let trace = unsafe { &*opaque.cast::<Trace>() };
    if trace.held.load(Ordering::Acquire) {
        trace.entered.store(true, Ordering::Release);
        while trace.held.load(Ordering::Acquire) {
            thread::park_timeout(Duration::from_millis(1));
        }
    }
    let api = unsafe { &*trace.api };
    let mut observation = PeerObservation {
        struct_size: size_of::<PeerObservation>() as u32,
        abi_version: 1,
        ..Default::default()
    };
    let sink = PcmSink {
        struct_size: size_of::<PcmSink>() as u32,
        abi_version: 1,
        context: opaque,
        audio: Some(audio),
        gap: Some(gap),
    };
    let mut read = ReadResult::default();
    let observed = unsafe { api.peer_observe.unwrap()(trace.qso, &mut observation) };
    let received =
        unsafe { api.peer_read.unwrap()(trace.qso, 1, &sink, None, ptr::null_mut(), &mut read) };
    if observed != Status::Ok || received != Status::Ok {
        trace.failed.store(true, Ordering::Release);
        return -1;
    }
    if trace.expected_priming.load(Ordering::Acquire) == observation.jitter.delay_samples {
        trace.primed.store(true, Ordering::Release);
    }
    if read.finish_pending != 0 || read.activity == 2 {
        trace.burst_finished.store(true, Ordering::Release);
    }
    let _ = trace.initial.compare_exchange(
        UNOBSERVED,
        observation.jitter.delay_samples,
        Ordering::AcqRel,
        Ordering::Acquire,
    );
    if read.state == 1 && !trace.sent.load(Ordering::Acquire) {
        if trace.packet.get().is_none() {
            let pcm: [f32; 640] = std::array::from_fn(|i| if i % 40 < 20 { 0.2 } else { -0.2 });
            let mut bytes = [0_u8; 264];
            let mut encoded: rptadv_codec_client::EncodeResultRaw = unsafe { std::mem::zeroed() };
            encoded.struct_size = size_of::<rptadv_codec_client::EncodeResultRaw>() as u32;
            let status = unsafe {
                api.peer_prepare_audio.unwrap()(
                    trace.qso,
                    pcm.as_ptr(),
                    pcm.len(),
                    bytes.as_mut_ptr(),
                    bytes.len(),
                    0,
                    ptr::from_mut(&mut encoded).cast(),
                )
            };
            if status != Status::Ok || encoded.encoded_bytes != 144 {
                trace.failed.store(true, Ordering::Release);
                return -1;
            }
            let timestamp = trace.started.elapsed().as_millis() as u32;
            let _ = trace.packet.set((bytes, timestamp));
        }
        let Some((bytes, timestamp)) = trace.packet.get() else {
            trace.failed.store(true, Ordering::Release);
            return -1;
        };
        let packet = ByteSpan {
            data: bytes.as_ptr(),
            length: 144,
        };
        match unsafe { api.peer_send_prepared.unwrap()(trace.qso, packet, 640, *timestamp) } {
            Status::Ok => {}
            Status::Pending | Status::Full => return 0,
            _ => {
                trace.failed.store(true, Ordering::Release);
                return -1;
            }
        }
        trace.sent.store(true, Ordering::Release);
        trace.connected.store(true, Ordering::Release);
    }
    0
}

struct Owners<'a> {
    api: &'a Descriptor,
    library: std::sync::Arc<Option<Library>>,
    context: *mut Context,
    account: *mut Account,
    qso: *mut Qso,
    owns_context: bool,
    registration: *mut Registration,
    trace: Option<Box<Trace>>,
}

impl Owners<'_> {
    fn close(&mut self) -> Result<(), Status> {
        unsafe {
            // Called on the test thread, outside Tokio. Detach joins before Trace is freed.
            if !self.registration.is_null() {
                self.api.peer_detach.unwrap()(std::mem::replace(
                    &mut self.registration,
                    ptr::null_mut(),
                ));
            }
            if !self.qso.is_null() {
                self.api.peer_destroy.unwrap()(std::mem::replace(&mut self.qso, ptr::null_mut()));
            }
            if !self.account.is_null() {
                let account = std::mem::replace(&mut self.account, ptr::null_mut());
                let status = self.api.account_stop.unwrap()(account);
                if status != Status::Ok {
                    // Match peer-support host::Account::drop. A failed join cannot authorize unload.
                    self.context = ptr::null_mut();
                    std::mem::forget(std::sync::Arc::clone(&self.library));
                    return Err(status);
                }
                self.api.account_destroy.unwrap()(account);
            }
            if self.owns_context && !self.context.is_null() {
                self.api.context_destroy.unwrap()(std::mem::replace(
                    &mut self.context,
                    ptr::null_mut(),
                ));
            }
        }
        Ok(())
    }
}

impl Drop for Owners<'_> {
    fn drop(&mut self) {
        if self.close().is_err() {
            eprintln!("loopback provider teardown not confirmed");
        }
    }
}

struct ReleaseGate<'a>(&'a Trace);
impl Drop for ReleaseGate<'_> {
    fn drop(&mut self) {
        self.0.held.store(false, Ordering::Release);
    }
}

fn run(timing: Option<JitterTimingMs>) -> u32 {
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _ports = SERIAL.lock().unwrap();
    run_on(timing, None)
}

fn run_on(timing: Option<JitterTimingMs>, shared_runtime: Option<*mut Context>) -> u32 {
    let selected = std::env::var_os("TASK70_ECHO_DSO");
    let library = std::sync::Arc::new(
        selected
            .as_ref()
            .map(|name| unsafe { Library::new(name) }.unwrap()),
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
    let api = unsafe { &*raw };
    let mut owners = Owners {
        api,
        library: std::sync::Arc::clone(&library),
        context: shared_runtime.unwrap_or_else(|| context::resource_context(api)),
        owns_context: shared_runtime.is_none(),
        account: ptr::null_mut(),
        qso: ptr::null_mut(),
        registration: ptr::null_mut(),
        trace: None,
    };
    let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
    let dir = std::path::PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap());
    for path in selected.map(std::path::PathBuf::from).into_iter().chain([
        dir.join("librptadv_codec_gsm.so.1"),
        dir.join("librptadv_codec_speex.so.1"),
        dir.join("rpt_advanced/librptadv_jitter_adapter.so.1"),
    ]) {
        let canonical = path.canonicalize().unwrap();
        let suffix = format!(" {}", canonical.display());
        assert!(
            maps.lines().any(|line| line.ends_with(&suffix)),
            "selected native object is unmapped"
        );
        println!("mapped {}", canonical.display());
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let (local, remote) = if shared_runtime.is_some() {
        (Ipv4Addr::new(127, 0, 0, 3), Ipv4Addr::new(127, 0, 0, 4))
    } else {
        (Ipv4Addr::LOCALHOST, Ipv4Addr::new(127, 0, 0, 2))
    };
    let server = thread::spawn(move || directory(listener, remote));
    let remote_control = UdpSocket::bind((remote, 5199)).unwrap();
    let remote_audio = UdpSocket::bind((remote, 5198)).unwrap();
    for socket in [&remote_control, &remote_audio] {
        socket.set_read_timeout(Some(WAIT)).unwrap();
    }
    let servers = [settings_fixture::span(&endpoint)];
    let mut config = settings_fixture::settings("K1ABC-R", "Loopback", &servers, &[]);
    config.transport.audio_port = 5198;
    let local_text = local.to_string();
    config.transport.bind_address = settings_fixture::span(&local_text);
    let mut keys = settings_fixture::secrets("test-only");
    keys.proxy_password = ByteSpan::default();
    assert_eq!(
        unsafe {
            api.account_prepare.unwrap()(owners.context, &config, &keys, &mut owners.account)
        },
        Status::Ok
    );
    if let Some(tuple) = timing.as_ref() {
        assert_eq!(
            unsafe { api.account_set_prepared_jitter.unwrap()(owners.account, tuple) },
            Status::Ok
        );
    }
    assert_eq!(
        unsafe { api.account_activate.unwrap()(owners.account, None, ptr::null_mut()) },
        Status::Ok
    );
    let mut account = AccountObservation {
        struct_size: size_of::<AccountObservation>() as u32,
        abi_version: 1,
        ..Default::default()
    };
    wait(|| unsafe {
        api.account_observe.unwrap()(owners.account, &mut account) == Status::Ok
            && account.registered == 1
            && account.fresh == 1
            && account.available == 1
    });
    assert_eq!(account.transport, 0);
    let started = Instant::now();
    assert_eq!(
        unsafe { api.dial.unwrap()(owners.account, 123456, &mut owners.qso) },
        Status::Ok
    );
    let mut identity: PeerInfo = unsafe { std::mem::zeroed() };
    identity.struct_size = size_of::<PeerInfo>() as u32;
    identity.abi_version = 1;
    assert_eq!(
        unsafe { api.peer_info.unwrap()(owners.qso, &mut identity) },
        Status::Ok
    );
    assert_eq!(identity.account_generation, account.generation);
    assert_eq!(identity.node_number, 123456);
    assert!(identity.qso_generation != 0);
    owners.trace = Some(Box::new(Trace {
        api,
        qso: owners.qso,
        started,
        packet: Default::default(),
        initial: AtomicU32::new(UNOBSERVED),
        samples: AtomicUsize::new(0),
        connected: AtomicBool::new(false),
        sent: AtomicBool::new(false),
        failed: AtomicBool::new(false),
        held: Default::default(),
        entered: Default::default(),
        end: Default::default(),
        decoded_turns: Default::default(),
        block_pcm: Default::default(),
        retained: Default::default(),
        resumed: Default::default(),
        expected_priming: AtomicU32::new(UNOBSERVED),
        primed: Default::default(),
        burst_finished: Default::default(),
    }));
    let trace = owners.trace.as_deref().unwrap();
    assert_eq!(
        unsafe {
            api.peer_attach.unwrap()(
                owners.context,
                owners.qso,
                Some(step),
                ptr::from_ref(trace).cast_mut().cast(),
                &mut owners.registration,
            )
        },
        Status::Ok
    );
    let mut bytes = [0_u8; 1024];
    let (n, source) = remote_control.recv_from(&mut bytes).unwrap();
    assert_eq!(source, SocketAddr::from((local, 5199)));
    assert!(
        matches!(parse_datagram(Channel::Control, &bytes[..n]), Ok(WirePacket::Control(ControlPacket::Sdes { callsign, .. })) if callsign == "K1ABC-R")
    );
    let reply = ControlPacket::Sdes {
        source: 123456,
        callsign: "N0CALL".into(),
        station_name: "Test peer".into(),
        speex: false,
    };
    let n = write_control(&reply, &mut bytes).unwrap();
    remote_control.send_to(&bytes[..n], source).unwrap();
    // Discard station-information datagrams. Require actual GSM from the selected direct socket.
    let until = Instant::now() + WAIT;
    let (n, source) = loop {
        assert!(Instant::now() < until);
        let (n, source) = remote_audio.recv_from(&mut bytes).unwrap();
        if matches!(
            parse_datagram(Channel::Audio, &bytes[..n]),
            Ok(WirePacket::Voice(_))
        ) {
            break (n, source);
        }
    };
    assert_eq!(source, SocketAddr::from((local, 5198)));
    assert_eq!(n, 144);
    // Replay the real encoded payload at the remote station, with its own sequence/SSRC.
    bytes[8..12].copy_from_slice(&123456_u32.to_be_bytes());
    for seq in 10_u16..14 {
        bytes[2..4].copy_from_slice(&seq.to_be_bytes());
        remote_audio.send_to(&bytes[..n], source).unwrap();
        thread::sleep(Duration::from_millis(80));
    }
    wait(|| trace.samples.load(Ordering::Acquire) >= 640 || trace.failed.load(Ordering::Acquire));
    wait(|| trace.decoded_turns.load(Ordering::Acquire) >= 2);
    assert!(trace.connected.load(Ordering::Acquire) && !trace.failed.load(Ordering::Acquire));
    let initial = trace.initial.load(Ordering::Acquire);
    assert_ne!(initial, UNOBSERVED);
    if timing.is_some() {
        let stage = api.account_set_prepared_jitter.unwrap();
        let exchange = api.account_exchange_prepared.unwrap();
        let mut candidate = ptr::null_mut();
        assert_eq!(
            unsafe { api.account_prepare.unwrap()(owners.context, &config, &keys, &mut candidate) },
            Status::Ok
        );
        let edited = JitterTimingMs {
            minimum_ms: 40,
            initial_ms: 80,
            maximum_ms: 120,
        };
        assert_eq!(unsafe { stage(candidate, &edited) }, Status::Ok);
        assert_eq!(
            unsafe { api.account_apply_prepared.unwrap()(owners.account, candidate) },
            Status::Invalid
        );
        let mut receipt = ExchangeReceipt::default();
        assert_eq!(
            unsafe { exchange(owners.account, candidate, u64::MAX, &mut receipt) },
            Status::Invalid
        );
        assert_eq!((receipt.attempt, receipt.outcome), (0, 0));
        let mut sequence = 14_u16;
        for id in [u64::MAX - 1, u64::MAX] {
            trace.resumed.store(false, Ordering::Release);
            trace.block_pcm.store(true, Ordering::Release);
            for _ in 0..4 {
                bytes[2..4].copy_from_slice(&sequence.to_be_bytes());
                sequence += 1;
                remote_audio.send_to(&bytes[..n], source).unwrap();
                thread::sleep(Duration::from_millis(80));
            }
            wait(|| trace.retained.lock().unwrap().is_some());
            trace.entered.store(false, Ordering::Release);
            trace.held.store(true, Ordering::Release);
            let gate = ReleaseGate(trace);
            unsafe { api.peer_wake.unwrap()(owners.registration) };
            wait(|| trace.entered.load(Ordering::Acquire));
            for _ in 0..4 {
                let before = Instant::now();
                assert_eq!(
                    unsafe { exchange(owners.account, candidate, id, &mut receipt) },
                    Status::Pending
                );
                assert!(before.elapsed() < Duration::from_millis(500));
                assert_eq!(
                    (receipt.attempt, receipt.account_generation, receipt.outcome),
                    (id, identity.account_generation, 1)
                );
            }
            assert_eq!(
                unsafe { api.account_stop.unwrap()(candidate) },
                Status::Full
            );
            assert_eq!(unsafe { stage(candidate, &edited) }, Status::Full);
            // The independent account must register, attach, exchange numbered GSM/PCM
            // and log out on this same one-worker runtime while the first callback is held.
            assert_eq!(run_on(None, Some(owners.context)), 1440);
            assert!(trace.held.load(Ordering::Acquire));
            assert_eq!(
                unsafe { exchange(owners.account, candidate, id, &mut receipt) },
                Status::Pending
            );
            println!("ONE_WORKER_INDEPENDENT_DIRECT_PCM_PENDING id={id}");
            drop(gate);
            wait(|| {
                let status = unsafe { exchange(owners.account, candidate, id, &mut receipt) };
                if status == Status::Full {
                    return false;
                }
                assert_eq!(receipt.attempt, id);
                assert_eq!(receipt.account_generation, identity.account_generation);
                match status {
                    Status::Pending => {
                        assert_eq!(receipt.outcome, 1);
                        false
                    }
                    Status::Ok => {
                        assert_eq!(receipt.outcome, 2);
                        true
                    }
                    other => panic!("unconfirmed policy exchange: {other:?}"),
                }
            });
            assert_eq!(
                unsafe { exchange(owners.account, candidate, id, &mut receipt) },
                Status::Ok
            );
            assert_eq!(unsafe { stage(candidate, &edited) }, Status::Full);
            let mut current: PeerInfo = unsafe { std::mem::zeroed() };
            current.struct_size = size_of::<PeerInfo>() as u32;
            current.abi_version = 1;
            assert_eq!(
                unsafe { api.peer_info.unwrap()(owners.qso, &mut current) },
                Status::Ok
            );
            assert_eq!(
                (current.account_generation, current.qso_generation),
                (identity.account_generation, identity.qso_generation)
            );
            let before = trace.samples.load(Ordering::Acquire);
            trace.burst_finished.store(false, Ordering::Release);
            trace.block_pcm.store(false, Ordering::Release);
            unsafe { api.peer_wake.unwrap()(owners.registration) };
            wait(|| trace.resumed.load(Ordering::Acquire));
            wait(|| {
                unsafe { api.peer_wake.unwrap()(owners.registration) };
                trace.burst_finished.load(Ordering::Acquire)
            });
            let priming = if id == u64::MAX {
                timing.unwrap().initial_ms * 8
            } else {
                edited.initial_ms * 8
            };
            trace.primed.store(false, Ordering::Release);
            trace.expected_priming.store(priming, Ordering::Release);
            for _ in 0..4 {
                bytes[2..4].copy_from_slice(&sequence.to_be_bytes());
                sequence += 1;
                remote_audio.send_to(&bytes[..n], source).unwrap();
                thread::sleep(Duration::from_millis(80));
            }
            wait(|| {
                trace.samples.load(Ordering::Acquire) > before
                    && trace.primed.load(Ordering::Acquire)
            });
            trace.expected_priming.store(UNOBSERVED, Ordering::Release);
            assert!(!trace.failed.load(Ordering::Acquire));
            println!("RETAINED_DIRECT_PCM_EXCHANGED id={id}");
        }
        assert_eq!(unsafe { api.account_stop.unwrap()(candidate) }, Status::Ok);
        unsafe { api.account_destroy.unwrap()(candidate) };
        assert_eq!(
            unsafe { api.account_reconfigure.unwrap()(owners.account, &config, &keys) },
            Status::Invalid
        );
    }
    owners
        .close()
        .expect("loopback provider teardown not confirmed");
    drop(owners);
    server.join().unwrap();
    println!("CONFIRMED_STOP_DIRECT_PCM initial={initial}");
    initial
}

#[test]
fn direct_udp_legacy_initial_delay_is_preserved() {
    assert_eq!(run(None), 1440);
}

#[test]
fn direct_udp_default_and_nondefault_timing_exchange_on_the_retained_qso() {
    for (initial_ms, expected) in [(40, 320), (60, 480)] {
        let timing = JitterTimingMs {
            minimum_ms: 20,
            initial_ms,
            maximum_ms: 100,
        };
        assert_eq!(run(Some(timing)), expected);
    }
}
