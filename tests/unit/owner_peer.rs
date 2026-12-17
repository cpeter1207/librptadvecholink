//! Private ownership failures use real retained QSOs and the released providers.
use super::*;
use crate::settings_fixture;
use std::{
    io::{BufRead, Write},
    net::TcpListener,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::{AtomicUsize, Ordering},
};
#[path = "../support/context.rs"]
mod context;
#[path = "../support/proxy_login.rs"]
mod proxy_login;
use settings_fixture::{secrets, settings, span};
#[path = "../support/codec_fault.rs"]
mod codec_fault;

/// The same three directory transactions as account_settings' direct fixture.
pub(in crate::owner) struct DirectPeer {
    api: &'static ffi::Descriptor,
    context: *mut ffi::Context,
    pub(in crate::owner) account: *mut ffi::Account,
    qso: *mut ffi::Qso,
    registration: *mut ffi::Registration,
    directory: Option<std::thread::JoinHandle<()>>,
    closing: std::sync::mpsc::Sender<()>,
}
impl DirectPeer {
    fn open() -> Self {
        Self::with_proxy(false)
    }
    fn with_proxy(proxy: bool) -> Self {
        Self::open_with_timing(proxy, None)
    }
    fn open_with_timing(proxy: bool, timing: Option<ffi::JitterTimingMs>) -> Self {
        let mut result = Self::registered(proxy, timing, false);
        assert_eq!(
            unsafe { result.api.dial.unwrap()(result.account, 123456, &mut result.qso) },
            Status::Ok
        );
        result
    }
    pub(in crate::owner) fn registered(
        proxy: bool,
        timing: Option<ffi::JitterTimingMs>,
        two_nodes: bool,
    ) -> Self {
        Self::registered_with_callback(proxy, timing, two_nodes, None, ptr::null_mut())
    }
    fn registered_with_callback(
        proxy: bool,
        timing: Option<ffi::JitterTimingMs>,
        two_nodes: bool,
        callback: Option<ffi::EventFn>,
        opaque: *mut c_void,
    ) -> Self {
        let api = unsafe { &*crate::rptadv_echolink_descriptor_v1() };
        // A blocked host event must leave the single configured worker available to the network.
        let context = context::resource_context(api);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(!proxy).unwrap();
        let proxy_port = listener.local_addr().unwrap().port();
        let address = listener.local_addr().unwrap().to_string();
        let (closing, teardown) = std::sync::mpsc::channel();
        let directory = std::thread::spawn(move || {
            if proxy {
                let mut socket = proxy_login::registered(&listener);
                let request = proxy_login::begin_directory(&mut socket);
                assert!(
                    request
                        .windows(b"OFF-V3.40".len())
                        .any(|part| part == b"OFF-V3.40")
                );
                proxy_login::end_directory(&mut socket, b"OK");
                return;
            }
            let stations = if two_nodes {
                b"@@@\n2\nW1XYZ-R\nPeer\n123456\n127.0.0.2\nW2XYZ-R\nPeer two\n123457\n127.0.0.3\n+++\n".as_slice()
            } else {
                b"@@@\n1\nW1XYZ-R\nPeer\n123456\n127.0.0.2\n+++\n".as_slice()
            };
            for (lines, response) in [(4, b"OK".as_slice()), (1, stations), (3, b"OK")] {
                // Login and directory requests start at activation. Logout is only due at teardown.
                let mut deadline = (lines != 3).then(|| Instant::now() + Duration::from_secs(3));
                let mut socket = loop {
                    match listener.accept() {
                        Ok((socket, _)) => break socket,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            if deadline.is_none()
                                && !matches!(
                                    teardown.try_recv(),
                                    Err(std::sync::mpsc::TryRecvError::Empty)
                                )
                            {
                                deadline = Some(Instant::now() + Duration::from_secs(3));
                            }
                            assert!(deadline.is_none_or(|end| Instant::now() < end));
                            std::thread::sleep(Duration::from_millis(2));
                        }
                        Err(error) => panic!("directory accept: {error}"),
                    }
                };
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut reader = std::io::BufReader::new(&mut socket);
                let mut request = Vec::new();
                for _ in 0..lines {
                    assert_ne!(reader.read_until(b'\r', &mut request).unwrap(), 0);
                }
                socket.write_all(response).unwrap();
            }
        });
        let servers = [span(&address)];
        let mut config = settings("K1ABC-R", "Loopback", &servers, &[]);
        let sockets = (!proxy).then(|| {
            // SAFETY: the fixture owns the context returned by its descriptor.
            let owner = unsafe { &*context.cast::<crate::Context>() };
            let sockets = owner
                .runtime
                .block_on(crate::transport::direct::DirectSockets::bind_test_pair());
            config.transport.audio_port = sockets
                .local_addr(crate::wire::Channel::Audio)
                .unwrap()
                .port();
            Arc::new(sockets)
        });
        config.transport.kind = u32::from(proxy);
        config.transport.proxy_host = span("127.0.0.1");
        config.transport.proxy_port = proxy_port;
        let mut account = ptr::null_mut();
        assert_eq!(
            unsafe {
                api.account_prepare.unwrap()(
                    context,
                    &config,
                    &secrets("fixture-password"),
                    &mut account,
                )
            },
            Status::Ok
        );
        if let Some(tuple) = timing {
            assert_eq!(
                unsafe { api.account_set_prepared_jitter.unwrap()(account, &tuple) },
                Status::Ok
            );
        }
        if let Some(sockets) = &sockets {
            // Keep both real sockets occupied until activation acquires its own reference.
            // SAFETY: the fixture owns the prepared account returned by its descriptor.
            let owner = unsafe { &*account.cast::<crate::owner::Account>() };
            owner
                .state
                .lock()
                .unwrap()
                .direct
                .push(Arc::downgrade(sockets));
        }
        let result = Self {
            api,
            context,
            account,
            qso: ptr::null_mut(),
            registration: ptr::null_mut(),
            directory: Some(directory),
            closing,
        };
        assert_eq!(
            unsafe { api.account_activate.unwrap()(account, callback, opaque) },
            Status::Ok
        );
        let mut observation = ffi::AccountObservation {
            struct_size: size_of::<ffi::AccountObservation>() as u32,
            abi_version: 1,
            ..Default::default()
        };
        assert!(proxy_login::wait(|| {
            (unsafe { api.account_observe.unwrap()(account, &mut observation) }) == Status::Ok
                && observation.fresh != 0
        }));
        result
    }
}
impl Drop for DirectPeer {
    fn drop(&mut self) {
        let _ = self.closing.send(());
        unsafe {
            if !self.registration.is_null() {
                self.api.peer_detach.unwrap()(self.registration);
            }
            self.api.peer_destroy.unwrap()(self.qso);
            self.api.account_destroy.unwrap()(self.account);
            self.api.context_destroy.unwrap()(self.context);
        }
        let joined = self.directory.take().unwrap().join();
        if !std::thread::panicking() {
            joined.unwrap();
        }
    }
}

#[test]
fn actual_qso_retirement_resets_codec_and_metadata_outlives_destroyed_io_until_partial_disposal() {
    use crate::transport::proxy::{FlushOutcome, ProxyOutput, ProxyWriter};
    use std::sync::atomic::AtomicBool;
    use tokio::io::AsyncReadExt;
    struct Work<'a> {
        qso: *mut ffi::Qso,
        proxy: Option<ProxyOutput>,
        phase: AtomicUsize,
        failed: AtomicBool,
        fault: &'a codec_fault::FaultCodec,
        packet: std::sync::Mutex<Vec<u8>>,
    }
    unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
        let work = unsafe { &*opaque.cast::<Work>() };
        let phase = work.phase.load(Ordering::Acquire);
        if phase == 1 {
            return 0;
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            let peer = unsafe { &*work.qso.cast::<Peer>() };
            let api = unsafe { &*crate::rptadv_echolink_descriptor_v1() };
            let mut bytes = [0; 264];
            let mut encoded: rptadv_codec_client::EncodeResultRaw = unsafe { std::mem::zeroed() };
            encoded.struct_size = size_of::<rptadv_codec_client::EncodeResultRaw>() as u32;
            if phase == 0 {
                let catalog = work.fault.catalog();
                let replacement = PreparedMedia::new(
                    &catalog,
                    0.0,
                    0,
                    peer.binding.settings.as_abi().node_number,
                )
                .unwrap();
                unsafe { (*peer.serial.get()).as_mut() }.unwrap().encoder = replacement;
                assert_eq!(
                    unsafe {
                        api.peer_prepare_audio.unwrap()(
                            work.qso,
                            [0.25; 320].as_ptr(),
                            320,
                            bytes.as_mut_ptr(),
                            bytes.len(),
                            0,
                            ptr::from_mut(&mut encoded).cast(),
                        )
                    },
                    Status::Ok
                );
                assert_eq!(encoded.encoded_bytes, 0);
                work.fault.select(9);
                let mut token = 99;
                assert_eq!(
                    unsafe { api.peer_retire_egress.unwrap()(work.qso, &mut token) },
                    Status::Failed
                );
                assert_eq!(token, 0);
                assert_eq!(
                    unsafe {
                        api.peer_prepare_audio.unwrap()(
                            work.qso,
                            [0.5; 320].as_ptr(),
                            320,
                            bytes.as_mut_ptr(),
                            bytes.len(),
                            0,
                            ptr::from_mut(&mut encoded).cast(),
                        )
                    },
                    Status::Pending
                );
                work.fault.select(0);
                assert_eq!(
                    unsafe { api.peer_retire_egress.unwrap()(work.qso, &mut token) },
                    Status::Ok
                );
                assert!(token > 0);
                assert_eq!(
                    unsafe {
                        api.peer_prepare_audio.unwrap()(
                            work.qso,
                            [0.5; 320].as_ptr(),
                            320,
                            bytes.as_mut_ptr(),
                            bytes.len(),
                            0,
                            ptr::from_mut(&mut encoded).cast(),
                        )
                    },
                    Status::Ok
                );
                assert_eq!(
                    encoded.encoded_bytes, 0,
                    "old320frames must really be discarded"
                );
                assert_eq!(
                    unsafe {
                        api.peer_prepare_audio.unwrap()(
                            work.qso,
                            [0.5; 320].as_ptr(),
                            320,
                            bytes.as_mut_ptr(),
                            bytes.len(),
                            0,
                            ptr::from_mut(&mut encoded).cast(),
                        )
                    },
                    Status::Ok
                );
                assert!(encoded.encoded_bytes > 0);
                assert_eq!(work.fault.calls(false), 0);
                assert_eq!(
                    work.fault.calls(true),
                    0,
                    "TX retirement never enters RX decoder/PLC"
                );
                *work.packet.lock().unwrap() = bytes[..encoded.encoded_bytes].to_vec();
                if let Some(proxy) = &work.proxy {
                    let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
                    serial.transport = PeerTransport::Proxy(proxy.clone());
                    assert_eq!(
                        serial.try_transport_send(
                            peer,
                            Channel::Audio,
                            &bytes[..encoded.encoded_bytes],
                            Some(Instant::now() + Duration::from_millis(200))
                        ),
                        Status::Ok
                    );
                }
                work.phase.store(1, Ordering::Release);
            } else {
                let mut token = 99;
                assert_eq!(
                    unsafe { api.peer_retire_egress.unwrap()(work.qso, &mut token) },
                    if work.proxy.is_some() {
                        Status::Pending
                    } else {
                        Status::Ok
                    }
                );
                if work.proxy.is_some() {
                    assert_eq!(token, 0);
                    assert_eq!(
                        unsafe { api.peer_retire_egress.unwrap()(work.qso, &mut token) },
                        Status::Pending
                    );
                } else {
                    assert!(token > 0);
                    unsafe { (*peer.serial.get()).as_mut() }
                        .unwrap()
                        .egress
                        .exhaust();
                    assert_eq!(
                        unsafe { api.peer_retire_egress.unwrap()(work.qso, &mut token) },
                        Status::Failed
                    );
                    assert_eq!(token, 0);
                }
                assert_eq!(
                    unsafe {
                        api.peer_prepare_audio.unwrap()(
                            work.qso,
                            ptr::null(),
                            0,
                            bytes.as_mut_ptr(),
                            bytes.len(),
                            0,
                            ptr::from_mut(&mut encoded).cast(),
                        )
                    },
                    Status::Pending
                );
                let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
                assert_eq!(
                    serial.try_transport_send(
                        peer,
                        Channel::Audio,
                        &work.packet.lock().unwrap(),
                        Some(Instant::now() + Duration::from_millis(200))
                    ),
                    Status::Pending,
                    "old prepared voice cannot re-enter a retired epoch"
                );
                if work.proxy.is_some() {
                    let mut chat = [0; 64];
                    let count =
                        crate::wire::write_chat("K1ABC-R", "control survives", &mut chat).unwrap();
                    assert_eq!(
                        serial.try_transport_send(peer, Channel::Audio, &chat[..count], None),
                        Status::Ok
                    );
                }
                work.phase.store(3, Ordering::Release);
            }
        }));
        if result.is_err() {
            work.failed.store(true, Ordering::Release);
            work.phase.store(3, Ordering::Release);
        }
        if work.phase.load(Ordering::Acquire) == 3 {
            -1
        } else {
            0
        }
    }
    for mode in 0..3 {
        let fault = codec_fault::FaultCodec::new(rptadv_codec_client::ProfileId::GsmFr);
        let mut fixture = DirectPeer::open();
        let peer = unsafe { &*fixture.qso.cast::<Peer>() };
        let runtime = Arc::downgrade(&peer.binding.runtime);
        let metadata = Arc::downgrade(&peer.transmit);
        let mut observer = ffi::EgressObserver {
            struct_size: size_of::<ffi::EgressObserver>() as u32,
            abi_version: 1,
            context: ptr::null_mut(),
            disposed: None,
            release: None,
        };
        assert_eq!(
            unsafe { fixture.api.peer_egress_observer.unwrap()(fixture.qso, &mut observer) },
            Status::Ok
        );
        assert_eq!(unsafe { observer.disposed.unwrap()(ptr::null()) }, -1);
        unsafe { observer.release.unwrap()(ptr::null_mut()) };
        assert_eq!(unsafe { observer.disposed.unwrap()(observer.context) }, 0);
        let mut token = 99;
        assert_eq!(
            unsafe { fixture.api.peer_retire_egress.unwrap()(fixture.qso, &mut token) },
            Status::Invalid
        );
        assert_eq!(token, 0);
        let (output, mut input) = tokio::io::duplex(1);
        let mut writer = ProxyWriter::new(output);
        let work = Work {
            qso: fixture.qso,
            proxy: (mode != 0).then(|| writer.output()),
            phase: AtomicUsize::new(0),
            failed: AtomicBool::new(false),
            fault: &fault,
            packet: std::sync::Mutex::new(Vec::new()),
        };
        assert_eq!(
            unsafe {
                fixture.api.peer_attach.unwrap()(
                    fixture.context,
                    fixture.qso,
                    Some(step),
                    ptr::from_ref(&work).cast_mut().cast(),
                    &mut fixture.registration,
                )
            },
            Status::Ok
        );
        assert!(proxy_login::wait(|| work.phase.load(Ordering::Acquire) != 0));
        assert!(!work.failed.load(Ordering::Acquire));
        let executor = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        if mode != 0 {
            assert!(
                executor
                    .block_on(async {
                        tokio::time::timeout(Duration::from_millis(5), writer.flush_next()).await
                    })
                    .is_err()
            );
        }
        work.phase.store(2, Ordering::Release);
        unsafe { fixture.api.peer_wake.unwrap()(fixture.registration) };
        assert!(proxy_login::wait(|| work.phase.load(Ordering::Acquire) == 3));
        assert!(!work.failed.load(Ordering::Acquire));
        unsafe { fixture.api.peer_detach.unwrap()(fixture.registration) };
        fixture.registration = ptr::null_mut();
        drop(fixture);
        assert!(
            runtime.upgrade().is_none(),
            "metadata observer must not retain account/QSO runtime"
        );
        assert_eq!(
            unsafe { observer.disposed.unwrap()(observer.context) },
            i32::from(mode == 0)
        );
        if mode == 1 {
            executor.block_on(async {
                let read = tokio::spawn(async move {
                    let mut header = [0; 9];
                    input.read_exact(&mut header).await.unwrap();
                    let count = u32::from_le_bytes(header[5..9].try_into().unwrap()) as usize;
                    let mut payload = vec![0; count];
                    input.read_exact(&mut payload).await.unwrap();
                    assert!(matches!(
                        crate::wire::parse_datagram(Channel::Audio, &payload),
                        Ok(crate::wire::WirePacket::Voice(_))
                    ));
                });
                assert_eq!(
                    writer
                        .flush_one(Instant::now() + Duration::from_secs(1))
                        .await
                        .unwrap(),
                    FlushOutcome::Sent
                );
                read.await.unwrap();
            });
            assert_eq!(
                unsafe { observer.disposed.unwrap()(observer.context) },
                1,
                "untagged control/chat never retains voice eligibility"
            );
        }
        drop(writer);
        assert_eq!(unsafe { observer.disposed.unwrap()(observer.context) }, 1);
        unsafe { observer.release.unwrap()(observer.context) };
        assert!(
            metadata.upgrade().is_none(),
            "release is metadata-only and balanced after queued ticket destruction"
        );
    }
}

fn binding_for_test(
    original: &Binding,
    control: crate::account::network::NetworkControl,
    settings: Arc<crate::account::settings::PreparedSettings>,
) -> Arc<Binding> {
    Arc::new(Binding {
        runtime: Arc::clone(&original.runtime),
        _resources: Arc::clone(&original._resources),
        current: arc_swap::ArcSwap::from(Arc::clone(&settings)),
        settings,
        control,
        generation: original.generation,
        live: std::sync::atomic::AtomicBool::new(true),
        drivers: std::sync::Mutex::new(Vec::new()),
        epoch: Default::default(),
        timing_gate: Default::default(),
        changed: Default::default(),
        loss_epoch: Default::default(),
        first_failure: std::sync::Mutex::new(None),
        available: std::sync::atomic::AtomicBool::new(true),
    })
}

#[test]
fn account_bridge_revalidates_accepted_work_before_publishing_a_qso() {
    use crate::account::{
        directory::DirectoryState,
        network::{NetworkEvent, tests::Harness},
    };
    type Events = std::sync::Mutex<Vec<(u32, Status)>>;
    unsafe extern "C" fn observed(opaque: *mut c_void, event: *const ffi::Event) {
        let events = unsafe { &*opaque.cast::<Events>() };
        let event = unsafe { &*event };
        events.lock().unwrap().push((event.kind, event.status));
    }
    let fixture = DirectPeer::open();
    let original = unsafe { &*fixture.qso.cast::<Peer>() };
    for case in 0..5 {
        let events = Events::default();
        let callback = (case != 0).then_some(crate::owner::Callback {
            function: observed,
            context: ptr::from_ref(&events).cast_mut().cast(),
        });
        original.binding.runtime.block_on(async {
            let mut harness = Harness::new(Arc::clone(&original.binding.settings)).await;
            let binding = binding_for_test(
                &original.binding,
                harness.control.clone(),
                Arc::clone(&original.binding.settings),
            );
            let (stopping, stop) = tokio::sync::watch::channel(false);
            if case == 4 {
                let (input, output) = tokio::sync::mpsc::channel(2);
                for (state, fresh, failures) in [
                    (DirectoryState::Registering, true, 0),
                    (DirectoryState::Retrying, false, 1),
                ] {
                    input
                        .send(NetworkEvent::Directory {
                            state,
                            fresh,
                            failures,
                        })
                        .await
                        .unwrap();
                }
                drop(input);
                crate::owner::bridge(binding, output, stop, callback).await;
            } else {
                harness.pending();
                if case == 1 {
                    harness.stale_directory();
                }
                let (_, empty) = tokio::sync::mpsc::channel(1);
                let output = std::mem::replace(&mut harness.events, empty);
                if case == 0 {
                    drop(harness);
                    crate::owner::bridge(binding, output, stop, callback).await;
                } else {
                    let reader = crate::owner::bridge(Arc::clone(&binding), output, stop, callback);
                    let network = async {
                        harness
                            .service_before_reply(|| match case {
                                2 => binding.live.store(false, Ordering::Release),
                                3 => {
                                    stopping.send_replace(true);
                                }
                                _ => {}
                            })
                            .await;
                        drop(harness);
                    };
                    tokio::join!(reader, network);
                }
            }
        });
        assert_eq!(
            *events.lock().unwrap(),
            match case {
                1 => vec![(0, Status::Invalid)],
                4 => vec![(0, Status::Pending), (0, Status::Failed)],
                _ => Vec::new(),
            },
            "case {case} must not publish a stale or stopping QSO"
        );
    }
}

#[test]
fn dial_preserves_admission_timeout_and_post_reply_revalidation_failures() {
    use crate::account::network::tests::Harness;
    let fixture = DirectPeer::open();
    let account = unsafe { &*fixture.account.cast::<crate::owner::Account>() };
    let original = Arc::clone(
        &account
            .state
            .lock()
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .binding,
    );
    let mut configuration = unsafe { ptr::read(original.settings.as_abi()) };
    configuration.policy.connect_timeout_ms = 20;
    let settings = Arc::new(
        unsafe {
            crate::account::settings::PreparedSettings::copy(
                &configuration,
                &secrets("fixture-password"),
            )
        }
        .unwrap(),
    );
    for case in 0..4 {
        let mut harness = account
            .runtime
            .block_on(Harness::new(Arc::clone(&settings)));
        let binding = binding_for_test(&original, harness.control.clone(), Arc::clone(&settings));
        account
            .state
            .lock()
            .unwrap()
            .active
            .as_mut()
            .unwrap()
            .binding = Arc::clone(&binding);
        if case == 0 {
            harness.stale_directory();
        }
        let admitted = (case == 3).then(|| {
            account.runtime.block_on(async {
                let control = harness.control.clone();
                let (connection, ()) = tokio::join!(control.dial(123456), harness.service());
                connection.unwrap()
            })
        });
        let mut retained = Some(harness);
        let network = (case != 1).then(|| {
            let mut harness = retained.take().unwrap();
            let binding = Arc::clone(&binding);
            account.runtime.spawn(async move {
                harness
                    .service_before_reply(|| {
                        if case == 2 {
                            binding.live.store(false, Ordering::Release);
                        }
                    })
                    .await;
                harness
            })
        });
        let mut output = ptr::null_mut();
        let status = unsafe { fixture.api.dial.unwrap()(fixture.account, 123456, &mut output) };
        account
            .state
            .lock()
            .unwrap()
            .active
            .as_mut()
            .unwrap()
            .binding = Arc::clone(&original);
        if let Some(network) = network {
            account.runtime.block_on(network).unwrap();
        }
        assert!(output.is_null());
        assert_eq!(
            status,
            [
                Status::Failed,
                Status::Failed,
                Status::Closed,
                Status::Invalid
            ][case]
        );
        drop(admitted);
    }
}

#[test]
fn real_account_io_failure_preserves_reload_errors_and_retirement_ownership() {
    for abort_bridge in [false, true] {
        let fixture = DirectPeer::open();
        let account = unsafe { &*fixture.account.cast::<crate::owner::Account>() };
        let (binding, sockets) = {
            let state = account.state.lock().unwrap();
            let active = state.active.as_ref().unwrap();
            if abort_bridge {
                active.bridge.abort();
            }
            (
                Arc::clone(&active.binding),
                active.network.direct_sockets().unwrap(),
            )
        };
        if abort_bridge {
            assert!(proxy_login::wait(|| account
                .state
                .lock()
                .unwrap()
                .active
                .as_ref()
                .unwrap()
                .bridge
                .is_finished()));
        }
        let target = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let endpoint = target.local_addr().unwrap();
        drop(target);
        account.runtime.block_on(async {
            let socket = sockets.test_socket(Channel::Audio);
            socket.connect(endpoint).await.unwrap();
            socket.writable().await.unwrap();
            socket.send(b"probe").await.unwrap();
        });
        // Preserve the pending ICMP error but make its socket read-ready.
        let target = std::net::UdpSocket::bind(endpoint).unwrap();
        target
            .send_to(b"wake", sockets.local_addr(Channel::Audio).unwrap())
            .unwrap();
        assert!(proxy_login::wait(|| matches!(
            account.runtime.block_on(binding.control.observe()),
            Err(crate::account::network::NetworkError::Stopped)
        )));
        if !abort_bridge {
            assert!(proxy_login::wait(|| !binding
                .available
                .load(Ordering::Acquire)));
            assert!(matches!(
                *binding.first_failure.lock().unwrap(),
                Some(crate::owner::TransportFailure::Io(
                    std::io::ErrorKind::ConnectionRefused
                ))
            ));
        }
        let previous = Arc::clone(&binding.settings);
        let mut next = unsafe { ptr::read(previous.as_abi()) };
        next.policy.receive_gain_db = -6.0;
        assert_eq!(
            unsafe {
                fixture.api.account_reconfigure.unwrap()(
                    fixture.account,
                    &next,
                    &secrets("fixture-password"),
                )
            },
            if abort_bridge {
                Status::Closed
            } else {
                Status::Ok
            }
        );
        // A stopped network owner is distinct from a failed bridge join. The
        // former may be replaced; the latter must reject the handoff.
        next.transport.kind = 1;
        next.transport.proxy_host = span("127.0.0.1");
        next.transport.proxy_port = previous
            .directory_servers()
            .next()
            .unwrap()
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port();
        assert_eq!(
            unsafe {
                fixture.api.account_reconfigure.unwrap()(
                    fixture.account,
                    &next,
                    &secrets("fixture-password"),
                )
            },
            if abort_bridge {
                Status::Failed
            } else {
                Status::Ok
            }
        );
        if abort_bridge {
            assert!(account.state.lock().unwrap().active.is_none());
            assert_eq!(
                unsafe { fixture.api.account_stop.unwrap()(fixture.account) },
                Status::Failed
            );
        } else {
            assert!(
                account
                    .state
                    .lock()
                    .unwrap()
                    .active
                    .as_ref()
                    .unwrap()
                    .binding
                    .generation
                    > binding.generation
            );
        }
    }
}

#[test]
fn internal_lock_poison_cannot_publish_or_consume_an_attachment() {
    unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
        unsafe { &*opaque.cast::<AtomicUsize>() }.fetch_add(1, Ordering::Release);
        -1
    }
    let mut fixture = DirectPeer::open();
    let peer = unsafe { &*fixture.qso.cast::<Peer>() };
    assert_eq!(
        unsafe {
            fixture.api.account_reconfigure.unwrap()(fixture.account, ptr::null(), ptr::null())
        },
        Status::Invalid
    );
    let calls = AtomicUsize::new(0);
    for drivers in [true, false] {
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                if drivers {
                    let _guard = peer.binding.drivers.lock().unwrap();
                    panic!("private control lock failure");
                } else {
                    let _guard = peer.pending.lock().unwrap();
                    panic!("private pending lock failure");
                }
            }))
            .is_err()
        );
        let result = unsafe {
            fixture.api.peer_attach.unwrap()(
                fixture.context,
                fixture.qso,
                Some(step),
                ptr::from_ref(&calls).cast_mut().cast(),
                &mut fixture.registration,
            )
        };
        peer.binding.drivers.clear_poison();
        peer.pending.clear_poison();
        assert_eq!(result, Status::Failed);
        assert!(fixture.registration.is_null());
        assert!(peer.pending.lock().unwrap().is_some());
        assert_eq!(calls.load(Ordering::Acquire), 0);
    }
    assert_eq!(
        unsafe {
            fixture.api.peer_attach.unwrap()(
                fixture.context,
                fixture.qso,
                Some(step),
                ptr::from_ref(&calls).cast_mut().cast(),
                &mut fixture.registration,
            )
        },
        Status::Ok
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    while calls.load(Ordering::Acquire) == 0 {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(!fixture.registration.is_null());
    let context = unsafe { &*fixture.context.cast::<crate::Context>() };
    {
        let _executor = context.runtime.enter();
        // An invalid teardown context must not consume any of these real
        // retained owners. Their ordinary off-executor Drop still joins them.
        unsafe {
            fixture.api.peer_detach.unwrap()(fixture.registration);
            fixture.api.peer_destroy.unwrap()(fixture.qso);
            fixture.api.account_destroy.unwrap()(fixture.account);
        }
    }
    let mut info = ffi::PeerInfo {
        struct_size: size_of::<ffi::PeerInfo>() as u32,
        abi_version: 1,
        ..unsafe { std::mem::zeroed() }
    };
    assert_eq!(
        unsafe { fixture.api.validate_pending.unwrap()(fixture.qso, &mut info) },
        Status::Ok
    );
}

#[test]
fn serial_direct_sends_preserve_readiness_credit_and_the_original_os_failure() {
    use crate::transport::direct::DirectSockets;
    struct Probe {
        qso: *mut ffi::Qso,
        idle: Option<tokio::runtime::Handle>,
        result: std::sync::mpsc::Sender<Result<(), String>>,
    }
    unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
        let probe = unsafe { &*opaque.cast::<Probe>() };
        let result = catch_unwind(AssertUnwindSafe(|| {
            let peer = unsafe { &*probe.qso.cast::<Peer>() };
            let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
            if let Some(idle) = &probe.idle {
                use std::{
                    future::Future,
                    task::{Context, Poll, Waker},
                };
                // The test owns this current-thread reactor and never drives it. Its real
                // loopback sockets cannot receive readiness credit before this first send.
                let _entered = idle.enter();
                let mut bind = std::pin::pin!(DirectSockets::bind(
                    "127.0.0.1:0".parse().unwrap(),
                    "127.0.0.1:0".parse().unwrap()
                ));
                let Poll::Ready(Ok(sockets)) =
                    bind.as_mut().poll(&mut Context::from_waker(Waker::noop()))
                else {
                    panic!("literal loopback binding was not immediate");
                };
                let original = std::mem::replace(
                    &mut serial.transport,
                    PeerTransport::Direct(Arc::new(sockets)),
                );
                serial.queue_control(peer, false);
                let packet = serial.control.as_ref().unwrap().clone();
                let blocked = serial.blocked_sends;
                let status = serial.send(peer, Channel::Control, &packet, None);
                serial.transport = original;
                assert_eq!(status, Status::Pending);
                assert_eq!(serial.blocked_sends, blocked + 1);
                assert!(matches!(
                    serial.writable.take(),
                    Some(crate::transport::driver::PeerWritable::Direct(
                        _,
                        Channel::Control
                    ))
                ));
            } else {
                // The initial control flush ran on this owner before the host
                // callback; a real ICMP error must retain its exact OS category.
                let observation = serial.receiver.observe(Instant::now()).unwrap();
                assert_eq!(
                    observation.session.first_cause,
                    Some(crate::session::Cause::TransportLost)
                );
                assert!(serial.cause_detail.starts_with(b"ConnectionRefused"));
                serial.cause_detail.fill(0);
                serial.remember(&"later failure");
                assert_eq!(serial.cause_detail, [0; 32]);
            }
            peer.binding.live.store(false, Ordering::Release);
            assert_eq!(
                serial.send(peer, Channel::Control, b"", None),
                Status::Closed
            );
            let mut encoded = rptadv_codec_client::EncodeResultRaw {
                struct_size: size_of::<rptadv_codec_client::EncodeResultRaw>() as u32,
                ..Default::default()
            };
            assert_eq!(
                unsafe {
                    peer_prepare_audio(
                        probe.qso,
                        ptr::null(),
                        0,
                        ptr::null_mut(),
                        0,
                        0,
                        ptr::from_mut(&mut encoded).cast(),
                    )
                },
                Status::Closed
            );
            assert_eq!(
                unsafe { peer_send_prepared(probe.qso, ffi::ByteSpan::default(), 0, 0) },
                Status::Closed
            );
            peer.binding.live.store(true, Ordering::Release);
        }))
        .map_err(|_| "serial direct-send contract failed".to_owned());
        let _ = probe.result.send(result);
        -1
    }
    let idle = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .unwrap();
    for pending in [true, false] {
        let mut fixture = DirectPeer::open();
        if !pending {
            let account = unsafe { &*fixture.account.cast::<crate::owner::Account>() };
            let sockets = account
                .state
                .lock()
                .unwrap()
                .active
                .as_ref()
                .unwrap()
                .network
                .direct_sockets()
                .unwrap();
            let target = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            let closed = target.local_addr().unwrap();
            drop(target);
            let runtime = unsafe { &*fixture.context.cast::<crate::Context>() };
            runtime.runtime.block_on(async {
                let socket = sockets.test_socket(Channel::Control);
                socket.connect(closed).await.unwrap();
                socket.writable().await.unwrap();
                socket.send(b"probe").await.unwrap();
            });
        }
        let (result, observed) = std::sync::mpsc::channel();
        let probe = Probe {
            qso: fixture.qso,
            idle: pending.then(|| idle.handle().clone()),
            result,
        };
        assert_eq!(
            unsafe {
                fixture.api.peer_attach.unwrap()(
                    fixture.context,
                    fixture.qso,
                    Some(step),
                    ptr::from_ref(&probe).cast_mut().cast(),
                    &mut fixture.registration,
                )
            },
            Status::Ok
        );
        let result = observed.recv_timeout(Duration::from_secs(3));
        // Join the callback before releasing its stack-owned Probe, including
        // on a failed assertion reported by the serial test body.
        unsafe { fixture.api.peer_detach.unwrap()(fixture.registration) };
        fixture.registration = ptr::null_mut();
        result.unwrap().unwrap();
    }
}

#[test]
fn proxy_credit_keeps_the_exact_control_packet_until_the_writer_resumes() {
    use crate::transport::proxy::{FlushOutcome, ProxyOutput, ProxyWriter};
    struct Probe {
        output: ProxyOutput,
        qso: *mut ffi::Qso,
        phase: AtomicUsize,
        result: std::sync::mpsc::Sender<Result<(), String>>,
    }
    unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
        let probe = unsafe { &*opaque.cast::<Probe>() };
        let phase = probe.phase.load(Ordering::Acquire);
        if phase == 1 {
            return 0;
        }
        let result = catch_unwind(AssertUnwindSafe(|| {
            let peer = unsafe { &*probe.qso.cast::<Peer>() };
            let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
            if phase == 0 {
                assert!(matches!(serial.transport, PeerTransport::Proxy(_)));
                // Only the test thread advances this real Proxy writer.
                serial.transport = PeerTransport::Proxy(probe.output.clone());
                serial.queue_control(peer, false);
                let packet = serial.control.as_ref().unwrap().clone();
                let mut queued = 0;
                loop {
                    match probe.output.try_queue(
                        ProxyRecord {
                            kind: ProxyKind::UdpControl,
                            address: peer.identity.address,
                            payload: &packet,
                        },
                        None,
                    ) {
                        Ok(()) => {
                            queued += 1;
                            assert!(queued < 65_536);
                        }
                        Err(crate::transport::proxy::QueueError::Full) => break,
                        Err(error) => panic!("unexpected queue failure: {error:?}"),
                    }
                }
                assert!(queued != 0);
                let blocked = serial.blocked_sends;
                serial.flush_control(peer);
                assert_eq!(serial.control.as_ref(), Some(&packet));
                serial.action(peer, Some(QsoAction::Heartbeat));
                assert_eq!(serial.control.as_ref(), Some(&packet));
                assert_eq!(serial.blocked_sends, blocked + 1);
                assert!(matches!(
                    serial.writable,
                    Some(crate::transport::driver::PeerWritable::Proxy { .. })
                ));
                probe.phase.store(1, Ordering::Release);
            } else {
                assert!(
                    serial.control.is_none(),
                    "ready owner did not flush its retained control packet"
                );
            }
        }))
        .map_err(|_| "Proxy control-credit contract failed".to_owned());
        if phase != 0 || result.is_err() {
            let _ = probe.result.send(result);
            -1
        } else {
            0
        }
    }
    let mut fixture = DirectPeer::with_proxy(true);
    let mut writer = ProxyWriter::new(tokio::io::sink());
    let (result, observed) = std::sync::mpsc::channel();
    let probe = Probe {
        output: writer.output(),
        qso: fixture.qso,
        phase: AtomicUsize::new(0),
        result,
    };
    assert_eq!(
        unsafe {
            fixture.api.peer_attach.unwrap()(
                fixture.context,
                fixture.qso,
                Some(step),
                ptr::from_ref(&probe).cast_mut().cast(),
                &mut fixture.registration,
            )
        },
        Status::Ok
    );
    let full = proxy_login::wait(|| probe.phase.load(Ordering::Acquire) == 1);
    let queued = probe.output.observe().admitted;
    let runtime = unsafe { &*fixture.context.cast::<crate::Context>() };
    let sent = runtime.runtime.block_on(writer.flush_one(Instant::now()));
    let admitted = full && proxy_login::wait(|| probe.output.observe().admitted == queued + 1);
    // Verify the empty control slot only after the owner independently retried its send.
    probe.phase.store(2, Ordering::Release);
    unsafe { fixture.api.peer_wake.unwrap()(fixture.registration) };
    let result = observed.recv_timeout(Duration::from_secs(3));
    unsafe { fixture.api.peer_detach.unwrap()(fixture.registration) };
    fixture.registration = ptr::null_mut();
    result.unwrap().unwrap();
    assert_eq!(sent, Ok(FlushOutcome::Sent));
    assert!(admitted);
}

#[test]
fn long_location_does_not_poison_heartbeat_serialization() {
    struct Probe {
        qso: *mut ffi::Qso,
        result: std::sync::mpsc::Sender<Result<(), String>>,
    }
    unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
        let probe = unsafe { &*opaque.cast::<Probe>() };
        let result = catch_unwind(AssertUnwindSafe(|| {
            let peer = unsafe { &*probe.qso.cast::<Peer>() };
            let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
            let long_location = "L".repeat(241);
            // The C record contains borrowed spans/scalars, never Rust owners;
            // keep its settings anchor alive while copying the replacement.
            let mut config = unsafe { ptr::read(serial.settings.as_abi()) };
            config.station.name = ffi::ByteSpan::default();
            config.station.location = span(&long_location);
            config.station.status_message = span("Updated");
            let replacement = Arc::new(
                unsafe {
                    crate::account::settings::PreparedSettings::copy(
                        &config,
                        &secrets("fixture-password"),
                    )
                }
                .unwrap(),
            );
            peer.binding.current.store(replacement);
            serial.event(peer, PeerEvent::Wake);
            assert!(
                serial.information.is_none(),
                "Connecting peers do not receive station information yet"
            );
            serial.control = None;
            serial.action(peer, Some(QsoAction::Heartbeat));
            let observation = serial.receiver.observe(Instant::now()).unwrap();
            assert_eq!(observation.session.first_cause, None);
            assert!(serial.control.is_some());
            let writer = crate::transport::proxy::ProxyWriter::new(tokio::io::sink());
            let output = writer.output();
            while output
                .try_queue(
                    ProxyRecord {
                        kind: ProxyKind::UdpControl,
                        address: peer.identity.address,
                        payload: &[0],
                    },
                    None,
                )
                .is_ok()
            {}
            let original = std::mem::replace(&mut serial.transport, PeerTransport::Proxy(output));
            serial.control = None;
            serial.queue_information();
            serial.flush_control(peer);
            assert_eq!(
                serial.information.as_deref(),
                Some(b"oNDATA\rUpdated\0".as_slice()),
                "metadata must retain its exact bytes while credit is full"
            );
            serial.transport = original;
            serial.information = None;
        }))
        .map_err(|_| "long location prevented a valid heartbeat".to_owned());
        let _ = probe.result.send(result);
        -1
    }
    let mut fixture = DirectPeer::open();
    let (result, observed) = std::sync::mpsc::channel();
    let probe = Probe {
        qso: fixture.qso,
        result,
    };
    assert_eq!(
        unsafe {
            fixture.api.peer_attach.unwrap()(
                fixture.context,
                fixture.qso,
                Some(step),
                ptr::from_ref(&probe).cast_mut().cast(),
                &mut fixture.registration,
            )
        },
        Status::Ok
    );
    let result = observed.recv_timeout(Duration::from_secs(3));
    unsafe { fixture.api.peer_detach.unwrap()(fixture.registration) };
    fixture.registration = ptr::null_mut();
    result.unwrap().unwrap();
}

#[test]
fn retired_serial_turn_and_failed_capabilities_cannot_enter_the_host() {
    struct Probe {
        qso: *mut ffi::Qso,
        result: std::sync::mpsc::Sender<Result<(), String>>,
    }
    unsafe extern "C" fn failed_observation(
        _: *const c_void,
        _: *mut rptadv_jitter_client::abi::Observation,
    ) -> i32 {
        -1
    }
    unsafe extern "C" fn count(opaque: *mut c_void) -> i32 {
        unsafe { &*opaque.cast::<AtomicUsize>() }.fetch_add(1, Ordering::Release);
        0
    }
    unsafe extern "C" fn step(opaque: *mut c_void) -> i32 {
        let probe = unsafe { &*opaque.cast::<Probe>() };
        let result = catch_unwind(AssertUnwindSafe(|| {
            let peer = unsafe { &*probe.qso.cast::<Peer>() };
            let resources = &peer.binding._resources;
            let mut descriptor = unsafe {
                ptr::read(
                    resources
                        .jitter_descriptor()
                        .cast::<rptadv_jitter_client::abi::Descriptor>(),
                )
            };
            descriptor.observe = Some(failed_observation);
            let origin = Instant::now();
            let playout = unsafe {
                Playout::new(
                    resources.catalog(),
                    Codec::GsmFr,
                    0.0,
                    ptr::from_ref(&descriptor).cast(),
                    origin,
                )
            }
            .unwrap();
            let coordinator = crate::account::coordination::Coordinator::new(
                crate::transport::routing::Router::new(
                    crate::account::Account::new(1, Vec::new(), Vec::new()).unwrap(),
                    1,
                    Duration::from_secs(30),
                )
                .unwrap(),
            )
            .unwrap();
            let replacement = Receiver::new(
                Qso::new(
                    peer.identity.clone(),
                    peer.generation,
                    timers(&peer.binding.settings.as_abi().policy),
                    origin,
                )
                .unwrap(),
                playout,
                CodecChoice::new(resources.catalog()).unwrap(),
                coordinator.port(
                    peer.identity.node_number,
                    peer.generation,
                    Arc::clone(&peer.control),
                ),
            );
            let original = {
                let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
                std::mem::replace(&mut serial.receiver, replacement)
            };
            let mut observation = ffi::PeerObservation {
                struct_size: size_of::<ffi::PeerObservation>() as u32,
                abi_version: 1,
                ..Default::default()
            };
            let observed = unsafe { peer_observe(probe.qso, &mut observation) };
            {
                let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
                serial.receiver = original; // Drop before the stack descriptor.
                let writer = crate::transport::proxy::ProxyWriter::new(tokio::io::sink());
                let output = writer.output();
                drop(writer); // A genuinely closed queue, not a fabricated IO result.
                let transport =
                    std::mem::replace(&mut serial.transport, PeerTransport::Proxy(output));
                let sent =
                    serial.send(peer, Channel::Control, &[0xc0, 201, 0, 1, 0, 0, 0, 0], None);
                serial.transport = transport;
                assert_eq!(sent, Status::Closed);
            }
            assert_eq!(observed, Status::Failed);
            peer.control.stop();
            assert_eq!(peer.validate(), Status::Closed);
            let calls = AtomicUsize::new(0);
            assert!(
                serial_turn(
                    peer,
                    Callback {
                        function: count,
                        context: ptr::from_ref(&calls).cast_mut().cast(),
                    },
                    PeerEvent::Wake
                )
                .is_none()
            );
            assert_eq!(calls.load(Ordering::Acquire), 0);
        }))
        .map_err(|_| "retired serial/capability contract failed".to_owned());
        let _ = probe.result.send(result);
        -1
    }
    let mut fixture = DirectPeer::open();
    let (result, observed) = std::sync::mpsc::channel();
    let probe = Probe {
        qso: fixture.qso,
        result,
    };
    assert_eq!(
        unsafe {
            fixture.api.peer_attach.unwrap()(
                fixture.context,
                fixture.qso,
                Some(step),
                ptr::from_ref(&probe).cast_mut().cast(),
                &mut fixture.registration,
            )
        },
        Status::Ok
    );
    let result = observed.recv_timeout(Duration::from_secs(3));
    unsafe { fixture.api.peer_detach.unwrap()(fixture.registration) };
    fixture.registration = ptr::null_mut();
    result.unwrap().unwrap();
}

#[test]
fn managed_refusal_uncertainty_and_terminal_drain_keep_the_original_pair() {
    use std::sync::atomic::AtomicBool;
    let tuple = ffi::JitterTimingMs {
        minimum_ms: 20,
        initial_ms: 40,
        maximum_ms: 100,
    };
    let edit = ffi::JitterTimingMs {
        minimum_ms: 40,
        initial_ms: 80,
        maximum_ms: 120,
    };
    struct Gate {
        held: AtomicBool,
        entered: AtomicBool,
    }
    unsafe extern "C" fn hold(context: *mut c_void) -> i32 {
        let gate = unsafe { &*context.cast::<Gate>() };
        gate.entered.store(true, Ordering::Release);
        while gate.held.load(Ordering::Acquire) {
            std::thread::park_timeout(Duration::from_millis(1));
        }
        0
    }
    struct Release<'a>(&'a Gate);
    impl Drop for Release<'_> {
        fn drop(&mut self) {
            self.0.held.store(false, Ordering::Release);
        }
    }
    for mode in 0..5 {
        let gate = Gate {
            held: AtomicBool::new(true),
            entered: AtomicBool::new(false),
        };
        let mut fixture = DirectPeer::open_with_timing(false, Some(tuple));
        let release = Release(&gate);
        let account = unsafe { &*fixture.account.cast::<crate::owner::Account>() };
        let binding = account.binding().unwrap();
        let api = fixture.api;
        let stage = api.account_set_prepared_jitter.unwrap();
        let exchange = api.account_exchange_prepared.unwrap();
        let mut candidate = ptr::null_mut();
        assert_eq!(
            unsafe {
                api.account_prepare.unwrap()(
                    fixture.context,
                    binding.settings.as_abi(),
                    &secrets("fixture-password"),
                    &mut candidate,
                )
            },
            Status::Ok
        );
        assert_eq!(
            unsafe { api.account_apply_prepared.unwrap()(fixture.account, candidate) },
            Status::Invalid
        );
        assert_eq!(unsafe { stage(candidate, &edit) }, Status::Ok);
        assert_eq!(
            unsafe {
                api.peer_attach.unwrap()(
                    fixture.context,
                    fixture.qso,
                    Some(hold),
                    ptr::from_ref(&gate).cast_mut().cast(),
                    &mut fixture.registration,
                )
            },
            Status::Ok
        );
        assert!(proxy_login::wait(|| gate.entered.load(Ordering::Acquire)));
        let mut out = ffi::ExchangeReceipt::default();
        assert_eq!(
            unsafe { exchange(fixture.account, candidate, 7, &mut out) },
            Status::Pending
        );
        let generation = out.account_generation;
        assert_eq!(
            unsafe { exchange(candidate, fixture.account, 8, &mut out) },
            Status::Full
        );
        assert_eq!((out.attempt, out.outcome), (0, 0));
        assert_eq!(
            unsafe { api.account_activate.unwrap()(candidate, None, ptr::null_mut()) },
            Status::Full
        );
        unsafe { api.account_destroy.unwrap()(candidate) };
        assert_eq!(
            unsafe { api.account_stop.unwrap()(candidate) },
            Status::Full
        );
        let wait_for = |expected: u32, out: &mut ffi::ExchangeReceipt| {
            assert!(proxy_login::wait(|| {
                let status = unsafe { exchange(fixture.account, candidate, 7, out) };
                status != Status::Full && out.outcome == expected
            }));
            assert_eq!((out.attempt, out.account_generation), (7, generation));
        };
        if matches!(mode, 0 | 4) {
            // Inject one negative acknowledgement at the existing owner-receipt boundary.
            // Compensation must then obtain a fresh acknowledgement from the actual QSO.
            let forward = binding.epoch.load_full().unwrap();
            let peer = unsafe { &*fixture.qso.cast::<Peer>() };
            let gated = binding.timing_gate.write().unwrap();
            peer.witness.record(&forward, false);
            binding.changed.notify_one();
            // The timing gate protects the refusal from a forward reapply while the serial
            // callback returns. Only the newly published compensation epoch may receive credit.
            drop(release);
            assert!(proxy_login::wait(|| binding
                .epoch
                .load()
                .as_ref()
                .is_some_and(|v| !Arc::ptr_eq(v, &forward))));
            if mode == 4 {
                let restore = binding.epoch.load_full().unwrap();
                peer.witness.record(&restore, false);
                binding.changed.notify_one();
                wait_for(4, &mut out);
                assert_eq!(
                    unsafe { api.account_stop.unwrap()(candidate) },
                    Status::Full
                );
            }
            drop(gated);
            unsafe { api.peer_wake.unwrap()(fixture.registration) };
            wait_for(3, &mut out);
            assert_eq!(
                unsafe { exchange(fixture.account, candidate, 7, &mut out) },
                Status::Failed
            );
        } else {
            if mode > 1 {
                // Drive the existing account transport-loss transition on the retained generation.
                binding.failure(
                    super::super::TransportFailure::Io(std::io::ErrorKind::ConnectionReset),
                    None,
                );
                wait_for(4, &mut out);
                assert_eq!(
                    unsafe { api.account_stop.unwrap()(candidate) },
                    Status::Full
                );
            }
            if mode == 3 {
                account
                    .state
                    .lock()
                    .unwrap()
                    .active
                    .as_ref()
                    .unwrap()
                    .bridge
                    .abort();
            }
            let address = fixture.account.addr();
            std::thread::scope(|scope| {
                let stopped = scope.spawn(move || unsafe {
                    api.account_stop.unwrap()(address as *mut ffi::Account)
                });
                assert!(proxy_login::wait(|| !binding.live.load(Ordering::Acquire)));
                wait_for(if mode == 1 { 1 } else { 4 }, &mut out);
                drop(release);
                assert_eq!(
                    stopped.join().unwrap(),
                    if mode == 3 {
                        Status::Failed
                    } else {
                        Status::Ok
                    }
                );
            });
            wait_for(if mode == 3 { 4 } else { 5 }, &mut out);
            if mode == 3 {
                assert_eq!(
                    unsafe { api.account_stop.unwrap()(fixture.account) },
                    Status::Failed
                );
                assert_eq!(
                    unsafe { api.account_stop.unwrap()(candidate) },
                    Status::Full
                );
                unsafe { api.account_destroy.unwrap()(candidate) };
                wait_for(4, &mut out);
                continue;
            }
        }
        assert_eq!(unsafe { api.account_stop.unwrap()(candidate) }, Status::Ok);
        unsafe { api.account_destroy.unwrap()(candidate) };
    }
}

#[path = "timing_review74.rs"]
mod timing_review74;

#[test]
fn legacy_retirement_retains_unconfirmed_driver_owners() {
    for panics in [false, true] {
        let fixture = DirectPeer::registered(false, None, false);
        // SAFETY: the fixture owns the active account until its destructor.
        let account = unsafe { &*fixture.account.cast::<crate::owner::Account>() };
        let binding = account.binding().unwrap();
        let (_producer, consumer) = crate::transport::mailbox::channel(binding.generation).unwrap();
        let (entered, observed) = std::sync::mpsc::channel();
        let driver = Arc::new(PeerDriver::attach(
            Arc::clone(&binding.runtime),
            Arc::new(crate::transport::driver::Control::default()),
            consumer,
            move |_| {
                entered.send(()).unwrap();
                assert!(!panics, "fixture driver failed to join successfully");
                None
            },
        ));
        observed.recv_timeout(Duration::from_secs(2)).unwrap();
        binding
            .drivers
            .lock()
            .unwrap()
            .push(super::super::exchange::Member {
                driver: Arc::clone(&driver),
                witness: Default::default(),
            });

        // SAFETY: retirement owns the active account and closes its child tasks.
        assert_eq!(
            unsafe { fixture.api.account_stop.unwrap()(fixture.account) },
            Status::Failed
        );
        let mut state = account.state.lock().unwrap();
        let (retained, drivers) = state
            .undrained
            .take()
            .expect("unconfirmed owner must be retained");
        assert!(Arc::ptr_eq(&retained, &binding));
        assert_eq!(drivers.len(), 1);
        assert!(Arc::ptr_eq(&drivers[0].driver, &driver));
        assert_eq!(driver.joined(), !panics);
        assert!(!drivers[0].witness.cleaned.load(Ordering::Acquire));
        // This test-created driver has neither native contexts nor a host callback.
        // Its Tokio task has exited. Release the retained fixture before teardown.
        state.drain = Some(Status::Ok);
    }
}

#[test]
fn destroy_keeps_the_account_when_its_first_stop_fails() {
    let fixture = DirectPeer::registered(false, None, false);
    // SAFETY: the fixture owns this account and its runtime.
    let account = unsafe { &*fixture.account.cast::<crate::owner::Account>() };
    let retained = Arc::downgrade(&account.state);
    {
        let state = account.state.lock().unwrap();
        assert!(state.drain.is_none() && state.undrained.is_none() && state.lease.is_none());
        state.active.as_ref().unwrap().bridge.abort();
    }
    // SAFETY: destroy must retain the live handle if the first stop fails.
    unsafe { fixture.api.account_destroy.unwrap()(fixture.account) };
    assert_eq!(retained.strong_count(), 1);
    let mut state = account.state.lock().unwrap();
    let (_, drivers) = state
        .undrained
        .take()
        .expect("failed bridge must retain its owner");
    assert!(drivers.is_empty());
    assert_eq!(state.drain, Some(Status::Failed));
    // The aborted fixture bridge was already joined and owned no peers.
    state.drain = Some(Status::Ok);
}

#[test]
fn a_poisoned_account_snapshot_cannot_commit_prepared_settings() {
    let runtime = Arc::new(
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap(),
    );
    let left = Box::new(crate::owner::Account::new(Arc::clone(&runtime), None, None));
    let right = Box::new(crate::owner::Account::new(runtime, None, None));
    let mut owners = [left.as_ref(), right.as_ref()];
    owners.sort_by_key(|account| ptr::from_ref(*account).addr());
    let [first, second] = owners;
    for first_is_prepared in [false, true] {
        let ordered = [first, second].map(|account| ptr::from_ref(account).addr());
        let [target, prepared] = if first_is_prepared {
            [ordered[1], ordered[0]]
        } else {
            ordered
        };
        std::thread::scope(|scope| {
            let held = second.operation.lock().unwrap();
            let worker = scope.spawn(move || {
                // SAFETY: both fixture accounts remain live through this thread's join.
                unsafe {
                    crate::owner::account_apply_prepared(
                        target as *mut ffi::Account,
                        prepared as *mut ffi::Account,
                    )
                }
            });
            assert!(proxy_login::wait(|| first
                .state
                .lock()
                .unwrap()
                .legacy_busy));
            assert!(
                catch_unwind(AssertUnwindSafe(|| {
                    let _state = first.state.lock().unwrap();
                    panic!("fixture snapshot owner panicked");
                }))
                .is_err()
            );
            drop(held);
            assert_eq!(worker.join().unwrap(), Status::Failed);
        });
        assert!(first.state.is_poisoned());
        first.state.clear_poison();
        assert!(!first.state.lock().unwrap().legacy_busy);
        assert!(!second.state.lock().unwrap().legacy_busy);
    }
}

#[test]
fn peer_timing_does_not_acknowledge_stale_or_unconfirmed_work() {
    use super::super::exchange::Epoch;

    struct Probe {
        qso: *mut ffi::Qso,
        result: std::sync::mpsc::Sender<([Option<bool>; 6], bool)>,
    }
    unsafe extern "C" fn inspect(context: *mut c_void) -> i32 {
        // SAFETY: the fixture retains this probe and QSO until its serial owner joins.
        let probe = unsafe { &*context.cast::<Probe>() };
        let peer = unsafe { &*probe.qso.cast::<Peer>() };
        // SAFETY: serial_turn releases its borrow before this synchronous callback.
        let serial = unsafe { (*peer.serial.get()).as_mut() }.unwrap();
        let initial = serial.settings.timing.unwrap();
        let epoch = |timing| {
            let mut settings = (*serial.settings).clone();
            settings.timing = Some(timing);
            Arc::new(Epoch {
                settings: Arc::new(settings),
            })
        };
        let poisoned = epoch(initial);
        let displaced = epoch(initial);
        let stopped = epoch(initial);
        // The timing client rejects this internally constructed out-of-order tuple.
        let refused = epoch(ffi::JitterTimingMs {
            initial_ms: initial.minimum_ms - 1,
            ..initial
        });
        let same_after_failure = epoch(initial);
        let changed = ffi::JitterTimingMs {
            initial_ms: 60,
            ..initial
        };
        let recovered = epoch(changed);
        let apply = |serial: &mut Serial, epoch: &Arc<Epoch>| {
            peer.binding.epoch.store(Some(Arc::clone(epoch)));
            serial.apply_timing_epoch(peer, epoch);
            peer.witness.observed_for_test(epoch)
        };
        let failed_write = catch_unwind(AssertUnwindSafe(|| {
            let _write = peer.binding.timing_gate.write().unwrap();
            panic!("fixture timing gate writer failed");
        }));
        let poison_ack = apply(serial, &poisoned);
        peer.binding.timing_gate.clear_poison();

        serial.apply_timing_epoch(peer, &displaced);
        let displaced_ack = peer.witness.observed_for_test(&displaced);
        peer.binding.live.store(false, Ordering::Release);
        let stopped_ack = apply(serial, &stopped);
        peer.binding.live.store(true, Ordering::Release);
        let refused_ack = apply(serial, &refused);
        let retained = serial.timing_uncertain && serial.settings.timing == Some(initial);
        let same_ack = apply(serial, &same_after_failure);
        let recovered_ack = apply(serial, &recovered);
        let confirmed = failed_write.is_err()
            && retained
            && !serial.timing_uncertain
            && serial.settings.timing == Some(changed);
        peer.binding.epoch.store(None);
        let _ = probe.result.send((
            [
                poison_ack,
                displaced_ack,
                stopped_ack,
                refused_ack,
                same_ack,
                recovered_ack,
            ],
            confirmed,
        ));
        -1
    }

    let (result, observed) = std::sync::mpsc::channel();
    let mut probe = Probe {
        qso: ptr::null_mut(),
        result,
    };
    let initial = ffi::JitterTimingMs {
        minimum_ms: 20,
        initial_ms: 40,
        maximum_ms: 100,
    };
    let mut fixture = DirectPeer::open_with_timing(false, Some(initial));
    probe.qso = fixture.qso;
    // SAFETY: the fixture's destructor joins before the probe can be released.
    assert_eq!(
        unsafe {
            fixture.api.peer_attach.unwrap()(
                fixture.context,
                fixture.qso,
                Some(inspect),
                ptr::from_mut(&mut probe).cast(),
                &mut fixture.registration,
            )
        },
        Status::Ok
    );
    let (acks, confirmed) = observed.recv_timeout(Duration::from_secs(3)).unwrap();
    assert_eq!(
        acks,
        [
            Some(false),
            None,
            None,
            Some(false),
            Some(false),
            Some(true)
        ]
    );
    assert!(confirmed);
}
