use super::*;
use crate::{
    account::{Account, ReceivePolicy, coordination::Coordinator},
    directory::DirectoryEntry,
    transport::{driver::Control, routing::Router},
};
use libloading::Library;
use rptadv_codec_client::{CodecCatalog, ProfileId, ProviderSelection};
use std::{path::PathBuf, sync::Arc, time::Duration};

fn receive_dependencies() -> (CodecCatalog, Library, *const std::ffi::c_void) {
    let root = PathBuf::from(std::env::var_os("RPTADV_CODEC_DIR").unwrap());
    let catalog = CodecCatalog::load(&[ProviderSelection {
        path: root.join("librptadv_codec_gsm.so.1"),
        profiles: vec![ProfileId::GsmFr],
    }])
    .unwrap();
    let jitter =
        unsafe { Library::new(root.join("rpt_advanced/librptadv_jitter_adapter.so.1")) }.unwrap();
    let descriptor = unsafe {
        jitter
            .get::<unsafe extern "C" fn() -> *const std::ffi::c_void>(
                b"rptadv_jitter_adapter_descriptor_v1",
            )
            .unwrap()()
    };
    (catalog, jitter, descriptor)
}

#[test]
fn rejected_policy_does_not_change_existing_session_deadlines() {
    let (catalog, _jitter, descriptor) = receive_dependencies();
    let now = Instant::now();
    let timers = crate::session::Timers {
        heartbeat: Duration::from_secs(10),
        liveness: Duration::from_secs(100),
        connect: Duration::from_secs(30),
    };
    let qso = Qso::new(
        DirectoryEntry {
            node_number: 1,
            callsign: "K1ABC-R".into(),
            description: "Test".into(),
            address: "192.0.2.1".parse().unwrap(),
        },
        1,
        timers,
        now,
    )
    .unwrap();
    let router = Router::new(
        Account::new(1, vec![], vec![]).unwrap(),
        1,
        Duration::from_secs(1),
    )
    .unwrap();
    let coordinator = Coordinator::new(router).unwrap();
    let port = coordinator.port(1, 1, Arc::new(Control::default()));
    let playout = unsafe { Playout::new(&catalog, Codec::GsmFr, 0.0, descriptor, now) }.unwrap();
    let mut receiver = Receiver::new(qso, playout, CodecChoice::new(&catalog).unwrap(), port);
    assert!(matches!(
        receiver.reconfigure(f64::NAN, timers),
        Err(MediaError::Invalid)
    ));
    let invalid = crate::session::Timers {
        heartbeat: Duration::ZERO,
        ..timers
    };
    assert!(matches!(
        receiver.reconfigure(0.0, invalid),
        Err(MediaError::Invalid)
    ));
    assert_eq!(
        receiver.observe(now).unwrap().session.liveness_due_ms,
        30_000
    );
    let changed = crate::session::Timers {
        connect: Duration::from_secs(60),
        ..timers
    };
    receiver.reconfigure(-6.0, changed).unwrap();
    assert_eq!(
        receiver.observe(now).unwrap().session.liveness_due_ms,
        60_000
    );
}

#[test]
fn legacy_observed_and_managed_accepted_original_timing_remain_distinct() {
    exercise_receive_policy(ReceivePolicy::LegacyObserved);
    exercise_receive_policy(ReceivePolicy::AcceptedOriginal(
        std::num::NonZeroU32::new(500).unwrap(),
    ));
}

fn exercise_receive_policy(policy: ReceivePolicy) {
    use crate::{
        directory::DirectorySnapshot,
        transport::routing::RouteResult,
        wire::{Channel, write_control, write_voice},
    };

    struct Drain;
    impl PcmSink for Drain {
        fn audio(&mut self, _: u64, pcm: &[f32]) -> usize {
            pcm.len()
        }
        fn gap(&mut self, _: u64, samples: u32) -> u32 {
            samples
        }
    }

    let (catalog, _jitter, descriptor) = receive_dependencies();
    let now = Instant::now();
    let mut directory = DirectorySnapshot::new(Duration::from_secs(900));
    directory
        .update(b"@@@\n1\nK1ABC-R\nStation\n1\n192.0.2.1\n+++\n", now)
        .unwrap();
    let router = Router::new(
        Account::new(1, vec![], vec![]).unwrap(),
        1,
        Duration::from_secs(1),
    )
    .unwrap();
    let mut coordinator = Coordinator::new(router).unwrap();
    coordinator.set_receive_policy(policy);
    let mut connection = coordinator.router().dial(&directory, 1, now).unwrap();
    let qso = Qso::new(
        connection.identity.clone(),
        connection.generation,
        crate::session::Timers {
            heartbeat: Duration::from_secs(10),
            liveness: Duration::from_secs(100),
            connect: Duration::from_secs(30),
        },
        now,
    )
    .unwrap();
    let port = coordinator.port(1, connection.generation, Arc::new(Control::default()));
    let playout = unsafe { Playout::new(&catalog, Codec::GsmFr, 0.0, descriptor, now) }.unwrap();
    let mut receiver = Receiver::new(qso, playout, CodecChoice::new(&catalog).unwrap(), port);
    receiver.set_receive_policy(policy);
    assert!(!receiver.observe(now).unwrap().session.raw_receiving);
    let mut receive = |coordinator: &mut Coordinator, class, at, bytes: &[u8]| {
        let endpoint = match class {
            Channel::Control => "192.0.2.1:5199",
            Channel::Audio => "192.0.2.1:5198",
        };
        assert!(matches!(
            coordinator
                .router()
                .receive(&directory, class, endpoint.parse().unwrap(), at, bytes,),
            RouteResult::Routed
        ));
        connection.ingress.try_recv().unwrap()
    };

    let mut wire = [0; 1024];
    let len = write_control(
        &ControlPacket::Sdes {
            source: 1,
            callsign: "K1ABC-R".into(),
            station_name: "Station".into(),
            speex: false,
        },
        &mut wire,
    )
    .unwrap();
    let packet = receive(&mut coordinator, Channel::Control, now, &wire[..len]);
    assert!(matches!(
        receiver.packet(packet).unwrap(),
        Incoming::Action(QsoAction::Connected)
    ));

    let mut gsm = [0; 132];
    for frame in gsm.chunks_exact_mut(33) {
        frame[0] = 0xd0;
    }
    let len = write_voice(
        &VoicePacket {
            codec: Codec::GsmFr,
            marker: false,
            sequence: 100,
            timestamp: 640,
            ssrc: 1,
            payload: &gsm,
        },
        &mut wire,
    )
    .unwrap();
    let first = now + Duration::from_millis(20);
    let duplicate = first + Duration::from_millis(80);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for at in [first, duplicate] {
        let packet = receive(&mut coordinator, Channel::Audio, at, &wire[..len]);
        let decision = receiver.packet(packet).unwrap();
        let retained = matches!(decision, Incoming::Retained);
        if retained {
            assert!(runtime.block_on(coordinator.service()));
        } else {
            assert!(at == duplicate && matches!(decision, Incoming::Ignored));
        }
        let turn = receiver
            .poll(at + Duration::from_millis(5), false, &mut Drain)
            .unwrap();
        assert_eq!(turn.activity, (at == first).then_some(true));
        if retained {
            // The real account services the admitted/drain report before its next grant.
            assert!(runtime.block_on(coordinator.service()));
        }
        if at == first {
            assert_eq!(
                receiver.accepted_voice_at(),
                policy.managed().then_some(first)
            );
        }
    }
    let after = duplicate + Duration::from_millis(5);
    let anchor = if policy.managed() { first } else { duplicate };
    let check_boundary = |receiver: &Receiver, deadline: Instant| {
        for (time, keyed) in [
            (deadline - Duration::from_millis(1), true),
            (deadline, false),
        ] {
            assert_eq!(receiver.observe(time).unwrap().session.raw_receiving, keyed);
        }
    };
    check_boundary(&receiver, anchor + policy.quiet());
    assert_eq!(
        receiver.accepted_voice_at(),
        policy.managed().then_some(first)
    );
    if policy.managed() {
        assert_eq!(coordinator.deadline(after), Some(first + policy.quiet()));
        let custom = ReceivePolicy::AcceptedOriginal(std::num::NonZeroU32::new(680).unwrap());
        receiver.set_receive_policy(custom);
        coordinator.set_receive_policy(custom);
        assert_eq!(coordinator.deadline(after), Some(first + custom.quiet()));
        check_boundary(&receiver, first + custom.quiet());
        let expiry = first + custom.quiet();
        let other = [receiver.qso.deadline(), receiver.playout_deadline]
            .into_iter()
            .flatten()
            .min();
        assert_eq!(
            receiver.deadline(expiry - Duration::from_millis(1)),
            Some(other.map_or(expiry, |deadline| deadline.min(expiry)))
        );
        assert_eq!(receiver.deadline(expiry), other);
        assert_eq!(receiver.accepted_voice_at(), Some(first));
    }

    // Two different originals can share one clock sample when a socket
    // delivers queued datagrams together. Both can be admitted, but only
    // a newer clock sample renews selection, and neither should rekey it.
    let mut closing = after;
    let mut final_anchor = first;
    if policy.managed() {
        let burst = after + Duration::from_millis(5);
        for (sequence, timestamp) in [(101, 1280), (102, 1920)] {
            let len = write_voice(
                &VoicePacket {
                    codec: Codec::GsmFr,
                    marker: false,
                    sequence,
                    timestamp,
                    ssrc: 1,
                    payload: &gsm,
                },
                &mut wire,
            )
            .unwrap();
            let input = receive(&mut coordinator, Channel::Audio, burst, &wire[..len]);
            assert!(matches!(
                receiver.packet(input).unwrap(),
                Incoming::Retained
            ));
            assert!(runtime.block_on(coordinator.service()));
            let turn = receiver.poll(burst, false, &mut Drain).unwrap();
            assert_eq!(turn.activity, None);
            assert_eq!(receiver.highest_sequence, Some(sequence));
            assert_eq!(receiver.accepted_voice_at(), Some(burst));
            assert!(runtime.block_on(coordinator.service()));
        }
        check_boundary(&receiver, burst + Duration::from_millis(680));
        final_anchor = burst;
        closing = burst + Duration::from_millis(1);
    }

    let len = write_control(
        &ControlPacket::Bye {
            source: 1,
            reason: vec![],
        },
        &mut wire,
    )
    .unwrap();
    let packet = receive(&mut coordinator, Channel::Control, closing, &wire[..len]);
    assert!(matches!(
        receiver.packet(packet).unwrap(),
        Incoming::Action(QsoAction::Closing {
            cause: crate::session::Cause::RemoteBye,
            send_bye: false,
        })
    ));
    assert_eq!(receiver.state(), QsoState::Closing);
    assert!(!receiver.observe(closing).unwrap().session.raw_receiving);
    if policy.managed() {
        assert_ne!(
            receiver.deadline(closing),
            Some(final_anchor + Duration::from_millis(680))
        );
    }
}
