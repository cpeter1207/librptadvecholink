//! Versioned EchoLink provider boundary, independent of Asterisk and radio I/O.
//! The complete descriptor publishes lifecycle, network, prepared media and text.
#![deny(missing_docs)]

#[cfg(test)]
extern crate self as rptadv_echolink;
#[cfg(test)]
#[path = "../tests/unit/credential_owner.rs"]
mod credential_owner;
#[cfg(test)]
#[path = "../tests/support/settings.rs"]
mod settings_fixture;

pub mod account;
pub mod directory;
pub mod ffi;
pub mod media;
mod owner;
pub mod playout;
pub mod receive;
mod resources;
pub mod session;
pub mod transport;
pub mod wire;
use ffi::{AccountConfig, AccountSecrets, Descriptor, RuntimeConfig, Status};
use owner::{
    Account, account_activate, account_apply_prepared, account_destroy, account_observe,
    account_reconfigure, account_stop, dial, peer_attach, peer_destroy, peer_detach,
    peer_elapsed_ms, peer_info, peer_observe, peer_prepare_audio, peer_read, peer_reset_encoder,
    peer_send_prepared, peer_send_text, peer_set_deadline, peer_stop, peer_wake, validate_pending,
};
use std::{mem::size_of, ptr, sync::Arc};

struct Context {
    runtime: Arc<tokio::runtime::Runtime>,
    resources: Option<Arc<resources::Resources>>,
}

#[repr(C)]
struct RuntimePrefix {
    struct_size: u32,
    abi_version: u32,
    worker_threads: u32,
}

static DESCRIPTOR: Descriptor = Descriptor {
    released: ffi::ReleasedDescriptor {
        struct_size: size_of::<Descriptor>() as u32,
        abi_version: 1,
        capability: *b"rptadv.echolink.v1\0\0\0\0\0\0",
        capabilities: 15,
        context_create: Some(context_create),
        context_destroy: Some(context_destroy),
        account_prepare: Some(account_prepare),
        account_activate: Some(account_activate),
        account_reconfigure: Some(account_reconfigure),
        account_stop: Some(account_stop),
        account_destroy: Some(account_destroy),
        dial: Some(dial),
        validate_pending: Some(validate_pending),
        peer_info: Some(peer_info),
        peer_attach: Some(peer_attach),
        peer_stop: Some(peer_stop),
        peer_detach: Some(peer_detach),
        peer_wake: Some(peer_wake),
        peer_set_deadline: Some(peer_set_deadline),
        peer_destroy: Some(peer_destroy),
        peer_read: Some(peer_read),
        peer_prepare_audio: Some(peer_prepare_audio),
        peer_reset_encoder: Some(peer_reset_encoder),
        peer_send_prepared: Some(peer_send_prepared),
        peer_elapsed_ms: Some(peer_elapsed_ms),
        peer_send_text: Some(peer_send_text),
        account_apply_prepared: Some(account_apply_prepared),
        account_observe: Some(account_observe),
        peer_observe: Some(peer_observe),
    },
    peer_retire_egress: Some(owner::peer_retire_egress),
    peer_egress_observer: Some(owner::peer_egress_observer),
    account_set_prepared_jitter: Some(owner::account_set_prepared_jitter),
    account_exchange_prepared: Some(owner::account_exchange_prepared),
};

/// Borrow the immutable ABI-1 table while the shared library remains loaded.
#[unsafe(no_mangle)]
pub extern "C" fn rptadv_echolink_descriptor_v1() -> *const Descriptor {
    &DESCRIPTOR
}

unsafe fn record<'a, T>(pointer: *const T) -> Option<&'a T> {
    // SAFETY: caller supplies at least the readable size prefix for a nonnull pointer.
    let size = unsafe { pointer.cast::<u32>().as_ref() }?;
    if (*size as usize) < size_of::<T>() {
        return None;
    }
    // SAFETY: caller's size prefix promises a complete initialized aligned record.
    unsafe { pointer.as_ref() }
}

unsafe extern "C" fn context_create(
    config: *const RuntimeConfig,
    output: *mut *mut ffi::Context,
) -> Status {
    // SAFETY: caller owns writable output when it is nonnull.
    let Some(output) = (unsafe { output.as_mut() }) else {
        return Status::Invalid;
    };
    *output = ptr::null_mut();
    // SAFETY: configuration follows the sized-record contract.
    let Some(prefix) = (unsafe { record::<RuntimePrefix>(config.cast()) }) else {
        return Status::Invalid;
    };
    if prefix.abi_version != 1 || prefix.worker_threads > 256 {
        return Status::Invalid;
    }
    // Read optional resources only when the complete tail is actually present.
    let resources = if prefix.struct_size as usize >= size_of::<RuntimeConfig>() {
        match unsafe { resources::Resources::load(&*config) } {
            Ok(resources) => resources.map(Arc::new),
            Err(status) => return status,
        }
    } else {
        None
    };
    let workers = if prefix.worker_threads == 0 {
        std::thread::available_parallelism().map_or(1, |count| count.get().clamp(1, 4))
    } else {
        prefix.worker_threads as usize
    };
    // Tokio reports driver failures as Err but panics on OS worker-spawn
    // failure. Neither startup failure may unwind across this C boundary.
    let runtime = std::panic::catch_unwind(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("rpt-echo")
            .enable_all()
            .build()
    });
    let Ok(Ok(runtime)) = runtime else {
        return Status::Failed;
    };
    *output = Box::into_raw(Box::new(Context {
        runtime: Arc::new(runtime),
        resources,
    }))
    .cast();
    Status::Ok
}

unsafe extern "C" fn context_destroy(context: *mut ffi::Context) {
    if !context.is_null() {
        // SAFETY: caller transfers its once-owned live context allocation.
        drop(unsafe { Box::from_raw(context.cast::<Context>()) });
    }
}

unsafe extern "C" fn account_prepare(
    context: *mut ffi::Context,
    config: *const AccountConfig,
    secrets: *const AccountSecrets,
    output: *mut *mut ffi::Account,
) -> Status {
    unsafe {
        account_prepare_with(context, output, |resources| {
            prepare_settings(config, secrets, resources)
        })
    }
}

unsafe extern "C" fn account_prepare_timed(
    context: *mut ffi::Context,
    config: *const TimedAccountConfig,
    secrets: *const AccountSecrets,
    output: *mut *mut ffi::Account,
) -> Status {
    unsafe {
        account_prepare_with(context, output, |resources| {
            prepare_timed_settings(config, secrets, resources)
        })
    }
}

type PreparedAccount = Result<Option<Arc<account::settings::PreparedSettings>>, Status>;

unsafe fn account_prepare_with(
    context: *mut ffi::Context,
    output: *mut *mut ffi::Account,
    prepare: impl FnOnce(bool) -> PreparedAccount,
) -> Status {
    // SAFETY: caller owns writable output when it is nonnull.
    let Some(output) = (unsafe { output.as_mut() }) else {
        return Status::Invalid;
    };
    *output = ptr::null_mut();
    // SAFETY: context is borrowed from its live owner for this call.
    let Some(context) = (unsafe { context.cast::<Context>().as_ref() }) else {
        return Status::Invalid;
    };
    // Preparation owns configuration and credentials but performs no socket/login
    // operation. Activation/network capability remains separate and unpublished.
    let settings = match prepare(context.resources.is_some()) {
        Ok(settings) => settings,
        Err(status) => return status,
    };
    *output = Box::into_raw(Box::new(Account::new(
        Arc::clone(&context.runtime),
        context.resources.as_ref().map(Arc::clone),
        settings,
    )))
    .cast();
    Status::Ok
}

/// Explicit opt-in timing record accepted only by the companion's prepare operation.
#[repr(C)]
pub struct TimedAccountConfig {
    /// The complete legacy fields; struct_size describes this whole timed record.
    pub prefix: AccountConfig,
    /// Positive quiet interval from the most recent accepted original voice.
    pub receive_silence_timeout_ms: u32,
}

type PrepareTimed = unsafe extern "C" fn(
    *mut ffi::Context,
    *const TimedAccountConfig,
    *const AccountSecrets,
    *mut *mut ffi::Account,
) -> Status;

/// Optional receive-timing extension; it does not add a base descriptor flag.
#[repr(C)]
pub struct TimingDescriptor {
    /// Truthful readable extent of this optional table.
    pub struct_size: u32,
    /// Independent companion version (one).
    pub abi_version: u32,
    /// Prepare a dormant timed account with a base context from this same DSO.
    pub account_prepare_timed: Option<PrepareTimed>,
}

static TIMING_DESCRIPTOR: TimingDescriptor = TimingDescriptor {
    struct_size: size_of::<TimingDescriptor>() as u32,
    abi_version: 1,
    account_prepare_timed: Some(account_prepare_timed),
};

/// Borrow the optional receive-timing table while this same DSO remains loaded.
#[unsafe(no_mangle)]
pub extern "C" fn rptadv_echolink_timing_descriptor_v1() -> *const TimingDescriptor {
    &TIMING_DESCRIPTOR
}

/// Prepare the legacy sized prefix. Future bytes are ignored, not a mode switch.
unsafe fn prepare_settings(
    config: *const AccountConfig,
    secrets: *const AccountSecrets,
    resources: bool,
) -> PreparedAccount {
    let config = unsafe { record(config) }.ok_or(Status::Invalid)?;
    unsafe {
        prepare_settings_with(
            config,
            secrets,
            resources,
            account::ReceivePolicy::LegacyObserved,
        )
    }
}

unsafe fn prepare_timed_settings(
    config: *const TimedAccountConfig,
    secrets: *const AccountSecrets,
    resources: bool,
) -> PreparedAccount {
    // SAFETY: the caller provides the complete sized record identified by this entry.
    let config = unsafe { record(config) }.ok_or(Status::Invalid)?;
    let policy = std::num::NonZeroU32::new(config.receive_silence_timeout_ms)
        .map(account::ReceivePolicy::AcceptedOriginal)
        .ok_or(Status::Invalid)?;
    unsafe { prepare_settings_with(&config.prefix, secrets, resources, policy) }
}

/// Copy a complete candidate before any account lifecycle or network side effect.
unsafe fn prepare_settings_with(
    config: &AccountConfig,
    secrets: *const AccountSecrets,
    resources: bool,
    policy: account::ReceivePolicy,
) -> PreparedAccount {
    if config.abi_version != 1 || config.enabled > 1 {
        return Err(Status::Invalid);
    }
    if config.enabled == 0 {
        return Ok(None);
    }
    if !resources {
        return Err(Status::Unsupported);
    }
    let secrets = unsafe { record(secrets) }.ok_or(Status::Invalid)?;
    unsafe { account::settings::PreparedSettings::copy(config, secrets) }.map(|mut settings| {
        settings.receive_policy = policy;
        Some(Arc::new(settings))
    })
}

#[cfg(test)]
mod receive_silence_tests {
    use super::*;

    #[test]
    fn legacy_prefix_and_timed_extension_are_distinct_prepared_policies() {
        use crate::settings_fixture::{secrets, settings, span};
        use std::{num::NonZeroU32, time::Duration};

        assert_eq!(std::mem::offset_of!(TimedAccountConfig, prefix), 0);
        assert_eq!(
            std::mem::offset_of!(TimedAccountConfig, receive_silence_timeout_ms),
            size_of::<AccountConfig>()
        );
        let servers = [span("directory.example.invalid:5200")];
        let fixture = || settings("K1ABC-R", "Site", &servers, &[]);
        let secrets = secrets("fixture-directory-password");
        let legacy = unsafe { prepare_settings(&fixture(), &secrets, true) }
            .unwrap()
            .unwrap();
        assert_eq!(
            legacy.receive_policy,
            account::ReceivePolicy::LegacyObserved
        );
        assert_eq!(legacy.receive_policy.quiet(), Duration::from_millis(320));
        let mut extended = TimedAccountConfig {
            prefix: fixture(),
            receive_silence_timeout_ms: 500,
        };
        extended.prefix.struct_size = size_of::<TimedAccountConfig>() as u32;
        // Oversized inputs to the original entry remain unconditionally legacy.
        for size in [
            size_of::<AccountConfig>() + 1,
            size_of::<TimedAccountConfig>() - 1,
            size_of::<TimedAccountConfig>(),
        ] {
            extended.prefix.struct_size = size as u32;
            let long_legacy = unsafe { prepare_settings(&extended.prefix, &secrets, true) }
                .unwrap()
                .unwrap();
            assert!(legacy.same_network_policy(&long_legacy));
        }
        let prepare = |configured: &TimedAccountConfig| unsafe {
            prepare_timed_settings(configured, &secrets, true)
        };
        let default = prepare(&extended).unwrap().unwrap();
        assert!(legacy.requires_handoff(&default));
        assert!(!legacy.same_network_policy(&default));

        extended.receive_silence_timeout_ms = 680;
        let custom = prepare(&extended).unwrap().unwrap();
        for (prepared, interval) in [(&default, 500), (&custom, 680)] {
            assert_eq!(
                prepared.receive_policy,
                account::ReceivePolicy::AcceptedOriginal(NonZeroU32::new(interval).unwrap())
            );
        }
        assert!(!default.requires_handoff(&custom));
        assert!(!default.same_network_policy(&custom));
        assert!(custom.same_network_policy(&custom));

        extended.receive_silence_timeout_ms = 0;
        assert!(matches!(prepare(&extended), Err(Status::Invalid)));
        extended.receive_silence_timeout_ms = 500;
        extended.prefix.struct_size = size_of::<AccountConfig>() as u32 + 1;
        assert!(matches!(prepare(&extended), Err(Status::Invalid)));
    }
}
