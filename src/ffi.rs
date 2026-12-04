//! Shared C-compatible records; implementation owners remain private to this DSO.

pub use rptadv_peer_support::echolink::abi::*;
use std::{ffi::c_void, ops::Deref};

/// The released descriptor prefix, retained without a source dependency cycle.
pub type ReleasedDescriptor = rptadv_peer_support::echolink::abi::Descriptor;
/// Optional actual egress operations follow the complete released prefix.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct Descriptor {
    /// Released ABI1 table, whose struct_size describes this complete allocation.
    pub released: ReleasedDescriptor,
    /// Retire actual encoder/queued media; Pending clears token, Ok returns nonzero.
    pub peer_retire_egress: Option<unsafe extern "C" fn(*mut Qso, *mut u64) -> Status>,
    /// Retain a metadata-only observer before QSO destruction.
    pub peer_egress_observer:
        Option<unsafe extern "C" fn(*const Qso, *mut EgressObserver) -> Status>,
    /// Stage an explicit tuple on a dormant direct account.
    pub account_set_prepared_jitter:
        Option<unsafe extern "C" fn(*mut Account, *const JitterTimingMs) -> Status>,
    /// Begin or poll a retained direct-account policy exchange.
    pub account_exchange_prepared: Option<
        unsafe extern "C" fn(*mut Account, *mut Account, u64, *mut ExchangeReceipt) -> Status,
    >,
}
/// Direct QSO playout policy in milliseconds on its 8 kHz source clock.
#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct JitterTimingMs {
    /// Smallest adaptive delay.
    pub minimum_ms: u32,
    /// Delay on the next priming cycle.
    pub initial_ms: u32,
    /// Largest adaptive delay.
    pub maximum_ms: u32,
}
impl JitterTimingMs {
    pub(crate) fn delays(self) -> [u32; 3] {
        [self.minimum_ms, self.initial_ms, self.maximum_ms]
    }
}
/// Caller-sized receipt of an observed direct-account exchange.
#[repr(C)]
pub struct ExchangeReceipt {
    /// Caller-provided writable extent, at least 32 bytes.
    pub struct_size: u32,
    /// Exact ABI revision, one.
    pub abi_version: u32,
    /// Accepted caller ticket, or zero before acceptance.
    pub attempt: u64,
    /// Original live binding generation.
    pub account_generation: u64,
    /// Empty=0, pending=1, exchanged=2, restored=3, uncertain=4, drained=5.
    pub outcome: u32,
    /// Zero.
    pub reserved: u32,
}
impl Default for ExchangeReceipt {
    fn default() -> Self {
        Self {
            struct_size: std::mem::size_of::<Self>() as u32,
            abi_version: 1,
            attempt: 0,
            account_generation: 0,
            outcome: 0,
            reserved: 0,
        }
    }
}
impl Deref for Descriptor {
    type Target = ReleasedDescriptor;
    fn deref(&self) -> &Self::Target {
        &self.released
    }
}
/// Metadata survives QSO destruction without retaining its I/O owners. Caller
/// keeps provider code loaded until release; context is released exactly once.
#[repr(C)]
pub struct EgressObserver {
    /// Complete readable/writable size,32bytes.
    pub struct_size: u32,
    /// Exact revision,one.
    pub abi_version: u32,
    /// Owned metadata reference, never a socket/runtime/QSO reference.
    pub context: *mut c_void,
    /// Zero while live/queued,one only after destroyed and no queued media;-1invalid.
    pub disposed: Option<unsafe extern "C" fn(*const c_void) -> i32>,
    /// Release this context once, including after QSO/account/runtime destruction.
    pub release: Option<unsafe extern "C" fn(*mut c_void)>,
}
