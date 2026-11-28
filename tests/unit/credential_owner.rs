//! Allocator witness for explicitly registered synthetic bytes on the calling test thread.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Receipt {
    pub(crate) started: u32,
    pub(crate) sealed: u32,
    pub(crate) growth: u32,
    pub(crate) dirty_growth: u32,
    pub(crate) dropped: u32,
    pub(crate) dirty_drop: u32,
    pub(crate) invalid: bool,
}

#[derive(Clone, Copy)]
struct Watch {
    source: usize,
    base: usize,
    offset: usize,
    length: usize,
    final_owner: bool,
    receipt: Receipt,
}

thread_local! {
    // Const-initialized, destructor-free TLS. Allocator callbacks do not allocate or log.
    static WATCH: Cell<Option<Watch>> = const { Cell::new(None) };
}

pub(crate) fn start(source: &[u8]) {
    assert!(!source.is_empty());
    WATCH.with(|cell| {
        assert!(cell.get().is_none());
        cell.set(Some(Watch {
            source: source.as_ptr().addr(),
            base: 0,
            offset: 0,
            length: source.len(),
            final_owner: false,
            receipt: Receipt::default(),
        }));
    });
}

pub(crate) fn receipt() -> Receipt {
    WATCH.with(|cell| cell.get().unwrap().receipt)
}

pub(crate) fn finish() -> Receipt {
    WATCH.with(|cell| cell.take().unwrap().receipt)
}

// Register by the borrowed fixture's exact address. Only the initialized password
// subrange is watched. Offsets and allocation provenance come from the real owner.
pub(crate) fn mark(source: &[u8], owner: &[u8], offset: usize, final_owner: bool) {
    WATCH.with(|cell| {
        let Some(mut w) = cell.get() else { return };
        if source.as_ptr().addr() != w.source || source.len() != w.length {
            return;
        }
        let Some(range) = owner
            .get(offset..)
            .and_then(|tail| tail.get(..source.len()))
        else {
            w.receipt.invalid = true;
            cell.set(Some(w));
            return;
        };
        if range != source || range.as_ptr() == source.as_ptr() {
            w.receipt.invalid = true;
            cell.set(Some(w));
            return;
        }
        w.base = owner.as_ptr().addr();
        w.offset = offset;
        w.final_owner = final_owner;
        if final_owner {
            w.receipt.sealed += 1;
        } else {
            w.receipt.started += 1;
        }
        cell.set(Some(w));
    });
}

struct Observer;

#[global_allocator]
static ALLOCATOR: Observer = Observer;

fn retiring(ptr: *mut u8, size: usize, realloc: bool) {
    let _ = WATCH.try_with(|cell| {
        let Some(mut w) = cell.get() else { return };
        if ptr.addr() != w.base {
            return;
        }
        // Disarm BEFORE calling System, including in-place realloc. The final
        // construction hook explicitly registers the new, still-live owner.
        w.base = 0;
        if w.offset > size || w.length > size - w.offset {
            w.receipt.invalid = true;
        } else {
            let mut dirty = false;
            for i in 0..w.length {
                // SAFETY: exact allocator-supplied base, checked Layout, and
                // only the initialized slice registered by mark; release has not run.
                dirty |= unsafe { ptr.add(w.offset + i).read_volatile() } != 0;
            }
            if realloc || !w.final_owner {
                w.receipt.growth += 1;
                w.receipt.dirty_growth += u32::from(dirty);
            } else {
                w.receipt.dropped += 1;
                w.receipt.dirty_drop += u32::from(dirty);
            }
        }
        cell.set(Some(w));
    });
}

// SAFETY: all allocation operations forward the original arguments unchanged.
unsafe impl GlobalAlloc for Observer {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        retiring(ptr, layout.size(), false);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        retiring(ptr, layout.size(), true);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

pub(crate) fn clean(r: Receipt, built_request: bool) -> bool {
    r.started == u32::from(built_request)
        && r.sealed == 1
        && r.growth == 0
        && r.dropped == 1
        && r.dirty_drop == 0
        && !r.invalid
}

const DIRECTORY: &str = "synthetic-directory-owner";
const PROXY: &str = "synthetic-proxy-owner";

#[test]
fn dormant_settings_wipe_only_at_last_backing_drop() {
    use crate::settings_fixture::{secrets, settings, span};
    use std::sync::Arc;
    let servers = [span("127.0.0.1:1")];
    let config = settings("K1ABC-R", "Site", &servers, &[]);
    let mut input = secrets(DIRECTORY);
    input.proxy_password = span(PROXY);
    let results = [DIRECTORY, PROXY].map(|watched| {
        start(watched.as_bytes());
        // Same enabled, resource-present copy path used by dormant account_prepare.
        let mut first = unsafe { crate::prepare_settings(&config, &input, true) }
            .unwrap()
            .unwrap();
        let retained = Arc::clone(&first);
        Arc::make_mut(&mut first).timing = None;
        drop(first);
        let interim = receipt();
        let retained_ok =
            retained.directory_login().password == DIRECTORY && retained.proxy_password() == PROXY;
        drop(retained);
        (
            interim.dropped == 0 && interim.sealed == 1 && retained_ok,
            finish(),
        )
    });
    eprintln!("DORMANT_OWNER_RELEASE {results:?}");
    assert!(
        results.iter().all(|(live, r)| *live && clean(*r, false)),
        "DORMANT_OWNER_RELEASE expected zero on last backing release"
    );
}

#[test]
fn rejected_settings_wipe_each_already_owned_secret() {
    use crate::{
        ffi::Status,
        settings_fixture::{secrets, settings, span},
    };
    let servers = [span("127.0.0.1:1")];
    // First rejection occurs before a proxy copy; late rejection follows both copies.
    // The allocator witness matches borrowed addresses. Share one allocation per fixture secret.
    let directory = DIRECTORY.to_owned();
    let proxy = PROXY.to_owned();
    let results = [
        (true, directory.as_str()),
        (false, directory.as_str()),
        (false, proxy.as_str()),
    ]
    .map(|(partial, watched)| {
        let mut config = settings("K1ABC-R", "Site", &servers, &[]);
        let mut input = secrets(&directory);
        input.proxy_password = span(if partial {
            "synthetic\ninvalid"
        } else {
            &proxy
        });
        if !partial {
            config.local_node = span("nondigit");
        }
        start(watched.as_bytes());
        let rejected = matches!(
            unsafe { crate::prepare_settings(&config, &input, true) },
            Err(Status::Invalid)
        );
        (rejected, finish())
    });
    eprintln!("REJECTED_OWNER_RELEASE {results:?}");
    assert!(
        results
            .iter()
            .all(|(invalid, r)| *invalid && clean(*r, false)),
        "REJECTED_OWNER_RELEASE expected zero before each failed prepare unwinds"
    );
}
