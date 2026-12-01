//! The Orion client for C.
//!
//! A small surface over the `orion` crate: connect, declare a topic and publish to it,
//! subscribe to one and read it. `include/orion.h` is the header, and its comments are the
//! reference. The library builds as `liborion_c.a` and as `liborion_c.so`, whose name on
//! disk and in the loader carries the major version.
//!
//! Every function here is the only place that touches a raw pointer from C. Each checks its
//! arguments, runs the Rust inside `catch_unwind` so a panic never crosses into C, and turns
//! the result into a status and a message the caller can ask for.

mod host_name;

use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::{Duration, Instant};

use orion::topics::{
    Back, Cursor, Field, FieldId, FieldType, Next, Publisher, SampleTime, Subscriber, TopicDecl,
    TopicError,
};
use orion::{Address, ClientError, Error, Options, Orion, Patience, Reply};

pub use host_name::{OrionHostName, orion_host_name, orion_set_host_name};

/// The major version of the surface. A change that breaks a caller raises it.
pub const ABI_MAJOR: u32 = 1;
/// The minor version. Something added raises it.
pub const ABI_MINOR: u32 = 0;

/// All is well.
pub const ORION_OK: i32 = 0;
/// An argument is null, not text, not a name, or out of range.
pub const ORION_E_ARGUMENT: i32 = -1;
/// The connection broke or the comm core went quiet.
pub const ORION_E_LOST: i32 = -2;
/// The comm core said no.
pub const ORION_E_REFUSED: i32 = -3;
/// The time allowed ran out.
pub const ORION_E_TIMEOUT: i32 = -4;
/// The caller's buffer is too small.
pub const ORION_E_BUFFER: i32 = -5;
/// The library was built for another major version than the caller.
pub const ORION_E_VERSION: i32 = -6;
/// Something inside the library went wrong.
pub const ORION_E_INTERNAL: i32 = -7;

/// Each answer within the connect timeout: [`Reply::Timeout`].
pub const ORION_REPLY_TIMEOUT: i32 = 0;
/// For as long as the node is heard from: [`Reply::Alive`].
pub const ORION_REPLY_ALIVE: i32 = 1;
/// Each answer within a bound of its own, apart from the connect timeout: [`Reply::Within`].
pub const ORION_REPLY_WITHIN: i32 = 2;

/// One field of a topic, as C gives it.
#[repr(C)]
#[derive(Debug)]
pub struct OrionField {
    /// The field's name.
    pub name: *const c_char,
    /// Its type: 1 bool, 2 int, 3 float, 4 text, 5 bytes.
    pub ty: u8,
    /// Its unit. May be null.
    pub unit: *const c_char,
}

/// Where a subscriber is, as C keeps it: [`orion_cursor`], and `after` of
/// [`orion_subscribe_back`].
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OrionCursor {
    /// The newest time read.
    pub time_ns: u64,
    /// The board's boot the time counts from.
    pub boot: u64,
    /// How many samples at exactly that time were read.
    pub n: u32,
    /// 0 when written, not read: the layout has no hidden padding.
    pub reserved: u32,
}

// The header's layout, checked where it is defined: 24 bytes, nothing hidden.
const _: () = {
    assert!(size_of::<OrionCursor>() == 24);
    assert!(std::mem::offset_of!(OrionCursor, boot) == 8);
    assert!(std::mem::offset_of!(OrionCursor, n) == 16);
    assert!(std::mem::offset_of!(OrionCursor, reserved) == 20);
};

/// One sample, as C receives it.
#[repr(C)]
#[derive(Debug, Default)]
pub struct OrionSample {
    /// Which field.
    pub field: u16,
    /// The time the sample belongs to.
    pub time_ns: u64,
    /// Bytes of the sample.
    pub len: usize,
    /// Samples lost before this one.
    pub skipped: u64,
}

/// A session.
#[derive(Debug)]
pub struct OrionHandle {
    orion: Orion,
}

/// A topic's publisher.
#[derive(Debug)]
pub struct OrionPublisher {
    publisher: Publisher,
}

/// A topic's subscriber.
#[derive(Debug)]
pub struct OrionSubscriber {
    subscriber: Subscriber,
    /// Samples lost since the last one handed to the caller.
    skipped: u64,
    /// The flags of the last sample handed to the caller.
    flags: u8,
}

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::default());
}

fn remember(message: &str) {
    let text = CString::new(message.replace('\0', " ")).unwrap_or_default();
    LAST_ERROR.with(|last| *last.borrow_mut() = text);
}

/// Why a call failed: its status, and what to say about it.
struct Failed(i32, String);

impl From<Error> for Failed {
    fn from(error: Error) -> Self {
        let status = match &error {
            Error::Client(ClientError::Io(io)) if io.kind() == std::io::ErrorKind::TimedOut => {
                ORION_E_TIMEOUT
            }
            _ if error.is_lost() => ORION_E_LOST,
            Error::Client(
                ClientError::Refused { .. }
                | ClientError::Rejected(_)
                | ClientError::Denied(_)
                | ClientError::OtherKey { .. }
                | ClientError::Revision { .. }
                | ClientError::Layout { .. },
            ) => ORION_E_REFUSED,
            // A board below the call's level: nothing was sent, so not a refusal.
            Error::Client(ClientError::Level { .. }) => ORION_E_VERSION,
            Error::Topic(TopicError::Invalid(_) | TopicError::Publish(_))
            | Error::Client(ClientError::PathTooLong { .. }) => ORION_E_ARGUMENT,
            _ => ORION_E_INTERNAL,
        };
        Self(status, error.to_string())
    }
}

impl From<TopicError> for Failed {
    fn from(error: TopicError) -> Self {
        Error::from(error).into()
    }
}

fn argument(what: &str) -> Failed {
    Failed(ORION_E_ARGUMENT, what.to_owned())
}

/// Runs `body`, turning a failure into its status and message, and a panic into
/// `ORION_E_INTERNAL`.
fn guarded(body: impl FnOnce() -> Result<i32, Failed>) -> i32 {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(Ok(status)) => status,
        Ok(Err(Failed(status, message))) => {
            remember(&message);
            status
        }
        Err(_) => {
            remember("the library panicked; close the handle");
            ORION_E_INTERNAL
        }
    }
}

/// The text at `pointer`.
///
/// # Safety
///
/// `pointer` is null or points to a NUL-terminated string that lives for `'a`.
unsafe fn text<'a>(pointer: *const c_char, what: &str) -> Result<&'a str, Failed> {
    if pointer.is_null() {
        return Err(argument(&format!("{what} is null")));
    }
    // SAFETY: not null, and the caller promises a NUL-terminated string that outlives `'a`.
    unsafe { CStr::from_ptr(pointer) }
        .to_str()
        .map_err(|_| argument(&format!("{what} is not UTF-8")))
}

/// Whether this library can serve a caller built against `major.minor`.
#[unsafe(no_mangle)]
pub extern "C" fn orion_check_version(major: u32, minor: u32) -> i32 {
    guarded(|| {
        // The minor is zero today, which makes this look like `==`. It is not, once it moves.
        #[allow(clippy::absurd_extreme_comparisons)]
        let served = major == ABI_MAJOR && minor <= ABI_MINOR;
        if served {
            Ok(ORION_OK)
        } else {
            Err(Failed(
                ORION_E_VERSION,
                format!(
                    "the caller was built for {major}.{minor}; this library is {ABI_MAJOR}.{ABI_MINOR}"
                ),
            ))
        }
    })
}

/// The calling thread's last failure, in words.
#[unsafe(no_mangle)]
pub extern "C" fn orion_last_error() -> *const c_char {
    LAST_ERROR.with(|last| last.borrow().as_ptr())
}

/// Connects to a comm core, trying until it is welcomed or refused.
///
/// # Safety
///
/// `address` is null or a NUL-terminated string; `name` is a NUL-terminated string; `out`
/// is null or points to space for one pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_connect(
    address: *const c_char,
    name: *const c_char,
    timeout_ms: u32,
    out: *mut *mut OrionHandle,
) -> i32 {
    // SAFETY: as the caller promised.
    unsafe { connect(address, name, timeout_ms, out, Patience::Forever) }
}

/// Connects to a comm core with one try.
///
/// # Safety
///
/// As [`orion_connect`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_connect_once(
    address: *const c_char,
    name: *const c_char,
    timeout_ms: u32,
    out: *mut *mut OrionHandle,
) -> i32 {
    // SAFETY: as the caller promised.
    unsafe { connect(address, name, timeout_ms, out, Patience::Once) }
}

/// # Safety
///
/// As [`orion_connect`].
unsafe fn connect(
    address: *const c_char,
    name: *const c_char,
    timeout_ms: u32,
    out: *mut *mut OrionHandle,
    patience: Patience,
) -> i32 {
    guarded(|| {
        if out.is_null() {
            return Err(argument("out is null"));
        }
        let address = if address.is_null() {
            Address::default()
        } else {
            // SAFETY: not null, and the caller promises a NUL-terminated string.
            unsafe { text(address, "address") }?
                .parse()
                .map_err(|error: String| argument(&error))?
        };
        // SAFETY: the caller promises a NUL-terminated string.
        let name = unsafe { text(name, "name") }?;
        let options = Options {
            timeout: Duration::from_millis(u64::from(timeout_ms.max(1))),
            patience,
            ..Options::default()
        };
        let orion = Orion::connect_with(&address, name, options)?;
        // SAFETY: `out` is not null and the caller promises space for one pointer.
        unsafe { out.write(Box::into_raw(Box::new(OrionHandle { orion }))) };
        Ok(ORION_OK)
    })
}

/// Sets how every later wait for an answer is bounded.
///
/// # Safety
///
/// `orion` is null or a handle from [`orion_connect`] that has not been closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_set_reply(
    orion: *mut OrionHandle,
    mode: i32,
    ceiling_ms: u32,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live handle as the caller promises.
        let handle = unsafe { orion.as_ref() }.ok_or_else(|| argument("orion is null"))?;
        let reply = match mode {
            ORION_REPLY_TIMEOUT => Reply::Timeout,
            ORION_REPLY_ALIVE => Reply::Alive {
                ceiling: (ceiling_ms > 0).then(|| Duration::from_millis(u64::from(ceiling_ms))),
            },
            ORION_REPLY_WITHIN if ceiling_ms > 0 => {
                Reply::Within(Duration::from_millis(u64::from(ceiling_ms)))
            }
            ORION_REPLY_WITHIN => return Err(argument("ORION_REPLY_WITHIN needs a bound")),
            _ => return Err(argument("mode is not an OrionReply")),
        };
        handle.orion.set_reply(reply);
        Ok(ORION_OK)
    })
}

/// Milliseconds since anything came from the node.
///
/// # Safety
///
/// `orion` is null or a handle from [`orion_connect`] that has not been closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_silent_for_ms(orion: *const OrionHandle) -> u64 {
    // SAFETY: null, or a live handle as the caller promises.
    unsafe { orion.as_ref() }.map_or(0, |handle| {
        u64::try_from(handle.orion.silent_for().as_millis()).unwrap_or(u64::MAX)
    })
}

/// Connects again after the session was lost, and says everything again.
///
/// # Safety
///
/// `orion` is null or a handle from [`orion_connect`] that has not been closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_reconnect(orion: *mut OrionHandle, timeout_ms: u32) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live handle as the caller promises.
        let handle = unsafe { orion.as_ref() }.ok_or_else(|| argument("orion is null"))?;
        let deadline = Instant::now() + Duration::from_millis(u64::from(timeout_ms));
        handle.orion.reconnect(|_| Instant::now() < deadline)?;
        Ok(ORION_OK)
    })
}

/// Keeps the session and takes in what the comm core sends.
///
/// # Safety
///
/// `orion` is null or a handle from [`orion_connect`] that has not been closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_pump(orion: *mut OrionHandle, wait_ms: u32) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live handle as the caller promises.
        let handle = unsafe { orion.as_ref() }.ok_or_else(|| argument("orion is null"))?;
        handle
            .orion
            .pump(Duration::from_millis(u64::from(wait_ms)))?;
        Ok(ORION_OK)
    })
}

/// Closes a session.
///
/// # Safety
///
/// `orion` is null or a handle from [`orion_connect`] that has not been closed. It must not
/// be used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_close(orion: *mut OrionHandle) {
    if !orion.is_null() {
        // SAFETY: not null, made by `Box::into_raw` in `orion_connect`, and not yet freed.
        let handle = unsafe { Box::from_raw(orion) };
        let _ = catch_unwind(AssertUnwindSafe(move || drop(handle)));
    }
}

/// Declares a topic and returns its publisher.
///
/// # Safety
///
/// `orion` is null or a live handle; `topic` is a NUL-terminated string; `fields` points to
/// `field_count` fields whose strings are NUL-terminated; `out` is null or points to space
/// for one pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_declare(
    orion: *mut OrionHandle,
    topic: *const c_char,
    fields: *const OrionField,
    field_count: usize,
    history: u32,
    max_payload: u32,
    out: *mut *mut OrionPublisher,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live handle as the caller promises.
        let handle = unsafe { orion.as_ref() }.ok_or_else(|| argument("orion is null"))?;
        if out.is_null() || fields.is_null() || field_count == 0 || field_count > 256 {
            return Err(argument(
                "out or fields is null, or there are no fields, or over 256",
            ));
        }
        // SAFETY: the caller promises a NUL-terminated string.
        let topic = unsafe { text(topic, "topic") }?;
        // SAFETY: not null, and the caller promises `field_count` fields there.
        let given = unsafe { std::slice::from_raw_parts(fields, field_count) };
        let mut declared = Vec::with_capacity(field_count);
        for field in given {
            let ty = match field.ty {
                1 => FieldType::Bool,
                2 => FieldType::Int,
                3 => FieldType::Float,
                4 => FieldType::Text,
                5 => FieldType::Bytes,
                other => return Err(argument(&format!("{other} is not a field type"))),
            };
            declared.push(Field {
                // SAFETY: the caller promises NUL-terminated strings in every field.
                name: unsafe { text(field.name, "a field's name") }?,
                ty,
                // SAFETY: as above; a null unit is no unit.
                unit: if field.unit.is_null() {
                    ""
                } else {
                    unsafe { text(field.unit, "a field's unit") }?
                },
                type_name: "",
            });
        }
        let publisher = handle.orion.declare(&TopicDecl {
            name: topic,
            fields: &declared,
            history,
            expiry_ms: 0,
            max_payload,
            on_subscribe: Default::default(),
        })?;
        // SAFETY: `out` is not null and the caller promises space for one pointer.
        unsafe { out.write(Box::into_raw(Box::new(OrionPublisher { publisher }))) };
        Ok(ORION_OK)
    })
}

/// Publishes one sample.
///
/// # Safety
///
/// `publisher` is null or a live publisher; `payload` points to `len` bytes, or is null with
/// `len` zero.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_publish(
    publisher: *mut OrionPublisher,
    field: u16,
    time_ns: u64,
    payload: *const u8,
    len: usize,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live publisher as the caller promises.
        let handle = unsafe { publisher.as_mut() }.ok_or_else(|| argument("publisher is null"))?;
        let payload = if len == 0 {
            &[][..]
        } else if payload.is_null() {
            return Err(argument("payload is null"));
        } else {
            // SAFETY: not null, and the caller promises `len` bytes there.
            unsafe { std::slice::from_raw_parts(payload, len) }
        };
        handle
            .publisher
            .publish(FieldId(field), SampleTime::from_nanos(time_ns), payload)?;
        Ok(ORION_OK)
    })
}

/// How many subscribers the topic has.
///
/// # Safety
///
/// `publisher` is null or a live publisher; `out` is null or points to a `u32`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_publisher_subscribers(
    publisher: *const OrionPublisher,
    out: *mut u32,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live publisher as the caller promises.
        let handle = unsafe { publisher.as_ref() }.ok_or_else(|| argument("publisher is null"))?;
        if out.is_null() {
            return Err(argument("out is null"));
        }
        // SAFETY: not null, and the caller promises a `u32` there.
        unsafe { out.write(handle.publisher.subscribers()) };
        Ok(ORION_OK)
    })
}

/// Frees a publisher.
///
/// # Safety
///
/// `publisher` is null or a live publisher. It must not be used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_publisher_free(publisher: *mut OrionPublisher) {
    if !publisher.is_null() {
        // SAFETY: not null, made by `Box::into_raw` in `orion_declare`, and not yet freed.
        let handle = unsafe { Box::from_raw(publisher) };
        let _ = catch_unwind(AssertUnwindSafe(move || drop(handle)));
    }
}

/// Subscribes to a topic. One nobody has declared yet is waited for.
///
/// # Safety
///
/// `orion` is null or a live handle; `topic` is a NUL-terminated string; `out` is null or
/// points to space for one pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_subscribe(
    orion: *mut OrionHandle,
    topic: *const c_char,
    out: *mut *mut OrionSubscriber,
) -> i32 {
    // SAFETY: as the caller promises, passed on.
    unsafe { orion_subscribe_back(orion, topic, 0, 0, std::ptr::null(), out) }
}

/// As [`orion_subscribe`], first sent what the topic keeps of the last `within_ms`, at most
/// `count` of each field's, or what came after `after`: [`orion::topics::Back`]. Zero and null
/// ask for nothing.
///
/// # Safety
///
/// As [`orion_subscribe`]; `after` is null or points to an `OrionCursor`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_subscribe_back(
    orion: *mut OrionHandle,
    topic: *const c_char,
    within_ms: u32,
    count: u32,
    after: *const OrionCursor,
    out: *mut *mut OrionSubscriber,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live handle as the caller promises.
        let handle = unsafe { orion.as_ref() }.ok_or_else(|| argument("orion is null"))?;
        if out.is_null() {
            return Err(argument("out is null"));
        }
        // SAFETY: the caller promises a NUL-terminated string.
        let topic = unsafe { text(topic, "topic") }?;
        // SAFETY: null, or an `OrionCursor` as the caller promises.
        let after = unsafe { after.as_ref() }.map(|after| Cursor {
            time: SampleTime::from_nanos(after.time_ns),
            n: after.n,
            boot: after.boot,
        });
        let back = Back {
            within: Duration::from_millis(u64::from(within_ms)),
            count,
            after,
        };
        let subscriber = OrionSubscriber {
            subscriber: handle.orion.subscribe_back(topic, &back)?,
            skipped: 0,
            flags: 0,
        };
        // SAFETY: `out` is not null and the caller promises space for one pointer.
        unsafe { out.write(Box::into_raw(Box::new(subscriber))) };
        Ok(ORION_OK)
    })
}

/// The flags of the sample [`orion_next`] or [`orion_latest`] last gave: `ORION_HISTORY`
/// (2) and `ORION_TRUNCATED` (4). 0 for a null handle.
///
/// # Safety
///
/// `subscriber` is null or a live subscriber.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_flags(subscriber: *const OrionSubscriber) -> i32 {
    // SAFETY: null, or a live subscriber as the caller promises.
    unsafe { subscriber.as_ref() }.map_or(0, |handle| i32::from(handle.flags))
}

/// Where the subscriber is, for `after` of [`orion_subscribe_back`]. 1 with a cursor in
/// `out`, 0 before it has read anything.
///
/// # Safety
///
/// `subscriber` is null or a live subscriber; `out` is null or points to an `OrionCursor`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_cursor(
    subscriber: *const OrionSubscriber,
    out: *mut OrionCursor,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live subscriber as the caller promises.
        let handle =
            unsafe { subscriber.as_ref() }.ok_or_else(|| argument("subscriber is null"))?;
        if out.is_null() {
            return Err(argument("out is null"));
        }
        let Some(cursor) = handle.subscriber.cursor() else {
            return Ok(0);
        };
        // SAFETY: not null, and the caller promises an `OrionCursor` there.
        unsafe {
            out.write(OrionCursor {
                time_ns: cursor.time.as_nanos(),
                boot: cursor.boot,
                n: cursor.n,
                reserved: 0,
            });
        }
        Ok(1)
    })
}

/// Sleeps until there is something to read. 1 if there is, 0 if the time ran out.
///
/// # Safety
///
/// `subscriber` is null or a live subscriber.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_wait(subscriber: *mut OrionSubscriber, wait_ms: u32) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live subscriber as the caller promises.
        let handle =
            unsafe { subscriber.as_mut() }.ok_or_else(|| argument("subscriber is null"))?;
        Ok(i32::from(
            handle
                .subscriber
                .wait(Duration::from_millis(u64::from(wait_ms)))?,
        ))
    })
}

/// Hands one sample to C: its facts in `sample`, its bytes in `buffer`.
///
/// # Safety
///
/// `sample` points to an `OrionSample`; `buffer` points to `capacity` bytes, or is null with
/// `capacity` zero.
unsafe fn hand_over(
    found: orion::topics::Sample<'_>,
    skipped: u64,
    sample: *mut OrionSample,
    buffer: *mut u8,
    capacity: usize,
) -> Result<i32, Failed> {
    let len = found.payload.len();
    // SAFETY: the caller promises an `OrionSample` there.
    unsafe {
        sample.write(OrionSample {
            field: found.field.0,
            time_ns: found.time.as_nanos(),
            len,
            skipped,
        });
    }
    if len > capacity {
        return Err(Failed(
            ORION_E_BUFFER,
            format!("the sample is {len} bytes and the buffer {capacity}"),
        ));
    }
    if len > 0 {
        // SAFETY: `buffer` holds `capacity >= len` bytes, as the caller promises, and the
        // sample's bytes are the library's own copy, so the two do not overlap.
        unsafe { std::ptr::copy_nonoverlapping(found.payload.as_ptr(), buffer, len) };
    }
    Ok(1)
}

/// The next sample. 1 with a sample, 0 with nothing new.
///
/// # Safety
///
/// `subscriber` is null or a live subscriber; `sample` is null or points to an
/// `OrionSample`; `buffer` points to `capacity` bytes, or is null with `capacity` zero.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_next(
    subscriber: *mut OrionSubscriber,
    sample: *mut OrionSample,
    buffer: *mut u8,
    capacity: usize,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live subscriber as the caller promises.
        let handle =
            unsafe { subscriber.as_mut() }.ok_or_else(|| argument("subscriber is null"))?;
        if sample.is_null() || (buffer.is_null() && capacity > 0) {
            return Err(argument("sample or buffer is null"));
        }
        loop {
            match handle.subscriber.next() {
                Next::Empty => return Ok(0),
                Next::Skipped(lost) => handle.skipped += lost,
                Next::Sample(found) => {
                    let skipped = std::mem::take(&mut handle.skipped);
                    handle.flags = found.flags.0;
                    // SAFETY: `sample` and `buffer` were checked above and are the caller's.
                    return unsafe { hand_over(found, skipped, sample, buffer, capacity) };
                }
            }
        }
    })
}

/// The newest sample of a field. 1 with a sample, 0 if there is none yet.
///
/// # Safety
///
/// As [`orion_next`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_latest(
    subscriber: *mut OrionSubscriber,
    field: u16,
    sample: *mut OrionSample,
    buffer: *mut u8,
    capacity: usize,
) -> i32 {
    guarded(|| {
        // SAFETY: null, or a live subscriber as the caller promises.
        let handle =
            unsafe { subscriber.as_mut() }.ok_or_else(|| argument("subscriber is null"))?;
        if sample.is_null() || (buffer.is_null() && capacity > 0) {
            return Err(argument("sample or buffer is null"));
        }
        match handle.subscriber.latest(FieldId(field)) {
            None => Ok(0),
            Some(found) => {
                handle.flags = found.flags.0;
                // SAFETY: `sample` and `buffer` were checked above and are the caller's.
                unsafe { hand_over(found, 0, sample, buffer, capacity) }
            }
        }
    })
}

/// Frees a subscriber.
///
/// # Safety
///
/// `subscriber` is null or a live subscriber. It must not be used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn orion_subscriber_free(subscriber: *mut OrionSubscriber) {
    if !subscriber.is_null() {
        // SAFETY: not null, made by `Box::into_raw` in `orion_subscribe_back`, and not yet freed.
        let handle = unsafe { Box::from_raw(subscriber) };
        let _ = catch_unwind(AssertUnwindSafe(move || drop(handle)));
    }
}
