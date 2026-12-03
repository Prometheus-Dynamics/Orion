//! Byte-loop `memcpy`, `memmove`, `memset` and `memcmp` in place of compiler-builtins' unrolled
//! ones (feature `small-mem`). The device tier copies at most a frame (128 bytes) at a time, so
//! speed does not matter here and about 1 KiB of flash does. Volatile accesses keep LLVM from
//! turning the loops back into calls to themselves.

use core::ffi::c_void;
use core::ptr::{read_volatile, write_volatile};

#[inline(never)]
unsafe fn copy_bytes(d: *mut u8, s: *const u8, n: usize) {
    for i in 0..n {
        // SAFETY: the caller guarantees `n` valid bytes at both pointers.
        unsafe { write_volatile(d.add(i), read_volatile(s.add(i))) };
    }
}

#[inline(never)]
unsafe fn move_bytes(d: *mut u8, s: *const u8, n: usize) {
    if (d as usize) <= (s as usize) {
        // SAFETY: as for `copy_bytes`; copying forwards is correct when `d` is below `s`.
        unsafe { copy_bytes(d, s, n) };
        return;
    }
    for i in (0..n).rev() {
        // SAFETY: the caller guarantees `n` valid bytes at both pointers.
        unsafe { write_volatile(d.add(i), read_volatile(s.add(i))) };
    }
}

#[inline(never)]
unsafe fn set_bytes(d: *mut u8, value: u8, n: usize) {
    for i in 0..n {
        // SAFETY: the caller guarantees `n` writable bytes at `d`.
        unsafe { write_volatile(d.add(i), value) };
    }
}

#[unsafe(no_mangle)]
unsafe extern "C" fn memcpy(dest: *mut c_void, src: *const c_void, n: usize) -> *mut c_void {
    // SAFETY: the caller guarantees `n` valid bytes at both pointers.
    unsafe { copy_bytes(dest.cast(), src.cast(), n) };
    dest
}

#[unsafe(no_mangle)]
unsafe extern "C" fn memmove(dest: *mut c_void, src: *const c_void, n: usize) -> *mut c_void {
    // SAFETY: the caller guarantees `n` valid bytes at both pointers.
    unsafe { move_bytes(dest.cast(), src.cast(), n) };
    dest
}

#[unsafe(no_mangle)]
unsafe extern "C" fn memset(dest: *mut c_void, value: i32, n: usize) -> *mut c_void {
    // SAFETY: the caller guarantees `n` writable bytes at `dest`.
    unsafe { set_bytes(dest.cast(), value as u8, n) };
    dest
}

#[unsafe(no_mangle)]
unsafe extern "C" fn memcmp(a: *const c_void, b: *const c_void, n: usize) -> i32 {
    let (a, b) = (a.cast::<u8>(), b.cast::<u8>());
    for i in 0..n {
        // SAFETY: the caller guarantees `n` readable bytes at both pointers.
        let (x, y) = unsafe { (read_volatile(a.add(i)), read_volatile(b.add(i))) };
        if x != y {
            return i32::from(x) - i32::from(y);
        }
    }
    0
}

// The ARM EABI entry points LLVM calls directly on Cortex-M. compiler-builtins defines them with
// their own unrolled loops, so they are replaced too. Calling the private helpers keeps LLVM from
// turning `memcpy` inside `__aeabi_memcpy*` back into a self-recursive tail call.

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memcpy(dest: *mut u8, src: *const u8, n: usize) {
    // SAFETY: the same contract as `memcpy`.
    unsafe { copy_bytes(dest, src, n) };
}

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memcpy4(dest: *mut u8, src: *const u8, n: usize) {
    // SAFETY: the same contract as `memcpy`.
    unsafe { copy_bytes(dest, src, n) };
}

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memcpy8(dest: *mut u8, src: *const u8, n: usize) {
    // SAFETY: the same contract as `memcpy`.
    unsafe { copy_bytes(dest, src, n) };
}

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memmove(dest: *mut u8, src: *const u8, n: usize) {
    // SAFETY: the same contract as `memmove`.
    unsafe { move_bytes(dest, src, n) };
}

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memset(dest: *mut u8, n: usize, value: i32) {
    // SAFETY: the same contract as `memset`.
    unsafe { set_bytes(dest, value as u8, n) };
}

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memclr(dest: *mut u8, n: usize) {
    // SAFETY: the same contract as `memset`.
    unsafe { set_bytes(dest, 0, n) };
}

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memclr4(dest: *mut u8, n: usize) {
    // SAFETY: the same contract as `memset`.
    unsafe { set_bytes(dest, 0, n) };
}

#[unsafe(no_mangle)]
unsafe extern "C" fn __aeabi_memclr8(dest: *mut u8, n: usize) {
    // SAFETY: the same contract as `memset`.
    unsafe { set_bytes(dest, 0, n) };
}
