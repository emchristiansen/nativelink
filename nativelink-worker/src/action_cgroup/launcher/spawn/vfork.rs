// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Linux x86-64 clone3 with a private child stack and shared address space.
//! No libc, TLS, allocator, unwinding or parent stack writes in the child.
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use super::{CHDIR, EXEC, SETUP};

pub(super) struct Setup<'a> {
    pub keep: &'a [i32],
    pub stdio: [i32; 3],
    pub report: i32,
    pub cwd: *const libc::c_char,
    pub argv: *const *const libc::c_char,
    pub before_exec: &'a AtomicBool,
    pub published: &'a AtomicI32,
    #[cfg(test)]
    pub gate: Option<(i32, i32)>,
}

// The kernel returns on a different stack in the child. Do not execute a
// compiler-generated epilogue there. rdx carries the third SysV argument.
#[unsafe(naked)]
unsafe extern "C" fn clone(
    args: *const libc::clone_args,
    size: usize,
    setup: *const Setup<'_>,
) -> i64 {
    core::arch::naked_asm!(
        "mov eax, {clone3}",
        "syscall",
        "test rax, rax",
        "jnz 2f",
        "mov rsi, [rdi + {pidfd}]", // clone_args.pidfd points to the parent's fd number
        "mov esi, [rsi]",
        "mov rdi, rdx",
        "call {child}",
        "ud2",
        "2: ret",
        clone3 = const libc::SYS_clone3,
        pidfd = const core::mem::offset_of!(libc::clone_args, pidfd),
        child = sym child,
    )
}

pub(super) unsafe fn spawn(args: &mut libc::clone_args, setup: &Setup<'_>) -> i64 {
    // CLONE_CLEAR_SIGHAND resets caught signals before any shared-VM code.
    // Ignored signals are preserved, so reset SIGPIPE explicitly below.
    const CLONE_CLEAR_SIGHAND: u64 = 1 << 32;
    args.flags |= CLONE_CLEAR_SIGHAND | (libc::CLONE_VM | libc::CLONE_VFORK) as u64;
    let mut stack = [core::mem::MaybeUninit::<u128>::uninit(); 4096];
    args.stack = stack.as_mut_ptr() as u64;
    args.stack_size = size_of_val(&stack) as u64;
    // SAFETY: 16-byte aligned stack and borrowed inputs live until exec/exit.
    unsafe { clone(args, size_of_val(args), setup) }
}

unsafe extern "C" fn child(setup: &Setup<'_>, pidfd: i32) -> ! {
    // Linux x86-64 raw syscall ABI. Keep errno local to this stack.
    macro_rules! call {
        ($nr:expr, $a:expr, $b:expr, $c:expr) => {{
            let result: i64;
            core::arch::asm!("syscall",
                inlateout("rax") $nr => result, in("rdi") $a as u64,
                in("rsi") $b as u64, in("rdx") $c as u64, in("r10") 8usize,
                lateout("rcx") _, lateout("r11") _, options(nostack));
            result
        }};
    }

    // SAFETY: the parent prepared every buffer and descriptor before clone.
    // Publish only from the child, once the kernel has installed the pidfd.
    // A failed clone can write a number and then release it for reuse.
    unsafe {
        if setup
            .published
            .compare_exchange(-1, pidfd, Ordering::Release, Ordering::Relaxed)
            .is_err()
        {
            call!(libc::SYS_exit, 127i32, 0i32, 0i32);
            core::arch::asm!("ud2", options(noreturn));
        }
        macro_rules! check {
            ($stage:expr, $result:expr) => {{
                let rc = $result;
                if rc < 0 {
                    let [a, b, c, d] = (rc.wrapping_neg() as i32).to_ne_bytes();
                    let failure = [$stage, a, b, c, d];
                    while call!(libc::SYS_write, setup.report, failure.as_ptr(), 5i32)
                        == -i64::from(libc::EINTR)
                    {}
                    call!(libc::SYS_exit, 127i32, 0i32, 0i32);
                    core::arch::asm!("ud2", options(noreturn));
                }
            }};
        }
        let mut first = 0;
        for &fd in setup.keep {
            if fd >= first {
                if fd > first {
                    check!(
                        SETUP,
                        call!(libc::SYS_close_range, first, fd.wrapping_sub(1), 0i32)
                    );
                }
                first = fd.wrapping_add(1);
            }
        }
        check!(SETUP, call!(libc::SYS_close_range, first, u32::MAX, 0i32));
        for (target, &fd) in setup.stdio.iter().enumerate() {
            check!(SETUP, call!(libc::SYS_dup2, fd, target, 0i32));
            if fd > libc::STDERR_FILENO {
                call!(libc::SYS_close, fd, 0i32, 0i32);
            }
        }
        check!(CHDIR, call!(libc::SYS_chdir, setup.cwd, 0i32, 0i32));
        check!(SETUP, call!(libc::SYS_setpgid, 0i32, 0i32, 0i32));
        let default = [0u64; 4]; // kernel sigaction, including 8-byte mask
        check!(
            SETUP,
            call!(
                libc::SYS_rt_sigaction,
                libc::SIGPIPE,
                default.as_ptr(),
                0i32
            )
        );
        #[cfg(test)]
        if let Some((ready, gate)) = setup.gate {
            let mut byte = 1u8;
            check!(SETUP, call!(libc::SYS_write, ready, &raw const byte, 1i32));
            loop {
                let rc = call!(libc::SYS_read, gate, &raw mut byte, 1i32);
                if rc != -i64::from(libc::EINTR) {
                    check!(SETUP, rc);
                    break;
                }
            }
        }
        let empty = [0usize];
        setup.before_exec.store(false, Ordering::Release);
        check!(
            EXEC,
            call!(libc::SYS_execve, *setup.argv, setup.argv, empty.as_ptr())
        );
        core::arch::asm!("ud2", options(noreturn));
    }
}
