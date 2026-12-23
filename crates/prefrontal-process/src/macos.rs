//! macOS: every child must be disclaimed of the daemon's TCC responsibility
//! before it executes, never detected afterwards.
//!
//! Terms. TCC is macOS's privacy-permission system; by default it holds the
//! spawning daemon "responsible" for a child's permission requests, so a
//! child could use or prompt for the daemon's grants. Setting
//! `responsibility_spawnattrs_setdisclaim` on a spawn's attributes
//! ("disclaiming") makes the child responsible for itself. A builder "arms"
//! its thread around the std spawn call it makes; the "receipt" is the pid the
//! interposed `posix_spawnp` records on an armed thread. POSIX_SPAWN_SETEXEC
//! makes posix_spawn replace the calling process's image instead of creating
//! a new process, like exec.
//!
//! Native route (std's posix_spawn, no fork): this module defines
//! `posix_spawnp` for the executable image, and the linker binds std's call to
//! it. Every call that reaches it is disclaimed, armed or not: the attribute
//! goes on the caller's attribute object, or on a temporary default one when
//! the caller passed none, and a spawn whose attribute cannot be set is
//! refused. Arming only adds the receipt. So another posix_spawnp on an armed
//! thread (a stolen or nested arm, a null-attribute call) cannot leave std's
//! child undisclaimed.
//!
//! Prevented before exec:
//! - libSystem lacks the disclaim or responsibility-query symbol: every spawn
//!   is refused with [`DisclaimUnavailable`].
//! - The override is not bound in this binary: a zero-child canary (an armed
//!   spawn of a nonexistent absolute path, once per process) must come back
//!   with the receipt and ENOENT. Otherwise every spawn takes the SETEXEC route.
//! - std forks where the route predicate expected posix_spawn: a
//!   pthread_atfork child handler calls `_exit(127)` in any child forked while
//!   its thread is armed, before anything can exec.
//!
//! Defense in depth, after std returns: the receipt must name exactly the pid
//! std returned, and macOS must not name another process responsible for it.
//! A -1 answer (an exited child, or a set-id program such as /bin/ps) is an
//! unavailable observation and is accepted; it verifies nothing. On failure
//! the child is killed and the native route is abandoned.
//!
//! SETEXEC route (std forks: setsid(), a changed PATH with a bare program, a
//! relative program with a cwd, or a native route that failed a check): the
//! builder's single pre_exec hook replaces the forked child with a disclaimed
//! image through posix_spawn + POSIX_SPAWN_SETEXEC. Everything it needs is
//! resolved in the parent, including the program's PATH lookup. Callers cannot
//! add pre_exec callbacks: one could exec an image before the disclaim.
//!
//! Known gap: spawns that never reach this image's posix_spawnp stay as they
//! were, undisclaimed. That is std's fork path used outside these builders
//! (a raw std::process::Command with a pre_exec hook, or a changed PATH with a
//! bare program), libSystem-internal spawns (system, popen, NSTask), and code
//! in other images (dylibs, frameworks).

use std::{
    collections::BTreeMap,
    ffi::{CStr, CString, OsStr, OsString},
    io,
    marker::PhantomData,
    os::unix::{ffi::OsStrExt, process::CommandExt},
    path::{Path, PathBuf},
    ptr,
    sync::{
        atomic::{AtomicBool, AtomicPtr, AtomicUsize, Ordering},
        Arc, OnceLock,
    },
};

use crate::DisclaimUnavailable;

mod redirect;
pub(crate) use redirect::command;

const SETDISCLAIM: &str = "responsibility_spawnattrs_setdisclaim";
const RESPONSIBLE: &str = "responsibility_get_pid_responsible_for_pid";

// Private libSystem ABI, looked up at run time: older macOS releases may not
// export it, so there must be no static linker reference.
type SetDisclaim = unsafe extern "C" fn(*mut libc::posix_spawnattr_t, libc::c_int) -> libc::c_int;
type GetResponsible = unsafe extern "C" fn(libc::pid_t) -> libc::pid_t;
type PosixSpawnp = unsafe extern "C" fn(
    *mut libc::pid_t,
    *const libc::c_char,
    *const libc::posix_spawn_file_actions_t,
    *const libc::posix_spawnattr_t,
    *const *mut libc::c_char,
    *const *mut libc::c_char,
) -> libc::c_int;

/// Everything the disclaimed routes need, resolved once per process.
struct Support {
    setter: SetDisclaim,
    responsible: GetResponsible,
    // Per-thread arm state and receipt pid, kept in pthread TSD rather than a
    // Rust thread_local so the atfork child handler can read them with no
    // allocation and no locks.
    state_key: libc::pthread_key_t,
    pid_key: libc::pthread_key_t,
}

static SUPPORT: OnceLock<Result<Support, &'static str>> = OnceLock::new();

fn system_symbol(name: &CStr) -> *mut libc::c_void {
    unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) }
}

/// Resolves the private symbols, creates the TSD keys and installs the atfork
/// guard. Returns the name of whatever is missing.
fn resolve(lookup: impl Fn(&CStr) -> *mut libc::c_void) -> Result<Support, &'static str> {
    let setter = lookup(c"responsibility_spawnattrs_setdisclaim");
    if setter.is_null() {
        return Err(SETDISCLAIM);
    }
    let responsible = lookup(c"responsibility_get_pid_responsible_for_pid");
    if responsible.is_null() {
        return Err(RESPONSIBLE);
    }
    real_posix_spawnp().ok_or("posix_spawnp")?;
    let mut keys = [0 as libc::pthread_key_t; 2];
    for key in &mut keys {
        if unsafe { libc::pthread_key_create(key, None) } != 0 {
            return Err("pthread_key_create");
        }
    }
    if unsafe { libc::pthread_atfork(None, None, Some(forked_while_armed_guard)) } != 0 {
        return Err("pthread_atfork");
    }
    Ok(Support {
        setter: unsafe { std::mem::transmute::<*mut libc::c_void, SetDisclaim>(setter) },
        responsible: unsafe {
            std::mem::transmute::<*mut libc::c_void, GetResponsible>(responsible)
        },
        state_key: keys[0],
        pid_key: keys[1],
    })
}

fn support() -> io::Result<&'static Support> {
    #[cfg(test)]
    if let Some(symbol) = tests::MISSING_SYMBOL.with(|missing| missing.get()) {
        return Err(unavailable(symbol));
    }
    match SUPPORT.get_or_init(|| {
        let resolved = resolve(system_symbol);
        if let Err(symbol) = &resolved {
            tracing::error!(
                symbol,
                "libSystem cannot disclaim TCC responsibility for children; every spawn is refused"
            );
        }
        resolved
    }) {
        Ok(support) => Ok(support),
        Err(symbol) => Err(unavailable(symbol)),
    }
}

fn unavailable(symbol: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, DisclaimUnavailable { symbol })
}

/// libSystem's `posix_spawnp`, looked up through libSystem's own handle so the
/// lookup cannot return this module's definition.
fn real_posix_spawnp() -> Option<PosixSpawnp> {
    static REAL: OnceLock<Option<PosixSpawnp>> = OnceLock::new();
    *REAL.get_or_init(|| unsafe {
        let handle = libc::dlopen(c"/usr/lib/libSystem.B.dylib".as_ptr(), libc::RTLD_LAZY);
        if handle.is_null() {
            return None;
        }
        let symbol = libc::dlsym(handle, c"posix_spawnp".as_ptr());
        let own = posix_spawnp as PosixSpawnp as *mut libc::c_void;
        if symbol.is_null() || symbol == own {
            return None;
        }
        Some(std::mem::transmute::<*mut libc::c_void, PosixSpawnp>(
            symbol,
        ))
    })
}

// Arm state, per thread: 0 is idle, otherwise `token << 2 | tag`. The token
// identifies one arm; the tag says whether that arm still waits for its
// posix_spawnp call (ARMED) or that call has written its receipt
// (DISCLAIMED).
const TAG_MASK: usize = 0b11;
const ARMED: usize = 1;
const DISCLAIMED: usize = 2;
static NEXT_TOKEN: AtomicUsize = AtomicUsize::new(1);

fn thread_value(key: libc::pthread_key_t) -> usize {
    unsafe { libc::pthread_getspecific(key) as usize }
}
/// Fails with the pthread error when the value could not be stored.
fn set_thread_value(key: libc::pthread_key_t, value: usize) -> io::Result<()> {
    check(unsafe { libc::pthread_setspecific(key, value as *const libc::c_void) })
}

/// Runs in the child of every fork() in this process, before fork() returns
/// there. A child forked while its thread is armed came from std taking its
/// fork path for a spawn that was meant to be disclaimed by posix_spawn, so it
/// dies before it can exec anything. Only an atomic load, a TSD read and
/// `_exit` happen here: no allocation, no locks.
extern "C" fn forked_while_armed_guard() {
    if let Some(Ok(support)) = SUPPORT.get() {
        if thread_value(support.state_key) & TAG_MASK == ARMED {
            unsafe { libc::_exit(127) };
        }
    }
}

/// Marks the current thread for the std spawn call that follows, so the
/// interposed `posix_spawnp` records a receipt for confirm. Arming does not
/// decide whether a child is disclaimed: every call through the override is.
/// An arm is keyed by a token, and a thread that is already armed refuses a
/// second arm instead of replacing it.
pub(crate) struct Armed {
    support: &'static Support,
    token: usize,
    // The state lives in this thread's TSD; the marker must not cross threads.
    _thread_bound: PhantomData<*const ()>,
}

impl Armed {
    fn new(support: &'static Support) -> io::Result<Self> {
        if thread_value(support.state_key) != 0 {
            return Err(io::Error::other(
                "a disclaimed spawn is already armed on this thread; nested arms are refused",
            ));
        }
        let token = NEXT_TOKEN.fetch_add(1, Ordering::Relaxed);
        set_thread_value(support.pid_key, 0)?;
        set_thread_value(support.state_key, token << 2 | ARMED)?;
        Ok(Armed {
            support,
            token,
            _thread_bound: PhantomData,
        })
    }
    /// The pid of the last child the override created on this thread while
    /// this arm was set (0 when that call failed), or None when no call
    /// reached the override.
    fn receipt(&self) -> Option<libc::pid_t> {
        (thread_value(self.support.state_key) == self.token << 2 | DISCLAIMED)
            .then(|| thread_value(self.support.pid_key) as libc::pid_t)
    }
}

impl Drop for Armed {
    fn drop(&mut self) {
        redirect::clear(self.token);
        if thread_value(self.support.state_key) >> 2 == self.token {
            // If clearing fails, the thread stays armed and its next arm is
            // refused, so a stale arm can never be mistaken for a new one.
            let _ = set_thread_value(self.support.state_key, 0);
            let _ = set_thread_value(self.support.pid_key, 0);
        }
    }
}

/// Replaces libSystem's `posix_spawnp` for this executable image. std on
/// macOS creates every posix_spawn child through this symbol, and the linker
/// resolves std's reference to this definition. Every call is disclaimed,
/// armed or not: the disclaim attribute is set on the caller's attribute
/// object, or on a temporary default one when the caller passed none. If it
/// cannot be set, the spawn is refused with that error; nothing passes
/// through undisclaimed. On an armed thread the call also records the child's
/// pid as the receipt.
///
/// # Safety
/// The same contract as libSystem's `posix_spawnp`: valid pointers, argv and
/// envp NULL-terminated, `attrp` and `file_actions` null or initialized.
#[no_mangle]
pub unsafe extern "C" fn posix_spawnp(
    pid: *mut libc::pid_t,
    file: *const libc::c_char,
    file_actions: *const libc::posix_spawn_file_actions_t,
    attrp: *const libc::posix_spawnattr_t,
    argv: *const *mut libc::c_char,
    envp: *const *mut libc::c_char,
) -> libc::c_int {
    let Some(real) = real_posix_spawnp() else {
        return libc::ENOSYS;
    };
    #[cfg(test)]
    if tests::SIMULATE_UNBOUND.with(|unbound| unbound.get()) {
        // Call libSystem directly, as if std's reference had bound there.
        return unsafe { real(pid, file, file_actions, attrp, argv, envp) };
    }
    let Ok(support) = support() else {
        // libSystem cannot set the disclaim attribute, so the child must not
        // be created at all.
        return libc::ENOTSUP;
    };
    let state = thread_value(support.state_key);
    let redirect = if state & TAG_MASK != 0 && !file.is_null() && !attrp.is_null() {
        // std supplies initialized attributes and the sentinel for a bare
        // program. Keep the resolved C string alive until libSystem returns.
        redirect::take(state >> 2, unsafe { CStr::from_ptr(file) })
    } else {
        None
    };
    let file = redirect
        .as_ref()
        .map_or(file, |redirect| redirect.path.as_ptr());
    let rc = if attrp.is_null() {
        // No attributes means libSystem's defaults: an initialized object
        // with no flags set is the same, plus the disclaim attribute.
        let mut defaults: libc::posix_spawnattr_t = ptr::null_mut();
        let rc = unsafe { libc::posix_spawnattr_init(&mut defaults) };
        if rc != 0 {
            return rc;
        }
        let mut rc = unsafe { (support.setter)(&mut defaults, 1) };
        if rc == 0 {
            rc = unsafe { real(pid, file, file_actions, &defaults, argv, envp) };
        }
        unsafe { libc::posix_spawnattr_destroy(&mut defaults) };
        rc
    } else {
        // posix_spawnattr_t is itself a pointer to libSystem's attribute
        // object, and std hands it over as const. The setter wants a mutable
        // posix_spawnattr_t, so pass a copy of that pointer; the write lands
        // in the same object passed on below.
        let mut attrs = unsafe { *attrp };
        let rc = unsafe { (support.setter)(&mut attrs, 1) };
        if rc != 0 {
            return rc;
        }
        unsafe { real(pid, file, file_actions, attrp, argv, envp) }
    };
    let state = thread_value(support.state_key);
    if state & TAG_MASK != 0 {
        let child = if rc == 0 && !pid.is_null() {
            unsafe { *pid }
        } else {
            0
        };
        // Pid first, then the state: if either write fails, confirm finds no
        // receipt or a wrong pid and rejects the child.
        if set_thread_value(support.pid_key, child as usize).is_ok() {
            let _ = set_thread_value(support.state_key, (state & !TAG_MASK) | DISCLAIMED);
        }
    }
    rc
}

/// Set when a check of a native (posix_spawn) child failed: every later spawn
/// in this process takes the forking SETEXEC route, which disclaims each
/// child by construction.
static NATIVE_ROUTE_BROKEN: AtomicBool = AtomicBool::new(false);

/// The binding canary's result, once it has run.
static CANARY: OnceLock<bool> = OnceLock::new();

/// Proves, once per process, that std's posix_spawnp call reaches this
/// module's definition in this very binary. An armed spawn of a nonexistent
/// absolute path goes through std's posix_spawn path and creates no child: it
/// must come back with this arm's receipt and ENOENT.
fn binding_verified(support: &'static Support) -> bool {
    *CANARY.get_or_init(|| {
        let Ok(armed) = Armed::new(support) else {
            tracing::error!("the binding canary could not arm its thread; every spawn takes the forking SETEXEC route");
            return false;
        };
        let result =
            std::process::Command::new("/nonexistent/prefrontal-process/disclaim-binding-canary")
                .spawn();
        let receipt = armed.receipt();
        drop(armed);
        let verified = match result {
            Err(error) => receipt.is_some() && error.raw_os_error() == Some(libc::ENOENT),
            Ok(mut child) => {
                let _ = child.kill();
                let _ = child.wait();
                false
            }
        };
        if verified {
            tracing::info!("disclaimed spawns use posix_spawn: the posix_spawnp override is bound");
        } else {
            tracing::error!(
                "std's posix_spawnp call does not reach the disclaiming override in this binary; \
                 every spawn takes the forking SETEXEC route"
            );
        }
        verified
    })
}

fn native_route_trusted(support: &'static Support) -> bool {
    !NATIVE_ROUTE_BROKEN.load(Ordering::Acquire) && binding_verified(support)
}

/// Whether the native route is in use in this process: libSystem supports
/// disclaiming, the binding canary passed and no later check failed. The
/// first call runs the canary (one spawn attempt that creates no child), so a
/// daemon calls this once at boot, before its first child.
pub fn native_route_verified() -> bool {
    support().is_ok_and(native_route_trusted)
}

/// The answer [`native_route_verified`] would give, without running anything:
/// None until the canary has run (or libSystem support was first resolved),
/// so a health probe can read it without spawning.
pub fn native_route_status() -> Option<bool> {
    match SUPPORT.get()? {
        Err(_) => Some(false),
        Ok(_) => CANARY
            .get()
            .map(|verified| *verified && !NATIVE_ROUTE_BROKEN.load(Ordering::Acquire)),
    }
}

/// Whether std will create this command with its posix_spawn path rather
/// than fork()+exec. This mirrors std's own conditions for Apple targets;
/// the builders never set uid, gid, groups, chroot or setsid, so only these
/// remain. A wrong "true" is stopped by the atfork guard before exec; a wrong
/// "false" only costs a fork.
fn std_uses_posix_spawn(command: &std::process::Command, clear_env: bool) -> bool {
    let program = command.get_program().as_bytes();
    let program_is_path = program.contains(&b'/');
    // std treats env_clear as a PATH change; set and removed variables both
    // appear in get_envs.
    let path_changed = clear_env || command.get_envs().any(|(key, _)| key == "PATH");
    if path_changed && !program_is_path {
        // posix_spawnp searches the parent's PATH, not the child's.
        return false;
    }
    if command.get_current_dir().is_some() && program_is_path && program[0] != b'/' {
        // With a cwd, macOS posix_spawn launches a relative program path but
        // returns ENOENT anyway, so std forks for that shape.
        return false;
    }
    true
}

/// Chooses the route for one spawn. `setsid` builders take the SETEXEC route,
/// whose hook starts the new session itself.
pub(crate) fn prepare(
    command: &mut std::process::Command,
    bare_program: Option<&OsStr>,
    git_executable: bool,
    clear_env: bool,
    setsid: bool,
    hooked: &mut bool,
    slot: &Arc<ImageSlot>,
) -> io::Result<Option<Armed>> {
    let support = support()?;
    let native = !*hooked
        && !setsid
        && std_uses_posix_spawn(command, clear_env)
        && native_route_trusted(support);
    let (image, redirect) = if native {
        let redirect = bare_program
            .map(|program| redirect::Redirect::resolve(command, program, clear_env))
            .transpose()?;
        (None, redirect)
    } else {
        (
            Some(image_for(
                command,
                bare_program,
                clear_env,
                setsid,
                support,
            )?),
            None,
        )
    };
    // Both routes check the real executable, not the sentinel std sees.
    let program = match (&image, &redirect) {
        (Some(image), _) => OsStr::from_bytes(image.path.as_bytes()),
        (_, Some(redirect)) => OsStr::from_bytes(redirect.path.as_bytes()),
        _ => command.get_program(),
    };
    crate::git_macos::check(
        Path::new(program),
        command.get_current_dir(),
        git_executable,
    )?;
    let Some(image) = image else {
        let arm = Armed::new(support)?;
        if let Some(redirect) = redirect {
            redirect.install(arm.token)?;
        }
        return Ok(Some(arm));
    };
    slot.replace(image);
    if !*hooked {
        install_setexec_hook(command, slot);
        *hooked = true;
    }
    Ok(None)
}

pub(crate) fn spawn_error(arm: Option<&Armed>, program: &OsStr, error: io::Error) -> io::Error {
    if matches!(error.raw_os_error(), Some(libc::ENOENT | libc::ENOTDIR))
        && arm.is_some_and(|arm| redirect::pending(arm.token))
    {
        // The sentinel reached libSystem without a substitution. Report the
        // caller's program, not the private path that can never execute.
        return io::Error::new(error.kind(), format!("spawning {program:?}: {error}"));
    }
    error
}

/// Checks the child std returned before the builder hands it out. On the
/// native route the arm's receipt must name exactly this pid. On both routes
/// macOS must not report anyone else responsible for the child (it reports
/// the child itself, or -1 for a child it will not describe; see
/// [`responsibility_failure`]). On failure the caller kills the child, and a native
/// failure moves every later spawn to the SETEXEC route.
pub(crate) fn confirm(armed: Option<Armed>, pid: u32, program: &OsStr) -> io::Result<()> {
    let support = match &armed {
        Some(armed) => armed.support,
        None => support()?,
    };
    let pid = libc::pid_t::try_from(pid).unwrap_or(0);
    let native = armed.is_some();
    let failure = match armed {
        _ if pid <= 0 => Some("std reported no valid child pid"),
        Some(armed) => match armed.receipt() {
            Some(receipt) if receipt == pid => responsibility_failure(support, pid),
            Some(_) => Some("the interposed posix_spawnp created a different process"),
            None => Some("std created it without the interposed posix_spawnp"),
        },
        None => responsibility_failure(support, pid),
    };
    let Some(reason) = failure else {
        return Ok(());
    };
    if native {
        NATIVE_ROUTE_BROKEN.store(true, Ordering::Release);
    }
    let program = program.to_string_lossy();
    tracing::error!(
        %program,
        reason,
        native,
        "a child was not disclaimed of TCC responsibility; it is killed and later spawns use the SETEXEC route"
    );
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("spawning {program}: the child was not disclaimed of the daemon's TCC responsibility ({reason}); it was killed"),
    ))
}

fn responsibility_failure(support: &Support, pid: libc::pid_t) -> Option<&'static str> {
    match unsafe { (support.responsible)(pid) } {
        owner if owner == pid => None,
        // macOS answers -1 for a child it will not describe: one that already
        // exited, or a set-id program such as /bin/ps that this process may
        // not inspect. -1 is an unavailable observation, not a verification:
        // the guarantee for such a child is the disclaim attribute every
        // spawn carries. A real answer naming anyone else is refused, as
        // defense in depth.
        -1 => None,
        _ => Some("macOS reports another process responsible for the child"),
    }
}

/// Kills a child that failed [`confirm`], with its process group when it
/// leads one, so a child started with process_group(0) takes its
/// descendants with it. A pid that is not positive is refused with
/// [`InvalidKillTarget`]: kill(0) or kill(-1) would signal the daemon's own
/// process group or every process it may signal.
pub(crate) fn kill_rejected(pid: u32) -> io::Result<()> {
    let target = libc::pid_t::try_from(pid).unwrap_or(0);
    if target <= 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            InvalidKillTarget { pid },
        ));
    }
    unsafe {
        if libc::getpgid(target) == target {
            libc::kill(-target, libc::SIGKILL);
        }
        libc::kill(target, libc::SIGKILL);
    }
    Ok(())
}

/// A rejected child's pid that cannot be signalled safely (not a positive
/// pid_t).
#[derive(Debug)]
pub(crate) struct InvalidKillTarget {
    pid: u32,
}

impl std::fmt::Display for InvalidKillTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "refusing to kill pid {}: not a positive process id",
            self.pid
        )
    }
}

impl std::error::Error for InvalidKillTarget {}

#[derive(Debug)]
struct Attributes(libc::posix_spawnattr_t);
// Own the initialized allocation for the hook's entire lifetime. It is
// immutable after preparation; libSystem only reads it during SETEXEC.
unsafe impl Send for Attributes {}
unsafe impl Sync for Attributes {}
impl Drop for Attributes {
    fn drop(&mut self) {
        unsafe {
            libc::posix_spawnattr_destroy(&mut self.0);
        }
    }
}
fn check(rc: libc::c_int) -> io::Result<()> {
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(rc))
    }
}
fn attributes(setter: SetDisclaim) -> io::Result<Attributes> {
    let mut raw = ptr::null_mut();
    unsafe {
        check(libc::posix_spawnattr_init(&mut raw))?;
    }
    let mut attrs = Attributes(raw);
    unsafe {
        check(libc::posix_spawnattr_setflags(
            &mut attrs.0,
            libc::POSIX_SPAWN_SETEXEC as i16,
        ))?;
        check(setter(&mut attrs.0, 1))?;
    }
    Ok(attrs)
}
fn cstring(value: &OsStr) -> io::Result<CString> {
    CString::new(value.as_bytes()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "process argument or environment contains NUL",
        )
    })
}

/// The path the child will execute. A bare program name is looked up in the
/// child's PATH here, in the parent, the way execvp would in the child
/// (default "/usr/bin:/bin"; empty entries mean the child's cwd), so the
/// forked child never searches PATH or touches `environ`.
pub(crate) fn resolve_program(
    program: &OsStr,
    search_path: Option<&OsStr>,
    cwd: Option<&Path>,
) -> io::Result<PathBuf> {
    if program.as_bytes().contains(&b'/') {
        return Ok(PathBuf::from(program));
    }
    let search = search_path.map_or(b"/usr/bin:/bin".as_slice(), OsStrExt::as_bytes);
    let mut denied = false;
    for dir in search.split(|byte| *byte == b':') {
        let dir = if dir.is_empty() { b".".as_slice() } else { dir };
        let candidate = Path::new(OsStr::from_bytes(dir)).join(program);
        // The child resolves a relative entry against its own cwd.
        let on_disk = match cwd {
            Some(cwd) if candidate.is_relative() => cwd.join(&candidate),
            _ => candidate.clone(),
        };
        if !on_disk.is_file() {
            continue;
        }
        let path = cstring(on_disk.as_os_str())?;
        if unsafe { libc::access(path.as_ptr(), libc::X_OK) } == 0 {
            return Ok(candidate);
        }
        denied = true;
    }
    Err(io::Error::from_raw_os_error(if denied {
        libc::EACCES
    } else {
        libc::ENOENT
    }))
}

/// Builds what the SETEXEC hook execs for the builder's current settings.
fn image_for(
    command: &std::process::Command,
    bare_program: Option<&OsStr>,
    clear_env: bool,
    setsid: bool,
    support: &Support,
) -> io::Result<Image> {
    // Allocate and resolve everything in the parent, never in the forked
    // child. Rust applies stdio, cwd and process_group before pre_exec.
    let attrs = attributes(support.setter)?;
    let program = bare_program.unwrap_or_else(|| command.get_program());
    let argv: Vec<CString> = std::iter::once(program)
        .chain(command.get_args())
        .map(cstring)
        .collect::<io::Result<_>>()?;
    let mut environment: BTreeMap<OsString, OsString> = if clear_env {
        BTreeMap::new()
    } else {
        std::env::vars_os().collect()
    };
    for (key, value) in command.get_envs() {
        if let Some(value) = value {
            environment.insert(key.into(), value.into());
        } else {
            environment.remove(key);
        }
    }
    let path = resolve_program(
        program,
        environment.get(OsStr::new("PATH")).map(OsString::as_os_str),
        command.get_current_dir(),
    )?;
    let path = cstring(path.as_os_str())?;
    let env: Vec<CString> = environment
        .into_iter()
        .map(|(key, value)| {
            let mut entry = key;
            entry.push("=");
            entry.push(value);
            cstring(&entry)
        })
        .collect::<io::Result<_>>()?;
    let argv_ptrs = argv
        .iter()
        .map(|s| s.as_ptr().cast_mut())
        .chain(std::iter::once(ptr::null_mut()))
        .collect();
    let env_ptrs = env
        .iter()
        .map(|s| s.as_ptr().cast_mut())
        .chain(std::iter::once(ptr::null_mut()))
        .collect();
    Ok(Image {
        attrs,
        setsid,
        path,
        _argv: argv,
        _env: env,
        argv_ptrs,
        env_ptrs,
    })
}

/// The builder's one SETEXEC hook reads the image from here, so a reused
/// builder replaces the image instead of stacking another pre_exec closure.
/// The builder is borrowed mutably for each spawn and std returns from spawn
/// only after the child has exec'd or failed, so no spawn of this builder can
/// be reading an image while it is replaced. A forked child reads its own copy
/// of this memory.
#[derive(Debug, Default)]
pub(crate) struct ImageSlot {
    current: AtomicPtr<Image>,
}

impl ImageSlot {
    fn replace(&self, image: Image) {
        let old = self
            .current
            .swap(Box::into_raw(Box::new(image)), Ordering::AcqRel);
        if !old.is_null() {
            drop(unsafe { Box::from_raw(old) });
        }
    }
}

impl Drop for ImageSlot {
    fn drop(&mut self) {
        let current = *self.current.get_mut();
        if !current.is_null() {
            drop(unsafe { Box::from_raw(current) });
        }
    }
}

fn install_setexec_hook(command: &mut std::process::Command, slot: &Arc<ImageSlot>) {
    let slot = slot.clone();
    unsafe {
        command.pre_exec(move || {
            // One atomic load in the forked child; the image was built in the
            // parent.
            let image = slot.current.load(Ordering::Acquire);
            if image.is_null() {
                return Err(io::Error::from_raw_os_error(libc::EINVAL));
            }
            (*image).exec()
        });
    }
}

#[derive(Debug)]
struct Image {
    attrs: Attributes,
    setsid: bool,
    path: CString,
    _argv: Vec<CString>,
    _env: Vec<CString>,
    argv_ptrs: Vec<*mut libc::c_char>,
    env_ptrs: Vec<*mut libc::c_char>,
}
// The pointers refer exclusively to the retained, immutable CString buffers.
unsafe impl Send for Image {}
unsafe impl Sync for Image {}
impl Image {
    /// Runs in the forked child. It only reads buffers prepared in the parent,
    /// starts a new session when the builder asked for one, and calls
    /// libSystem's posix_spawn (not the interposed posix_spawnp): no PATH
    /// search, no `environ` change, no allocation. An OS-error io::Error is a
    /// packed integer, so the failure paths allocate nothing either.
    fn exec(&self) -> io::Result<()> {
        if self.setsid && unsafe { libc::setsid() } == -1 {
            return Err(io::Error::last_os_error());
        }
        let mut pid = 0;
        let rc = unsafe {
            libc::posix_spawn(
                &mut pid,
                self.path.as_ptr(),
                ptr::null(),
                &self.attrs.0,
                self.argv_ptrs.as_ptr(),
                self.env_ptrs.as_ptr(),
            )
        };
        // SETEXEC does not return on success. The standard spawn error pipe
        // conveys the real errno to the caller if exec fails.
        if rc == 0 {
            Err(io::Error::from_raw_os_error(libc::EIO))
        } else {
            check(rc)
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::Command;
    use std::{cell::Cell, time::Duration};

    thread_local! {
        /// Makes [`support`] on this thread report the named symbol missing.
        pub(crate) static MISSING_SYMBOL: Cell<Option<&'static str>> = const { Cell::new(None) };
        /// Makes the override on this thread act as if std's call had bound
        /// to libSystem directly.
        pub(crate) static SIMULATE_UNBOUND: Cell<bool> = const { Cell::new(false) };
    }

    /// A fresh marker path next to the test binary, inside the target dir.
    fn marker(name: &str) -> PathBuf {
        let path = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .join(format!("prefrontal-process-{name}-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn native_route_is_chosen_only_where_std_uses_posix_spawn() {
        let native = |build: &dyn Fn(&mut std::process::Command) -> bool, program: &str| {
            let mut command = std::process::Command::new(program);
            let clear_env = build(&mut command);
            std_uses_posix_spawn(&command, clear_env)
        };
        assert!(native(&|_| false, "git"));
        assert!(native(
            &|c| {
                c.current_dir("/");
                false
            },
            "git"
        ));
        assert!(native(
            &|c| {
                c.env("A", "1").env_remove("B");
                false
            },
            "git"
        ));
        assert!(native(
            &|c| {
                c.env_clear();
                true
            },
            "/usr/bin/env"
        ));
        assert!(native(
            &|c| {
                c.env("PATH", "/bin");
                false
            },
            "/bin/sh"
        ));
        assert!(native(
            &|c| {
                c.current_dir("/");
                false
            },
            "/bin/sh"
        ));
        assert!(native(&|_| false, "./relative"));
        // posix_spawnp would search the parent's PATH, not the child's.
        assert!(!native(
            &|c| {
                c.env("PATH", "/bin");
                false
            },
            "git"
        ));
        assert!(!native(
            &|c| {
                c.env_remove("PATH");
                false
            },
            "git"
        ));
        assert!(!native(
            &|c| {
                c.env_clear();
                true
            },
            "git"
        ));
        // With a cwd, macOS posix_spawn launches a relative program path but
        // returns ENOENT anyway, so std forks for that shape.
        assert!(!native(
            &|c| {
                c.current_dir("/");
                false
            },
            "./relative"
        ));
    }

    #[test]
    fn a_missing_disclaim_symbol_refuses_every_spawn() {
        let resolved = resolve(|name| {
            if name == c"responsibility_spawnattrs_setdisclaim" {
                ptr::null_mut()
            } else {
                system_symbol(name)
            }
        });
        assert_eq!(resolved.err(), Some(SETDISCLAIM));
        let resolved = resolve(|name| {
            if name == c"responsibility_get_pid_responsible_for_pid" {
                ptr::null_mut()
            } else {
                system_symbol(name)
            }
        });
        assert_eq!(resolved.err(), Some(RESPONSIBLE));

        let marker = marker("missing-setter");
        MISSING_SYMBOL.with(|missing| missing.set(Some(SETDISCLAIM)));
        let refused = Command::new("/usr/bin/touch").arg(&marker).status();
        MISSING_SYMBOL.with(|missing| missing.set(None));
        let error = refused.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        let unavailable = error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<DisclaimUnavailable>())
            .expect("typed DisclaimUnavailable error");
        assert_eq!(unavailable.symbol(), SETDISCLAIM);
        assert!(error.to_string().contains(SETDISCLAIM), "{error}");
        assert!(!marker.exists(), "a refused spawn must not run the child");
    }

    #[test]
    fn the_binding_canary_passes_in_this_binary() {
        let support = support().unwrap();
        assert!(binding_verified(support));
        // Once the canary ran, the cached status answers without spawning.
        assert!(native_route_status().is_some());
        // The binding canary leaves the thread idle.
        assert_eq!(thread_value(support.state_key), 0);
    }

    #[test]
    fn output_with_an_unbound_override_kills_the_child_before_it_acts() {
        let support = support().unwrap();
        assert!(
            binding_verified(support),
            "the real binding must hold first"
        );
        let marker = marker("unbound-output");
        let script = format!("sleep 1; touch '{}'", marker.display());
        SIMULATE_UNBOUND.with(|unbound| unbound.set(true));
        let result = Command::new("/bin/sh").args(["-c", &script]).output();
        SIMULATE_UNBOUND.with(|unbound| unbound.set(false));
        let error = result.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied, "{error}");
        assert!(
            error
                .to_string()
                .contains("without the interposed posix_spawnp"),
            "{error}"
        );
        assert!(NATIVE_ROUTE_BROKEN.swap(false, Ordering::AcqRel));
        std::thread::sleep(Duration::from_millis(1500));
        assert!(
            !marker.exists(),
            "an undisclaimed child must be killed before it can act"
        );
    }

    #[test]
    fn an_unsubstituted_sentinel_fails_without_exposing_its_path() {
        let support = support().unwrap();
        assert!(binding_verified(support));
        let marker = marker("unbound-bare");
        let mut command = Command::new("touch");
        command.arg(&marker).env("PATH", "/usr/bin:/bin");
        SIMULATE_UNBOUND.with(|unbound| unbound.set(true));
        let result = command.output();
        SIMULATE_UNBOUND.with(|unbound| unbound.set(false));
        let error = result.unwrap_err();
        assert!(matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
        ));
        assert!(error.to_string().contains("touch"), "{error}");
        assert!(!error.to_string().contains("/dev/null"), "{error}");
        assert!(!marker.exists(), "an unsubstituted path must not execute");
        assert!(command.output().unwrap().status.success());
        assert!(marker.exists(), "the builder can retry with a fresh arm");
        std::fs::remove_file(marker).unwrap();
    }

    #[test]
    fn a_child_forked_while_armed_dies_before_exec() {
        let support = support().unwrap();
        let marker = marker("forked-while-armed");
        let armed = Armed::new(support).unwrap();
        let mut command = std::process::Command::new("/usr/bin/touch");
        command.arg(&marker);
        // Any pre_exec hook makes std fork: the shape the route predicate
        // would have to mispredict.
        unsafe {
            command.pre_exec(|| Ok(()));
        }
        let mut child = command.spawn().unwrap();
        let status = child.wait().unwrap();
        let error = confirm(Some(armed), child.id(), OsStr::new("touch")).unwrap_err();
        assert!(NATIVE_ROUTE_BROKEN.swap(false, Ordering::AcqRel));
        assert_eq!(status.code(), Some(127), "the atfork guard exits with 127");
        assert!(!marker.exists(), "the forked child must die before exec");
        assert!(error.to_string().contains("spawning touch"), "{error}");
    }

    /// Calls this image's posix_spawnp directly, the way code outside the
    /// builders would, and returns the live child's pid.
    fn raw_spawn(program: &CStr, arg: &CStr, attrs: *const libc::posix_spawnattr_t) -> libc::pid_t {
        let argv = [
            program.as_ptr().cast_mut(),
            arg.as_ptr().cast_mut(),
            ptr::null_mut(),
        ];
        let envp = [ptr::null_mut()];
        let mut pid = 0;
        let rc = unsafe {
            posix_spawnp(
                &mut pid,
                program.as_ptr(),
                ptr::null(),
                attrs,
                argv.as_ptr(),
                envp.as_ptr(),
            )
        };
        assert_eq!(rc, 0, "posix_spawnp failed");
        pid
    }

    fn reap(pid: libc::pid_t) {
        unsafe {
            libc::kill(pid, libc::SIGKILL);
            libc::waitpid(pid, ptr::null_mut(), 0);
        }
    }

    fn responsible_for(support: &Support, pid: libc::pid_t) -> libc::pid_t {
        unsafe { (support.responsible)(pid) }
    }

    #[test]
    fn every_posix_spawnp_through_the_override_is_disclaimed_armed_or_not() {
        let support = support().unwrap();
        assert_eq!(
            thread_value(support.state_key),
            0,
            "this thread is not armed"
        );
        // Null attributes, unarmed.
        let pid = raw_spawn(c"/bin/sleep", c"5", ptr::null());
        assert_eq!(responsible_for(support, pid), pid);
        reap(pid);
        // Initialized attributes, unarmed.
        let mut attrs = ptr::null_mut();
        assert_eq!(unsafe { libc::posix_spawnattr_init(&mut attrs) }, 0);
        let pid = raw_spawn(c"/bin/sleep", c"5", &attrs);
        unsafe { libc::posix_spawnattr_destroy(&mut attrs) };
        assert_eq!(responsible_for(support, pid), pid);
        reap(pid);
    }

    #[test]
    fn a_null_attribute_spawn_while_armed_is_disclaimed_and_writes_the_receipt() {
        let support = support().unwrap();
        let armed = Armed::new(support).unwrap();
        let pid = raw_spawn(c"/bin/sleep", c"5", ptr::null());
        assert_eq!(responsible_for(support, pid), pid);
        assert_eq!(armed.receipt(), Some(pid));
        reap(pid);
    }

    #[test]
    fn a_stolen_arm_still_leaves_std_child_disclaimed() {
        let support = support().unwrap();
        let armed = Armed::new(support).unwrap();
        // An unrelated spawn with initialized attributes reaches the override
        // first while the thread is armed...
        let mut attrs = ptr::null_mut();
        assert_eq!(unsafe { libc::posix_spawnattr_init(&mut attrs) }, 0);
        let stolen = raw_spawn(c"/usr/bin/true", c"x", &attrs);
        unsafe { libc::posix_spawnattr_destroy(&mut attrs) };
        unsafe { libc::waitpid(stolen, ptr::null_mut(), 0) };
        assert_eq!(armed.receipt(), Some(stolen));
        // ...and std's own spawn after it is disclaimed anyway.
        let mut child = std::process::Command::new("/bin/sleep")
            .arg("5")
            .spawn()
            .unwrap();
        let pid = child.id() as libc::pid_t;
        assert_ne!(pid, stolen);
        assert_eq!(
            responsible_for(support, pid),
            pid,
            "std's child must be responsible for itself while it runs"
        );
        // The receipt holds the pid of the last child created while armed,
        // std's, so confirm accepts the child and does not kill it.
        confirm(Some(armed), child.id(), OsStr::new("sleep")).unwrap();
        assert!(
            child.try_wait().unwrap().is_none(),
            "the child must still run"
        );
        assert!(!NATIVE_ROUTE_BROKEN.load(Ordering::Acquire));
        child.kill().unwrap();
        child.wait().unwrap();
    }

    #[test]
    fn an_unrelated_spawn_does_not_consume_or_use_the_bare_program_path() {
        let support = support().unwrap();
        let mut command = Command::new("true");
        command.env("PATH", "/usr/bin:/bin");
        let arm = command.prepare().unwrap().unwrap();

        let mut attrs = ptr::null_mut();
        assert_eq!(unsafe { libc::posix_spawnattr_init(&mut attrs) }, 0);
        let pid = raw_spawn(c"/bin/sleep", c"5", &attrs);
        unsafe { libc::posix_spawnattr_destroy(&mut attrs) };
        assert_eq!(responsible_for(support, pid), pid, "sleep must still run");
        reap(pid);

        let mut child = command.inner.spawn().unwrap();
        confirm(Some(arm), child.id(), command.get_program()).unwrap();
        assert!(child.wait().unwrap().success());
    }

    #[test]
    fn a_second_arm_on_an_armed_thread_is_refused() {
        let support = support().unwrap();
        let first = Armed::new(support).unwrap();
        let nested = Armed::new(support)
            .err()
            .expect("nested arm must be refused");
        assert!(nested.to_string().contains("already armed"), "{nested}");
        assert_eq!(thread_value(support.state_key) >> 2, first.token);
        drop(first);
        assert_eq!(thread_value(support.state_key), 0);
        drop(Armed::new(support).unwrap());
    }

    #[test]
    fn a_reused_forking_builder_keeps_one_pre_exec_hook() {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "printf \"$N\""]).setsid();
        for n in ["1", "2", "3"] {
            command.env("N", n);
            assert_eq!(command.output().unwrap().stdout, n.as_bytes());
        }
        // The image slot is held only by the builder and its single hook
        // closure: no closure was added per spawn.
        assert_eq!(Arc::strong_count(&command.slot), 2);
    }

    #[test]
    fn a_non_positive_pid_is_never_signalled() {
        for pid in [0, u32::MAX] {
            let error = kill_rejected(pid).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(
                error
                    .get_ref()
                    .is_some_and(|inner| inner.is::<InvalidKillTarget>()),
                "{error:?}"
            );
        }
        let error = confirm(None, 0, OsStr::new("x")).unwrap_err();
        assert!(error.to_string().contains("no valid child pid"), "{error}");
    }

    #[test]
    fn setexec_route_resolves_bare_programs_in_the_parent() {
        assert_eq!(
            resolve_program(
                OsStr::new("sh"),
                Some(OsStr::new("/nonexistent:/bin")),
                None
            )
            .unwrap(),
            PathBuf::from("/bin/sh")
        );
        assert_eq!(
            resolve_program(OsStr::new("sh"), None, None).unwrap(),
            PathBuf::from("/bin/sh"),
            "an absent PATH searches /usr/bin:/bin"
        );
        assert_eq!(
            resolve_program(
                OsStr::new("sh"),
                Some(OsStr::new("bin")),
                Some(Path::new("/"))
            )
            .unwrap(),
            PathBuf::from("bin/sh"),
            "a relative entry is checked against the child's cwd and kept relative"
        );
        assert_eq!(
            resolve_program(OsStr::new("./x"), Some(OsStr::new("/bin")), None).unwrap(),
            PathBuf::from("./x")
        );
        let missing = resolve_program(
            OsStr::new("prefrontal-missing"),
            Some(OsStr::new("/bin")),
            None,
        );
        assert_eq!(missing.unwrap_err().raw_os_error(), Some(libc::ENOENT));
        let denied = resolve_program(OsStr::new("hosts"), Some(OsStr::new("/etc")), None);
        assert_eq!(denied.unwrap_err().raw_os_error(), Some(libc::EACCES));
    }
}
