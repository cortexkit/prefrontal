use super::{fixture_command, wait_for, Pool, WrappedChild, LIMIT, ROOT};
use std::fs::{self, File, TryLockError};
use std::io;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};
use std::path::Path;
use std::process::{self, Stdio};

const SYNCHRONIZE: u32 = 0x0010_0000;
const PROCESS_TERMINATE: u32 = 0x0000_0001;
const WAIT_OBJECT_0: u32 = 0;
const WAIT_TIMEOUT: u32 = 258;

#[link(name = "kernel32")]
extern "system" {
    fn OpenProcess(access: u32, inheritable: i32, pid: u32) -> RawHandle;
    fn WaitForSingleObject(handle: RawHandle, milliseconds: u32) -> u32;
    fn TerminateProcess(process: RawHandle, code: u32) -> i32;
}

fn mark(root: &Path, name: &str) {
    let staging = root.join(format!("{name}.tmp"));
    fs::write(&staging, process::id().to_string()).unwrap();
    fs::rename(staging, root.join(name)).unwrap();
}

pub(super) fn run_fixture(role: &str) {
    let root = std::env::var_os(ROOT).unwrap();
    let root = Path::new(&root);
    match role {
        "first" => mark(root, "first"),
        "second" => {
            mark(root, "second");
            process::exit(53);
        }
        "tree" => {
            // Create the grandchild before announcing the root's own readiness.
            // It must still run when the root exits, so don't wait on it here.
            drop(
                fixture_command(None, "grandchild")
                    .stderr(Stdio::null())
                    .spawn()
                    .unwrap(),
            );
            mark(root, "compile");
        }
        "grandchild" => {
            mark(root, "grandchild");
            std::thread::sleep(LIMIT * 4);
            process::exit(99);
        }
        _ => panic!("unexpected compiler fixture role {role}"),
    }
    wait_for("permission for compiler to exit", || {
        root.join("release").exists().then_some(())
    });
    process::exit(37);
}

#[test]
fn concurrent_compiles_queue_for_the_slot() {
    let pool = Pool::new();
    let queue = pool.0.join("queue.lock");
    let slot = pool.0.join("0.lock");
    fs::write(&queue, "queue contents").unwrap();
    fs::write(&slot, "slot contents").unwrap();

    let mut first = WrappedChild::spawn(&mut pool.command("first"));
    wait_for("first compile", || {
        pool.0.join("first").exists().then_some(())
    });
    assert!(matches!(
        File::open(&slot).unwrap().try_lock(),
        Err(TryLockError::WouldBlock)
    ));

    let stderr = pool.0.join("second.stderr");
    let mut second = WrappedChild::spawn(
        pool.command("second")
            .env("PREFRONTAL_BUILD_SLOT_NOTICE_AFTER_MS", "20")
            .env("PREFRONTAL_BUILD_SLOT_NOTICE_EVERY_MS", "60000")
            .stderr(File::create(&stderr).unwrap()),
    );
    wait_for("the second wrapper's wait notice", || {
        fs::read_to_string(&stderr)
            .unwrap()
            .contains("waiting for a compile slot")
            .then_some(())
    });
    wait_for("the second wrapper's queue lock", || {
        match File::open(&queue).unwrap().try_lock() {
            Ok(()) => None,
            Err(TryLockError::WouldBlock) => Some(()),
            Err(TryLockError::Error(error)) => panic!("probe queue lock: {error}"),
        }
    });
    assert!(
        !pool.0.join("second").exists(),
        "both compiles used the same slot"
    );

    fs::write(pool.0.join("release"), "").unwrap();
    assert_eq!(first.wait().code(), Some(37));
    assert_eq!(second.wait().code(), Some(53));
    // Neither wrapper holds locks now, so it is safe to read the sentinel bytes.
    assert_eq!(fs::read_to_string(&queue).unwrap(), "queue contents");
    assert_eq!(fs::read_to_string(&slot).unwrap(), "slot contents");
}

struct Member(OwnedHandle);

impl Member {
    fn open(root: &Path, name: &str) -> Self {
        let path = root.join(name);
        let pid = wait_for(name, || match fs::read_to_string(&path) {
            Ok(value) => Some(value.parse().unwrap()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => panic!("read {name} PID: {error}"),
        });
        // SAFETY: success returns a newly owned process handle.
        let handle = unsafe { OpenProcess(SYNCHRONIZE | PROCESS_TERMINATE, 0, pid) };
        assert!(
            !handle.is_null(),
            "open {name} PID {pid}: {}",
            io::Error::last_os_error()
        );
        let member = Self(unsafe { OwnedHandle::from_raw_handle(handle) });
        assert_eq!(member.wait(0), WAIT_TIMEOUT, "{name} was not running");
        member
    }

    fn wait(&self, millis: u32) -> u32 {
        // SAFETY: the owned handle remains open and grants SYNCHRONIZE.
        unsafe { WaitForSingleObject(self.0.as_raw_handle(), millis) }
    }
}

impl Drop for Member {
    fn drop(&mut self) {
        if self.wait(0) == WAIT_TIMEOUT {
            // Clean up even if the wrapper didn't terminate its job under test.
            // SAFETY: the retained handle grants PROCESS_TERMINATE.
            if unsafe { TerminateProcess(self.0.as_raw_handle(), 1) } != 0 {
                self.wait(LIMIT.as_millis() as u32);
            }
        }
    }
}

fn assert_tree_stops(stop: impl FnOnce(&Pool, &mut WrappedChild)) {
    let pool = Pool::new();
    let mut wrapper = WrappedChild::spawn(&mut pool.command("tree"));
    let compile = Member::open(&pool.0, "compile");
    let grandchild = Member::open(&pool.0, "grandchild");
    stop(&pool, &mut wrapper);
    let bound = LIMIT.as_millis() as u32;
    assert_eq!(
        compile.wait(bound),
        WAIT_OBJECT_0,
        "compile survived wrapper"
    );
    assert_eq!(
        grandchild.wait(bound),
        WAIT_OBJECT_0,
        "grandchild survived wrapper"
    );
}

#[test]
fn killing_wrapper_ends_compile_tree() {
    assert_tree_stops(|_, wrapper| {
        wrapper.0.kill().unwrap();
        assert!(!wrapper.wait().success());
    });
}

#[test]
fn compiler_exit_ends_surviving_grandchild() {
    assert_tree_stops(|pool, wrapper| {
        fs::write(pool.0.join("release"), "").unwrap();
        assert_eq!(wrapper.wait().code(), Some(37));
    });
}
