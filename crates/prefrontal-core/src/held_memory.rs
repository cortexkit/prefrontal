//! What this process keeps in memory between calls, so it can report it itself.
//!
//! A heap tool has to stop the process, and the data may not leave the computer
//! it runs on. So every map, cache, ring, registry and queue that can grow says
//! how many entries it holds and about how many bytes they take. The owner of a
//! structure registers it: a struct lists its own fields in a `held_memory`
//! method, a process-wide static registers itself when it is first used
//! ([`once`], [`lazy`], [`register`]), and an object of which there are many,
//! such as one per connection, registers when it is created ([`track`]).
//!
//! The numbers are estimates from the content: the size of each allocation the
//! standard library makes for it, rounded up the way the platform's allocator
//! does. Nothing here runs until a report is asked for.

mod containers;
mod serialized;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::ops::Deref;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, PoisonError, RwLock, TryLockError, Weak};
use std::time::{Duration, Instant};

pub use containers::{allocation, btree_nodes, hash_table};
pub use serialized::serialized_bytes;

/// How long a report waits for one lock before it lists the row as busy.
pub const LOCK_WAIT: Duration = Duration::from_millis(50);

/// The heap memory a value owns, without the value's own size: whoever holds
/// the value (a field, a vector's buffer, a map's table) already counts that.
pub trait HeldBytes {
    fn held_bytes(&self, meter: &mut Meter) -> usize;
}

/// A structure whose growth is visible as a number of entries.
pub trait Collection: HeldBytes {
    fn entries(&self) -> usize;
}

/// Counts every shared allocation once, however many owners a report visits.
/// The first owner visited is charged for it.
#[derive(Default)]
pub struct Meter {
    seen: HashSet<usize>,
}

impl Meter {
    /// Whether this is the first visit to the shared allocation at `pointer`.
    pub fn first_visit<T: ?Sized>(&mut self, pointer: *const T) -> bool {
        self.seen.insert(pointer.cast::<()>() as usize)
    }
}

/// One place that keeps data between calls.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeldRow {
    pub name: &'static str,
    pub entries: usize,
    pub bytes: usize,
    /// The lock was not free in time, so the numbers are missing.
    pub busy: bool,
}

/// Collects the rows of one report. It takes one lock at a time and releases it
/// before the next one, so a report can never be part of a deadlock.
#[derive(Default)]
pub struct HeldReport {
    rows: Vec<HeldRow>,
    meter: Meter,
}

impl HeldReport {
    /// Every row of the process-wide statics that were used at least once and of
    /// the objects that asked to be tracked. Services add their own rows to the
    /// returned report.
    pub fn of_process() -> Self {
        let mut report = Self::default();
        // Both lists are copied first: a source takes the lock of the structure
        // it reports, and no two locks may be held at once.
        let sources = registry().clone();
        for source in sources {
            source(&mut report);
        }
        let objects: Vec<_> = tracked().iter().filter_map(Weak::upgrade).collect();
        for object in objects {
            object.held_memory(&mut report);
        }
        report
    }

    /// Report a collection behind a lock.
    pub fn collection<L>(&mut self, name: &'static str, lock: &L)
    where
        L: TryHold,
        L::Content: Collection,
    {
        self.measured(name, lock, |content, meter| {
            (content.entries(), content.held_bytes(meter))
        });
    }

    /// Report a collection whose owner replaces it as a whole, behind a second
    /// lock. The first lock is free again before the second one is tried.
    pub fn inner<L, I>(
        &mut self,
        name: &'static str,
        outer: &L,
        inner: impl FnOnce(&L::Content) -> Option<Arc<I>>,
    ) where
        L: TryHold,
        I: TryHold,
        I::Content: Collection,
    {
        match outer.try_hold(LOCK_WAIT, inner) {
            Some(Some(inner)) => self.collection(name, &inner),
            Some(None) => self.push(name, Some((0, 0))),
            None => self.push(name, None),
        }
    }

    /// Report one shared value its owner replaces as a whole. It is measured after
    /// the lock is free again, however long that takes.
    pub fn inner_value<L: TryHold, T: Collection>(
        &mut self,
        name: &'static str,
        lock: &L,
        value: impl FnOnce(&L::Content) -> Option<Arc<T>>,
    ) {
        match lock.try_hold(LOCK_WAIT, value) {
            Some(Some(value)) => self.plain(name, &value),
            Some(None) => self.push(name, Some((0, 0))),
            None => self.push(name, None),
        }
    }

    /// Report what `measure` reads as entries and bytes behind a lock.
    pub fn measured<L: TryHold>(
        &mut self,
        name: &'static str,
        lock: &L,
        measure: impl FnOnce(&L::Content, &mut Meter) -> (usize, usize),
    ) {
        let meter = &mut self.meter;
        let size = lock.try_hold(LOCK_WAIT, |content| measure(content, meter));
        self.push(name, size);
    }

    /// Report a structure that needs no lock, or whose shared parts the owner
    /// already took out from behind it.
    pub fn plain<T: Collection + ?Sized>(&mut self, name: &'static str, content: &T) {
        let bytes = content.held_bytes(&mut self.meter);
        self.push(name, Some((content.entries(), bytes)));
    }

    /// Report a structure whose entries have locks of their own. `shared` takes
    /// the entries out from behind the outer lock, so that no two locks are held
    /// at once; `measure` then visits each entry. An entry that stays locked is
    /// counted without its content.
    pub fn nested<L: TryHold, T>(
        &mut self,
        name: &'static str,
        lock: &L,
        shared: impl FnOnce(&L::Content, &mut Meter) -> (usize, Vec<T>),
        mut measure: impl FnMut(&T, &mut Meter) -> usize,
    ) {
        let meter = &mut self.meter;
        let taken = lock.try_hold(LOCK_WAIT, |content| shared(content, meter));
        let size = taken.map(|(mut bytes, entries)| {
            for entry in &entries {
                bytes += measure(entry, meter);
            }
            (entries.len(), bytes)
        });
        self.push(name, size);
    }

    /// Add a row whose numbers the owner already has, or a busy one.
    pub fn push(&mut self, name: &'static str, size: Option<(usize, usize)>) {
        let (entries, bytes) = size.unwrap_or_default();
        self.rows.push(HeldRow {
            name,
            entries,
            bytes,
            busy: size.is_none(),
        });
    }

    pub fn meter(&mut self) -> &mut Meter {
        &mut self.meter
    }

    /// The rows, largest first. Structures that share a name, such as one queue
    /// per session, are one row.
    pub fn into_rows(self) -> Vec<HeldRow> {
        let mut rows: Vec<HeldRow> = Vec::with_capacity(self.rows.len());
        for row in self.rows {
            match rows.iter_mut().find(|known| known.name == row.name) {
                Some(known) => {
                    known.entries += row.entries;
                    known.bytes += row.bytes;
                    known.busy |= row.busy;
                }
                None => rows.push(row),
            }
        }
        rows.sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.name.cmp(b.name)));
        rows
    }
}

/// A lock a report can try for a bounded time without parking behind its queue.
pub trait TryHold {
    type Content: ?Sized;

    /// Run `read` on the content, or return `None` when the lock is not free
    /// within `limit`. A poisoned lock is still readable.
    fn try_hold<R>(&self, limit: Duration, read: impl FnOnce(&Self::Content) -> R) -> Option<R>;
}

fn until<G>(limit: Duration, mut attempt: impl FnMut() -> Option<G>) -> Option<G> {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(guard) = attempt() {
            return Some(guard);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

impl<T: ?Sized> TryHold for Mutex<T> {
    type Content = T;
    fn try_hold<R>(&self, limit: Duration, read: impl FnOnce(&T) -> R) -> Option<R> {
        let guard = until(limit, || match self.try_lock() {
            Ok(guard) => Some(guard),
            Err(TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        })?;
        Some(read(&guard))
    }
}

impl<T: ?Sized> TryHold for RwLock<T> {
    type Content = T;
    fn try_hold<R>(&self, limit: Duration, read: impl FnOnce(&T) -> R) -> Option<R> {
        let guard = until(limit, || match self.try_read() {
            Ok(guard) => Some(guard),
            Err(TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        })?;
        Some(read(&guard))
    }
}

impl<T: ?Sized> TryHold for tokio::sync::Mutex<T> {
    type Content = T;
    fn try_hold<R>(&self, limit: Duration, read: impl FnOnce(&T) -> R) -> Option<R> {
        let guard = until(limit, || self.try_lock().ok())?;
        Some(read(&guard))
    }
}

impl<T: ?Sized> TryHold for tokio::sync::RwLock<T> {
    type Content = T;
    fn try_hold<R>(&self, limit: Duration, read: impl FnOnce(&T) -> R) -> Option<R> {
        let guard = until(limit, || self.try_read().ok())?;
        Some(read(&guard))
    }
}

impl<L: TryHold + ?Sized> TryHold for Arc<L> {
    type Content = L::Content;
    fn try_hold<R>(&self, limit: Duration, read: impl FnOnce(&L::Content) -> R) -> Option<R> {
        self.deref().try_hold(limit, read)
    }
}

/// An object that reports its own rows; see [`track`].
pub trait HoldsMemory: Send + Sync + 'static {
    fn held_memory(&self, report: &mut HeldReport);
}

/// Ask `object` for its rows in every later report, for as long as it lives.
/// Call it where the object is created.
pub fn track<T: HoldsMemory>(object: &Arc<T>) {
    let object: Weak<dyn HoldsMemory> = Arc::<T>::downgrade(object);
    let mut live = tracked();
    live.retain(|known| known.strong_count() > 0);
    live.push(object);
}

fn tracked() -> std::sync::MutexGuard<'static, Vec<Weak<dyn HoldsMemory>>> {
    static LIVE: Mutex<Vec<Weak<dyn HoldsMemory>>> = Mutex::new(Vec::new());
    LIVE.lock().unwrap_or_else(PoisonError::into_inner)
}

type Source = Arc<dyn Fn(&mut HeldReport) + Send + Sync>;

fn registry() -> std::sync::MutexGuard<'static, Vec<Source>> {
    static SOURCES: Mutex<Vec<Source>> = Mutex::new(Vec::new());
    SOURCES.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Add rows for a process-wide structure to every later report. Call it once,
/// where the structure is created.
pub fn register(source: impl Fn(&mut HeldReport) + Send + Sync + 'static) {
    registry().push(Arc::new(source));
}

/// The content of a process-wide collection, created and registered on first
/// use. Write `once("name", &CELL)` where `CELL.get_or_init(Default::default)`
/// would stand.
pub fn once<T>(name: &'static str, cell: &'static OnceLock<Mutex<T>>) -> &'static Mutex<T>
where
    T: Collection + Default + Send + 'static,
{
    cell.get_or_init(|| {
        register(move |report| {
            if let Some(lock) = cell.get() {
                report.collection(name, lock);
            }
        });
        Mutex::default()
    })
}

/// Like [`once`], for a static built as
/// `static CELL: LazyLock<Mutex<_>> = LazyLock::new(|| lazy("name", &CELL))`.
pub fn lazy<T>(name: &'static str, cell: &'static LazyLock<Mutex<T>>) -> Mutex<T>
where
    T: Collection + Default + Send + 'static,
{
    register(move |report| report.collection(name, LazyLock::force(cell)));
    Mutex::default()
}

/// Say what the named types own on the heap.
///
/// - `held_bytes!(Row { id, body })` adds up those fields. Leave out fields that
///   own nothing.
/// - `held_bytes!(none: Kind, Counter)` is for types that own nothing.
/// - `held_bytes!(serialized: Reply)` estimates through the type's `Serialize`
///   implementation, for large or foreign types.
/// - `held_bytes!(entries(field) Cache { field, other })` also makes a type a
///   [`Collection`] with as many entries as `field`.
#[macro_export]
macro_rules! held_bytes {
    (none: $($type:ty),+ $(,)?) => {
        $(impl $crate::held_memory::HeldBytes for $type {
            fn held_bytes(&self, _: &mut $crate::held_memory::Meter) -> usize {
                0
            }
        })+
    };
    (serialized: $($type:ty),+ $(,)?) => {
        $(impl $crate::held_memory::HeldBytes for $type {
            fn held_bytes(&self, _: &mut $crate::held_memory::Meter) -> usize {
                $crate::held_memory::serialized_bytes(self)
            }
        })+
    };
    (entries($($counted:tt),+) $type:ty { $($field:tt),+ $(,)? }) => {
        $crate::held_bytes!($type { $($field),+ });
        impl $crate::held_memory::Collection for $type {
            fn entries(&self) -> usize {
                0 $(+ $crate::held_memory::Collection::entries(&self.$counted))+
            }
        }
    };
    ($type:ty { $($field:tt),+ $(,)? }) => {
        impl $crate::held_memory::HeldBytes for $type {
            fn held_bytes(&self, meter: &mut $crate::held_memory::Meter) -> usize {
                0 $(+ $crate::held_memory::HeldBytes::held_bytes(&self.$field, meter))+
            }
        }
    };
}
