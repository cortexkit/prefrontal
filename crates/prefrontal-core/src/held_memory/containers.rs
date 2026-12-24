//! What the standard library's containers and JSON values take from the heap.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::mem::size_of;
use std::rc::Rc;
use std::sync::{Arc, Weak};

use serde_json::{Map, Value};

use super::{Collection, HeldBytes, Meter};

/// The heap block the platform's allocator hands out for a request of `bytes`.
pub fn allocation(bytes: usize) -> usize {
    if bytes == 0 {
        return 0;
    }
    if cfg!(target_vendor = "apple") {
        // Blocks up to 1008 bytes come in steps of 16, larger ones in steps of 512.
        if bytes <= 1008 {
            bytes.next_multiple_of(16)
        } else {
            bytes.next_multiple_of(512)
        }
    } else {
        // glibc puts an eight-byte header in front of each block and never hands
        // out less than 32 bytes. The Windows heap is close enough to that.
        (bytes + 8).next_multiple_of(16).max(32)
    }
}

/// The nodes of a B-tree with `entries` pairs of `pair` bytes. A node always has
/// room for eleven pairs, so a small map costs a whole node.
pub fn btree_nodes(entries: usize, pair: usize) -> usize {
    const ROOM: usize = 11;
    // Nodes of a grown tree are about two thirds full.
    const TYPICAL: usize = 7;
    if entries == 0 {
        return 0;
    }
    let leaf = allocation(ROOM * pair + 12);
    if entries <= ROOM {
        return leaf;
    }
    let leaves = entries.div_ceil(TYPICAL + 1);
    let inner = leaves.div_ceil(TYPICAL + 1);
    leaves * leaf + inner * allocation(ROOM * pair + 12 + (ROOM + 1) * size_of::<usize>())
}

/// The table of a hash map that has room for `capacity` pairs of `pair` bytes.
pub fn hash_table(capacity: usize, pair: usize) -> usize {
    let buckets = match capacity {
        0 => return 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => (capacity * 8 / 7).next_power_of_two(),
    };
    // One control byte per bucket and a trailing group of sixteen.
    allocation(buckets * (pair + 1) + 16)
}

macro_rules! owns_nothing {
    ($($type:ty),+ $(,)?) => {
        $(impl HeldBytes for $type {
            fn held_bytes(&self, _: &mut Meter) -> usize {
                0
            }
        })+
    };
}

owns_nothing!(
    (),
    bool,
    char,
    u8,
    u16,
    u32,
    u64,
    u128,
    usize,
    i8,
    i16,
    i32,
    i64,
    i128,
    isize,
    f32,
    f64,
    std::time::Instant,
    std::time::Duration,
    std::time::SystemTime,
    std::sync::atomic::AtomicBool,
    std::sync::atomic::AtomicI64,
    std::sync::atomic::AtomicU64,
    std::sync::atomic::AtomicUsize,
    tokio::sync::Notify,
    tokio::time::Instant,
);

impl<T: ?Sized> HeldBytes for &'static T {
    fn held_bytes(&self, _: &mut Meter) -> usize {
        0
    }
}

impl<T: ?Sized> HeldBytes for Weak<T> {
    fn held_bytes(&self, _: &mut Meter) -> usize {
        0
    }
}

macro_rules! text {
    ($($type:ty),+) => {
        $(impl HeldBytes for $type {
            fn held_bytes(&self, _: &mut Meter) -> usize {
                allocation(self.capacity())
            }
        }
        impl Collection for $type {
            fn entries(&self) -> usize {
                usize::from(self.capacity() != 0)
            }
        })+
    };
}

text!(String, std::path::PathBuf, std::ffi::OsString);

/// A lock that guards an operation instead of data.
impl HeldBytes for std::sync::Mutex<()> {
    fn held_bytes(&self, _: &mut Meter) -> usize {
        0
    }
}

impl HeldBytes for tokio::sync::Mutex<()> {
    fn held_bytes(&self, _: &mut Meter) -> usize {
        0
    }
}

impl HeldBytes for Box<str> {
    fn held_bytes(&self, _: &mut Meter) -> usize {
        allocation(self.len())
    }
}

impl<T: HeldBytes> HeldBytes for Box<[T]> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        allocation(size_of_val(&**self)) + sum(self.iter(), meter)
    }
}

impl HeldBytes for Arc<str> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        shared(meter, Arc::as_ptr(self), self.len(), |_| 0)
    }
}

impl HeldBytes for Box<serde_json::value::RawValue> {
    fn held_bytes(&self, _: &mut Meter) -> usize {
        allocation(self.get().len())
    }
}

/// An `Arc` allocation: two counters in front of the value.
fn shared<T: ?Sized>(
    meter: &mut Meter,
    pointer: *const T,
    size: usize,
    content: impl FnOnce(&mut Meter) -> usize,
) -> usize {
    if meter.first_visit(pointer) {
        allocation(2 * size_of::<usize>() + size) + content(meter)
    } else {
        0
    }
}

impl<T: HeldBytes> HeldBytes for Arc<T> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        shared(meter, Arc::as_ptr(self), size_of::<T>(), |meter| {
            (**self).held_bytes(meter)
        })
    }
}

impl<T: HeldBytes> HeldBytes for Rc<T> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        shared(meter, Rc::as_ptr(self), size_of::<T>(), |meter| {
            (**self).held_bytes(meter)
        })
    }
}

impl<T: HeldBytes> HeldBytes for Arc<[T]> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        shared(meter, Arc::as_ptr(self), size_of_val(&**self), |meter| {
            sum(self.iter(), meter)
        })
    }
}

impl<T: HeldBytes> HeldBytes for Box<T> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        allocation(size_of::<T>()) + (**self).held_bytes(meter)
    }
}

impl<T: HeldBytes> HeldBytes for Option<T> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        self.as_ref().map_or(0, |value| value.held_bytes(meter))
    }
}

impl<T: Collection> Collection for Option<T> {
    fn entries(&self) -> usize {
        self.as_ref().map_or(0, Collection::entries)
    }
}

impl<T: Collection> Collection for Arc<T> {
    fn entries(&self) -> usize {
        (**self).entries()
    }
}

impl<T: HeldBytes, E: HeldBytes> HeldBytes for Result<T, E> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        match self {
            Ok(value) => value.held_bytes(meter),
            Err(error) => error.held_bytes(meter),
        }
    }
}

macro_rules! tuple {
    ($($name:ident $index:tt),+) => {
        impl<$($name: HeldBytes),+> HeldBytes for ($($name,)+) {
            fn held_bytes(&self, meter: &mut Meter) -> usize {
                0 $(+ self.$index.held_bytes(meter))+
            }
        }
    };
}

tuple!(A 0);
tuple!(A 0, B 1);
tuple!(A 0, B 1, C 2);
tuple!(A 0, B 1, C 2, D 3);
tuple!(A 0, B 1, C 2, D 3, E 4);
tuple!(A 0, B 1, C 2, D 3, E 4, F 5);

impl<T: HeldBytes, const N: usize> HeldBytes for [T; N] {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        sum(self.iter(), meter)
    }
}

fn sum<'a, T: HeldBytes + 'a>(values: impl Iterator<Item = &'a T>, meter: &mut Meter) -> usize {
    values.map(|value| value.held_bytes(meter)).sum()
}

macro_rules! buffers {
    ($($type:ident),+) => {
        $(impl<T: HeldBytes> HeldBytes for $type<T> {
            fn held_bytes(&self, meter: &mut Meter) -> usize {
                allocation(self.capacity() * size_of::<T>()) + sum(self.iter(), meter)
            }
        }
        impl<T: HeldBytes> Collection for $type<T> {
            fn entries(&self) -> usize {
                self.len()
            }
        })+
    };
}

buffers!(Vec, VecDeque);

impl<K: HeldBytes, V: HeldBytes, S> HeldBytes for HashMap<K, V, S> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        hash_table(self.capacity(), size_of::<(K, V)>())
            + self
                .iter()
                .map(|(key, value)| key.held_bytes(meter) + value.held_bytes(meter))
                .sum::<usize>()
    }
}

impl<T: HeldBytes, S> HeldBytes for HashSet<T, S> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        hash_table(self.capacity(), size_of::<T>()) + sum(self.iter(), meter)
    }
}

impl<K: HeldBytes, V: HeldBytes> HeldBytes for BTreeMap<K, V> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        btree_nodes(self.len(), size_of::<K>() + size_of::<V>())
            + self
                .iter()
                .map(|(key, value)| key.held_bytes(meter) + value.held_bytes(meter))
                .sum::<usize>()
    }
}

impl<T: HeldBytes> HeldBytes for BTreeSet<T> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        btree_nodes(self.len(), size_of::<T>()) + sum(self.iter(), meter)
    }
}

impl<K: HeldBytes, V: HeldBytes, S> Collection for HashMap<K, V, S> {
    fn entries(&self) -> usize {
        self.len()
    }
}

impl<T: HeldBytes, S> Collection for HashSet<T, S> {
    fn entries(&self) -> usize {
        self.len()
    }
}

impl<K: HeldBytes, V: HeldBytes> Collection for BTreeMap<K, V> {
    fn entries(&self) -> usize {
        self.len()
    }
}

impl<T: HeldBytes> Collection for BTreeSet<T> {
    fn entries(&self) -> usize {
        self.len()
    }
}

/// Two collections behind one lock.
impl<A: Collection, B: Collection> Collection for (A, B) {
    fn entries(&self) -> usize {
        self.0.entries() + self.1.entries()
    }
}

impl HeldBytes for Value {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        match self {
            Value::Null | Value::Bool(_) | Value::Number(_) => 0,
            Value::String(text) => text.held_bytes(meter),
            Value::Array(values) => values.held_bytes(meter),
            Value::Object(fields) => fields.held_bytes(meter),
        }
    }
}

impl HeldBytes for Map<String, Value> {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        btree_nodes(self.len(), size_of::<String>() + size_of::<Value>())
            + self
                .iter()
                .map(|(key, value)| key.held_bytes(meter) + value.held_bytes(meter))
                .sum::<usize>()
    }
}

/// A JSON tree is one thing the owner keeps, however many values it has.
impl Collection for Value {
    fn entries(&self) -> usize {
        usize::from(!self.is_null())
    }
}

impl Collection for Map<String, Value> {
    fn entries(&self) -> usize {
        self.len()
    }
}
