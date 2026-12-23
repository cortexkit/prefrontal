use super::{Mount, Path, PathBuf};
use std::ffi::{CStr, CString, OsStr};
use std::io;
use std::mem::{size_of, MaybeUninit};
use std::os::unix::ffi::OsStrExt;
use std::ptr;

pub(super) fn read(_: &Path) -> io::Result<Vec<Mount>> {
    // SAFETY: a null buffer asks for the number of mounts without copying any.
    let count = unsafe { libc::getfsstat(ptr::null_mut(), 0, libc::MNT_NOWAIT) };
    if count < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut buffer = Vec::<MaybeUninit<libc::statfs>>::new();
    buffer.resize_with(count as usize + 16, MaybeUninit::uninit);
    loop {
        let bytes =
            i32::try_from(buffer.len() * size_of::<libc::statfs>()).map_err(io::Error::other)?;
        // SAFETY: buffer is writable, aligned and has room for `bytes` bytes of statfs records.
        let count = unsafe { libc::getfsstat(buffer.as_mut_ptr().cast(), bytes, libc::MNT_NOWAIT) };
        if count < 0 {
            return Err(io::Error::last_os_error());
        }
        if count as usize >= buffer.len() {
            buffer.resize_with(count as usize + 16, MaybeUninit::uninit);
            continue;
        }
        return Ok(buffer[..count as usize]
            .iter()
            .filter_map(|record| {
                // SAFETY: getfsstat initialized exactly this prefix of the buffer.
                let record = unsafe { record.assume_init_ref() };
                // SAFETY: the array consists of bytes; the resulting slice is bounded by the array.
                let name = unsafe {
                    std::slice::from_raw_parts(
                        record.f_mntonname.as_ptr().cast::<u8>(),
                        record.f_mntonname.len(),
                    )
                };
                let name = CStr::from_bytes_until_nul(name).ok()?.to_bytes();
                let root = PathBuf::from(OsStr::from_bytes(name));
                let local = record.f_flags & libc::MNT_LOCAL as u32 != 0;
                let starting_place = root == Path::new("/")
                    || (root.parent() == Some(Path::new("/Volumes"))
                        && record.f_flags & libc::MNT_DONTBROWSE as u32 == 0);
                Some(Mount {
                    root,
                    local,
                    starting_place,
                })
            })
            .collect());
    }
}

pub(super) fn label(root: &Path) -> Option<String> {
    volume_name(root).or_else(|| (root == Path::new("/")).then(|| "File System".into()))
}

fn volume_name(root: &Path) -> Option<String> {
    let path = CString::new(root.as_os_str().as_bytes()).ok()?;
    let mut attributes = libc::attrlist {
        bitmapcount: libc::ATTR_BIT_MAP_COUNT,
        reserved: 0,
        commonattr: 0,
        volattr: libc::ATTR_VOL_INFO | libc::ATTR_VOL_NAME,
        dirattr: 0,
        fileattr: 0,
        forkattr: 0,
    };
    let mut buf = [0u8; 4096];
    // SAFETY: path is a live C string; the attribute list and reply buffer are writable.
    let result = unsafe {
        libc::getattrlist(
            path.as_ptr(),
            (&mut attributes as *mut libc::attrlist).cast(),
            buf.as_mut_ptr().cast(),
            buf.len(),
            0,
        )
    };
    if result != 0 {
        return None;
    }
    // The returned length is followed by an attrreference_t whose offset is
    // measured from that reference, not from the start of the buffer.
    let total = u32::from_ne_bytes(buf[..4].try_into().ok()?) as usize;
    let offset = usize::try_from(i32::from_ne_bytes(buf[4..8].try_into().ok()?))
        .ok()?
        .checked_add(4)?;
    let length = u32::from_ne_bytes(buf[8..12].try_into().ok()?) as usize;
    let name = buf.get(..total)?.get(offset..offset.checked_add(length)?)?;
    let label = CStr::from_bytes_until_nul(name).ok()?.to_str().ok()?;
    (!label.is_empty()).then(|| label.to_owned())
}

#[cfg(test)]
#[test]
fn folder_browse_reads_the_startup_volume_name() {
    assert!(volume_name(Path::new("/")).is_some());
}
