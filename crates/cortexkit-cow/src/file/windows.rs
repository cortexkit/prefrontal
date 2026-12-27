use std::{
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    os::windows::{
        ffi::OsStrExt,
        fs::{FileExt, OpenOptionsExt},
        io::AsRawHandle,
    },
    path::Path,
    ptr,
};

use windows_sys::Win32::{
    Storage::FileSystem::{
        GetDiskFreeSpaceW, GetVolumeInformationByHandleW, GetVolumePathNameW, MoveFileExW,
        FILE_FLAG_BACKUP_SEMANTICS, MOVEFILE_WRITE_THROUGH,
    },
    System::{
        Ioctl::{DUPLICATE_EXTENTS_DATA, FSCTL_DUPLICATE_EXTENTS_TO_FILE},
        IO::DeviceIoControl,
    },
};

fn wide(path: &Path) -> Vec<u16> {
    path.as_os_str().encode_wide().chain([0]).collect()
}

fn volume(file: &File) -> Option<(u32, bool)> {
    let mut serial = 0;
    let mut fs = [0; 32];
    // SAFETY: the handle and writable out-parameters remain live through the call.
    let ok = unsafe {
        GetVolumeInformationByHandleW(
            file.as_raw_handle(),
            ptr::null_mut(),
            0,
            &mut serial,
            ptr::null_mut(),
            ptr::null_mut(),
            fs.as_mut_ptr(),
            fs.len() as u32,
        )
    };
    (ok != 0).then(|| {
        (
            serial,
            fs.starts_with(&[b'R' as u16, b'e' as u16, b'F' as u16, b'S' as u16, 0]),
        )
    })
}

fn directory_volume(directory: &Path) -> Option<(u32, bool)> {
    volume(
        &OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(directory)
            .ok()?,
    )
}

pub(super) fn clone_supported_between(source: &Path, directory: &Path) -> bool {
    let Ok(source) = File::open(source) else {
        return false;
    };
    same_refs(&source, directory)
}

fn same_refs(source: &File, dest: &Path) -> bool {
    matches!((volume(source), directory_volume(dest)), (Some((a, true)), Some((b, true))) if a == b)
}

fn cluster_size(directory: &Path) -> Option<u64> {
    let directory = wide(directory);
    let mut root = vec![0; 32_768];
    // SAFETY: buffers have the given lengths and `directory` is NUL terminated.
    if unsafe { GetVolumePathNameW(directory.as_ptr(), root.as_mut_ptr(), root.len() as u32) } == 0
    {
        return None;
    }
    let (mut sectors, mut bytes, mut free, mut total) = (0, 0, 0, 0);
    // SAFETY: `root` is zero initialized and the preceding call returned its NUL-terminated path.
    let ok = unsafe {
        GetDiskFreeSpaceW(
            root.as_ptr(),
            &mut sectors,
            &mut bytes,
            &mut free,
            &mut total,
        )
    };
    let len = u64::from(sectors) * u64::from(bytes);
    (ok != 0 && len > 0 && len <= 1024 * 1024).then_some(len)
}

pub(super) fn clone_private_file(source: &File, destination: &Path) -> io::Result<bool> {
    let parent = destination
        .parent()
        .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
    if !same_refs(source, parent) {
        return Ok(false);
    }
    let Some(cluster) = cluster_size(parent) else {
        return Ok(false);
    };
    let len = source.metadata()?.len();
    let aligned = len - len % cluster;
    if aligned == 0 || len > i64::MAX as u64 {
        return Ok(false);
    }
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    let result = clone_to(source, &mut output, cluster, aligned, len);
    drop(output);
    if !matches!(result, Ok(true)) {
        fs::remove_file(destination)?;
    }
    result
}

fn clone_to(
    source: &File,
    output: &mut File,
    cluster: u64,
    aligned: u64,
    len: u64,
) -> io::Result<bool> {
    output.set_len(len)?;
    // The control cannot clone a range of 4 GiB or more in one call. Its source
    // range must end at or before EOF, so copy the last partial cluster.
    let batch = (1024 * 1024 * 1024 / cluster) * cluster;
    let mut offset = 0;
    while offset < aligned {
        let length = batch.min(aligned - offset);
        let args = DUPLICATE_EXTENTS_DATA {
            FileHandle: source.as_raw_handle(),
            SourceFileOffset: offset as i64,
            TargetFileOffset: offset as i64,
            ByteCount: length as i64,
        };
        let mut returned = 0;
        // SAFETY: both handles are live and this synchronous call borrows `args`
        // and `returned` for the duration of the call only.
        let ok = unsafe {
            DeviceIoControl(
                output.as_raw_handle(),
                FSCTL_DUPLICATE_EXTENTS_TO_FILE,
                (&args as *const DUPLICATE_EXTENTS_DATA).cast(),
                size_of::<DUPLICATE_EXTENTS_DATA>() as u32,
                ptr::null_mut(),
                0,
                &mut returned,
                ptr::null_mut(),
            )
        };
        if ok == 0 {
            let error = io::Error::last_os_error();
            return if error.kind() == io::ErrorKind::StorageFull {
                Err(error)
            } else {
                Ok(false)
            };
        }
        offset += length;
    }
    if aligned < len {
        let mut tail = vec![0; (len - aligned) as usize];
        while offset < len {
            let read = source.seek_read(&mut tail[(offset - aligned) as usize..], offset)?;
            if read == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
            }
            offset += read as u64;
        }
        output.seek(SeekFrom::Start(aligned))?;
        output.write_all(&tail)?;
    }
    Ok(true)
}

pub(super) fn rename(from: &Path, to: &Path) -> io::Result<()> {
    let (from, to) = (wide(from), wide(to));
    // SAFETY: the two NUL-terminated paths remain live across the call.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), MOVEFILE_WRITE_THROUGH) } == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
