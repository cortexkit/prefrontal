use super::{Mount, Path, PathBuf};
use std::io;
use std::path::{Component, Prefix};
use std::ptr::null_mut;
use windows_sys::Win32::Storage::FileSystem::{
    GetDriveTypeW, GetLogicalDrives, GetVolumeInformationW,
};

pub(super) fn drive_letter(path: &Path) -> Option<u8> {
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        return None;
    };
    match prefix.kind() {
        Prefix::Disk(letter) | Prefix::VerbatimDisk(letter) => Some(letter.to_ascii_uppercase()),
        _ => None,
    }
}

fn drive_string(letter: u8) -> [u16; 4] {
    [letter.into(), b':'.into(), b'\\'.into(), 0]
}

pub(super) fn read(_: &Path) -> io::Result<Vec<Mount>> {
    // SAFETY: GetLogicalDrives takes no arguments and returns a drive-letter mask.
    let drives = unsafe { GetLogicalDrives() };
    if drives == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((0..26)
        .filter(|bit| drives & (1 << bit) != 0)
        .map(|bit| {
            let letter = b'A' + bit as u8;
            // SAFETY: the root is a null-terminated UTF-16 drive string.
            let kind = unsafe { GetDriveTypeW(drive_string(letter).as_ptr()) };
            // Win32 DRIVE_REMOVABLE, DRIVE_FIXED, DRIVE_CDROM and DRIVE_RAMDISK.
            let local = matches!(kind, 2 | 3 | 5 | 6);
            Mount {
                root: PathBuf::from(format!("{}:\\", char::from(letter))),
                local,
                starting_place: local,
            }
        })
        .collect())
}

pub(super) fn label(root: &Path) -> Option<String> {
    let letter = drive_letter(root)?;
    let mut label = [0u16; 261];
    // SAFETY: the drive string is null-terminated and the label buffer has the given length.
    let result = unsafe {
        GetVolumeInformationW(
            drive_string(letter).as_ptr(),
            label.as_mut_ptr(),
            label.len() as u32,
            null_mut(),
            null_mut(),
            null_mut(),
            null_mut(),
            0,
        )
    };
    let end = label.iter().position(|&ch| ch == 0).unwrap_or(label.len());
    if result != 0 && end > 0 {
        Some(String::from_utf16_lossy(&label[..end]))
    } else {
        Some(format!("Local Disk ({}:)", char::from(letter)))
    }
}
