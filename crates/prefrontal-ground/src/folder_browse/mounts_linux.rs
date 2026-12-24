use super::{Mount, Path, PathBuf};
use std::ffi::OsString;
use std::fs;
use std::io;
use std::os::unix::ffi::OsStringExt;

pub(super) fn read(home: &Path) -> io::Result<Vec<Mount>> {
    let media = Path::new("/media").join(
        std::env::var_os("USER")
            .or_else(|| home.file_name().map(Into::into))
            .unwrap_or_default(),
    );
    let table = fs::read("/proc/self/mountinfo")?;
    Ok(table
        .split(|&byte| byte == b'\n')
        .filter_map(|line| mount(line, &media))
        .collect())
}

fn mount(line: &[u8], media: &Path) -> Option<Mount> {
    let mut fields = line.split(|&byte| byte == b' ');
    let device = std::str::from_utf8(fields.nth(2)?).ok().and_then(|pair| {
        let (major, minor) = pair.split_once(':')?;
        let major = major.parse().ok()?;
        (major != 0).then_some((major, minor.parse().ok()?))
    });
    let root = mount_path(fields.nth(1)?)?;
    let mut tail = fields.skip_while(|field| *field != b"-");
    let fs_type = tail.nth(1)?;
    let local = !matches!(
        fs_type,
        b"9p"
            | b"afs"
            | b"ceph"
            | b"coda"
            | b"davfs"
            | b"fuse"
            | b"glusterfs"
            | b"lustre"
            | b"ncpfs"
            | b"beegfs"
            | b"virtiofs"
            | b"vboxsf"
            | b"prl_fs"
            | b"autofs"
    ) && ![b"nfs".as_slice(), b"smb", b"cifs", b"sshfs", b"fuse."]
        .iter()
        .any(|prefix| fs_type.starts_with(prefix));
    let mnt = Path::new("/mnt");
    let starting_place = root == Path::new("/")
        || (root.starts_with(media) && root != media)
        || root.starts_with(mnt);
    Some(Mount {
        root,
        local,
        starting_place,
        device,
    })
}

fn mount_path(field: &[u8]) -> Option<PathBuf> {
    let mut bytes = Vec::with_capacity(field.len());
    let mut i = 0;
    while let Some(&byte) = field.get(i) {
        if byte == b'\\' {
            // mountinfo escapes whitespace and backslashes as octal byte values.
            let escape = field.get(i + 1..i + 4)?;
            let [a @ b'0'..=b'3', b @ b'0'..=b'7', c @ b'0'..=b'7'] = *escape else {
                return None;
            };
            bytes.push((a - b'0') * 64 + (b - b'0') * 8 + (c - b'0'));
            i += 4;
        } else {
            bytes.push(byte);
            i += 1;
        }
    }
    Some(PathBuf::from(OsString::from_vec(bytes)))
}

pub(super) fn label(root: &Path, device: Option<(u32, u32)>) -> Option<String> {
    device
        .and_then(|(major, minor)| {
            // udev provides the block device label without opening the volume or
            // enumerating its contents. It may be absent on containers and minimal hosts.
            let data = fs::read_to_string(format!("/run/udev/data/b{major}:{minor}")).ok()?;
            let label = data
                .lines()
                .find_map(|line| line.strip_prefix("E:ID_FS_LABEL_ENC="))?;
            let mut bytes = Vec::with_capacity(label.len());
            let mut input = label.chars();
            while let Some(ch) = input.next() {
                if ch == '\\' && input.next()? == 'x' {
                    let high = input.next()?.to_digit(16)?;
                    let low = input.next()?.to_digit(16)?;
                    bytes.push((high * 16 + low) as u8);
                } else if ch.is_ascii() {
                    bytes.push(ch as u8);
                } else {
                    bytes.extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
                }
            }
            String::from_utf8(bytes)
                .ok()
                .filter(|label| !label.is_empty())
        })
        .or_else(|| (root == Path::new("/")).then(|| "File System".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folder_browse_mountinfo_distinguishes_local_and_remote_mounts() {
        let media = Path::new("/media/example");
        for (fs_type, local) in [
            ("ext4", true),
            ("fuseblk", true),
            ("nfs4", false),
            ("cifs", false),
            ("smb3", false),
            ("fuse.sshfs", false),
            ("9p", false),
        ] {
            let row = format!(
                "19 3 8:2 / /media/example/Sample\\040Volume rw shared:1 - {fs_type} source rw"
            );
            let mount = mount(row.as_bytes(), media).unwrap();
            assert_eq!(mount.root, Path::new("/media/example/Sample Volume"));
            assert!(mount.starting_place);
            assert_eq!(mount.local, local, "{fs_type}");
        }
    }
}
