use sha2::{Digest, Sha256};
use std::path::{Component, Path, PathBuf};

pub(super) const MANIFEST: &str = include_str!("../fixtures/datafusion-local-files.tsv");

#[derive(Debug, PartialEq, Eq)]
struct FileBinding {
    path: PathBuf,
    size: u64,
    sha256: String,
}

#[derive(Clone, Debug)]
pub(super) struct FileBindings {
    pub root: PathBuf,
    pub workspace: PathBuf,
    pub manifest: String,
}

impl FileBindings {
    pub fn files(&self, locations: &[String]) -> Result<Vec<String>, String> {
        let mut result = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        for location in locations {
            let normalized = fixture_path(location, &self.workspace)?;
            let files = if self.directory_count(&normalized).is_some() {
                self.partition_members(location)?
                    .into_iter()
                    .map(|name| format!("{}/{name}", location.trim_end_matches('/')))
                    .collect()
            } else {
                vec![location.clone()]
            };
            for file in files {
                if !seen.insert(fixture_path(&file, &self.workspace)?) {
                    return Err("duplicate fixture location".into());
                }
                result.push(file);
            }
        }
        Ok(result)
    }

    // Never infer a complete directory from an arbitrary subset of pinned files.
    fn directory_count(&self, root: &Path) -> Option<usize> {
        self.manifest
            .lines()
            .filter_map(|line| line.strip_prefix("# directory\t")?.split_once('\t'))
            .find(|(name, _)| Path::new(name) == root)?
            .1
            .parse()
            .ok()
    }

    /// Enumerate manifest entries only. Each file still goes through read()
    /// for no-follow, size and digest checks before its rows can be used.
    pub fn partition_members(&self, location: &str) -> Result<Vec<String>, String> {
        let root = fixture_path(location, &self.workspace)?;
        if root.as_os_str().is_empty() {
            return Err("empty partition root".into());
        }
        let mut members = Vec::new();
        for line in self.manifest.lines().filter(|line| !line.starts_with('#')) {
            let (file, _) = line.split_once('\t').ok_or("invalid fixture manifest")?;
            if let Ok(relative) = Path::new(file).strip_prefix(&root) {
                if relative
                    .components()
                    .any(|c| !matches!(c, Component::Normal(_)))
                    || relative.as_os_str().is_empty()
                {
                    return Err("invalid partition member".into());
                }
                members.push(
                    relative
                        .to_str()
                        .ok_or("invalid partition path")?
                        .to_owned(),
                );
            }
        }
        if members.is_empty() || self.directory_count(&root) != Some(members.len()) {
            return Err("missing or incomplete manifest directory".into());
        }
        members.sort();
        Ok(members)
    }

    pub fn from_environment() -> Option<Self> {
        std::env::var_os("VELORIX_SLT_FIXTURE_ROOT").map(|root| Self {
            root: root.into(),
            workspace: "datafusion/sqllogictest".into(),
            manifest: MANIFEST.into(),
        })
    }

    pub fn read(&self, location: &str) -> Result<Vec<u8>, String> {
        if !self.root.is_absolute() {
            return Err("fixture root must be an absolute owned directory".into());
        }
        let entry = binding(location, &self.workspace, &self.manifest)?;
        let bytes = read_beneath(&self.root, &entry.path, entry.size)?;
        validate_bytes(&entry, &bytes)?;
        Ok(bytes)
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn read_beneath(root: &Path, path: &Path, size: u64) -> Result<Vec<u8>, String> {
    use std::ffi::CString;
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::OpenOptionsExt;

    #[cfg(target_os = "macos")]
    const NOFOLLOW: i32 = 0x100;
    #[cfg(target_os = "linux")]
    const NOFOLLOW: i32 = 0x20000;
    #[cfg(target_os = "macos")]
    const NONBLOCK: i32 = 0x4;
    #[cfg(target_os = "linux")]
    const NONBLOCK: i32 = 0x800;
    unsafe extern "C" {
        fn openat(fd: i32, path: *const std::ffi::c_char, flags: i32, ...) -> i32;
    }
    let mut directory = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(NOFOLLOW | NONBLOCK)
        .open(root)
        .map_err(|error| format!("fixture root unavailable: {error}"))?;
    if !directory.metadata().map_err(|e| e.to_string())?.is_dir() {
        return Err("fixture root is not a directory".into());
    }
    let parts = path.components().collect::<Vec<_>>();
    for (index, part) in parts.iter().enumerate() {
        let Component::Normal(name) = part else {
            return Err("invalid fixture path component".into());
        };
        let name = CString::new(name.as_bytes()).map_err(|_| "invalid fixture path")?;
        // Each component is opened relative to an already-open directory and cannot be a symlink.
        let fd = unsafe { openat(directory.as_raw_fd(), name.as_ptr(), NOFOLLOW | NONBLOCK) };
        if fd < 0 {
            return Err(format!(
                "fixture missing or unsafe: {}",
                std::io::Error::last_os_error()
            ));
        }
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        let metadata = file.metadata().map_err(|e| e.to_string())?;
        if index + 1 == parts.len() {
            if !metadata.is_file() || metadata.len() != size {
                return Err("fixture is not a regular file or size mismatch".into());
            }
            let mut bytes = Vec::new();
            file.take(size.saturating_add(1))
                .read_to_end(&mut bytes)
                .map_err(|e| format!("fixture read failed: {e}"))?;
            return Ok(bytes);
        }
        if !metadata.is_dir() {
            return Err("fixture parent is not a directory".into());
        }
        directory = file;
    }
    Err("empty fixture path".into())
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn read_beneath(_: &Path, _: &Path, _: u64) -> Result<Vec<u8>, String> {
    Err("safe fixture file access is unavailable on this platform".into())
}

fn fixture_path(location: &str, workspace: &Path) -> Result<PathBuf, String> {
    if location.is_empty() || location.contains(':') || location.contains('\\') {
        return Err("fixture location is empty or contains a URI/invalid separator".into());
    }
    let mut path = PathBuf::new();
    for component in workspace
        .components()
        .chain(Path::new(location).components())
    {
        match component {
            Component::Normal(part) => path.push(part),
            Component::CurDir => {}
            Component::ParentDir if path.pop() => {}
            _ => return Err("fixture location escapes its owned root or is absolute".into()),
        }
    }
    Ok(path)
}

fn binding(location: &str, workspace: &Path, manifest: &str) -> Result<FileBinding, String> {
    let path = fixture_path(location, workspace)?;
    let path_text = path.to_str().ok_or("fixture path is not UTF-8")?;
    let mut matched = None;
    for line in manifest.lines() {
        if line.starts_with('#') {
            continue;
        }
        let fields = line.split('\t').collect::<Vec<_>>();
        if fields.len() != 3 {
            return Err("fixture manifest has an invalid entry".into());
        }
        if fields[0] == path_text {
            if matched.is_some() {
                return Err("fixture manifest has duplicate entries".into());
            }
            let size = fields[1]
                .parse()
                .map_err(|_| "fixture manifest has invalid size")?;
            if fields[2].len() != 64 || !fields[2].bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err("fixture manifest has invalid SHA-256".into());
            }
            matched = Some(FileBinding {
                path: path.clone(),
                size,
                sha256: fields[2].to_ascii_lowercase(),
            });
        }
    }
    matched.ok_or_else(|| format!("fixture location is not listed in the manifest: {path_text:?}"))
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn validate_bytes(binding: &FileBinding, bytes: &[u8]) -> Result<(), String> {
    if bytes.len() as u64 != binding.size {
        return Err("fixture size mismatch".into());
    }
    if sha256_hex(bytes) != binding.sha256 {
        return Err("fixture SHA-256 mismatch".into());
    }
    Ok(())
}

#[test]
fn fixture_policy_binds_pinned_workspace_locations() {
    let workspace = Path::new("datafusion/sqllogictest");
    let csv = binding(
        "../../testing/data/csv/aggregate_test_100.csv",
        workspace,
        MANIFEST,
    )
    .unwrap();
    assert_eq!(csv.size, 14673);
    let parquet = binding(
        "../../parquet-testing/data/alltypes_plain.parquet",
        workspace,
        MANIFEST,
    )
    .unwrap();
    assert_eq!(parquet.size, 1851);
    let aggregate = binding(
        "../core/tests/data/aggregate_simple.csv",
        workspace,
        MANIFEST,
    )
    .unwrap();
    assert_eq!(aggregate.size, 434);
    let window = binding("../core/tests/data/window_2.csv", workspace, MANIFEST).unwrap();
    assert_eq!(window.size, 1101);
    for location in [
        "../../../escape",
        "/tmp/file",
        "https://example.com/file",
        "../../unlisted",
    ] {
        assert!(
            binding(location, workspace, MANIFEST).is_err(),
            "{location}"
        );
    }
}

#[test]
fn fixture_policy_rejects_size_and_hash_mismatch() {
    let manifest =
        "fixture.csv\t3\tba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\n";
    let fixture = binding("fixture.csv", Path::new(""), manifest).unwrap();
    assert!(validate_bytes(&fixture, b"abc").is_ok());
    assert!(validate_bytes(&fixture, b"ab")
        .unwrap_err()
        .contains("size"));
    assert!(validate_bytes(&fixture, b"xyz")
        .unwrap_err()
        .contains("SHA-256"));
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn fixture_policy_read_checks_actual_size_and_hash() {
    let root = tempfile::tempdir().unwrap();
    let bindings = FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest:
            "fixture.csv\t3\tba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\n"
                .into(),
    };
    std::fs::write(root.path().join("fixture.csv"), b"ab").unwrap();
    assert!(bindings.read("fixture.csv").unwrap_err().contains("size"));
    std::fs::write(root.path().join("fixture.csv"), b"xyz").unwrap();
    assert!(bindings
        .read("fixture.csv")
        .unwrap_err()
        .contains("SHA-256"));
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[test]
fn fixture_policy_rejects_missing_and_symlinks() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let manifest =
        "nested/file\t3\tba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad\n";
    let bindings = FileBindings {
        root: root.path().into(),
        workspace: PathBuf::new(),
        manifest: manifest.into(),
    };
    assert!(bindings
        .read("nested/file")
        .unwrap_err()
        .contains("missing"));
    std::fs::create_dir(root.path().join("nested")).unwrap();
    std::fs::write(root.path().join("nested/file"), b"abc").unwrap();
    assert_eq!(bindings.read("nested/file").unwrap(), b"abc");
    std::fs::write(root.path().join("nested/file"), b"xyz").unwrap();
    assert!(bindings
        .read("nested/file")
        .unwrap_err()
        .contains("SHA-256"));
    std::fs::remove_file(root.path().join("nested/file")).unwrap();
    symlink(root.path().join("target"), root.path().join("nested/file")).unwrap();
    std::fs::write(root.path().join("target"), b"abc").unwrap();
    assert!(bindings.read("nested/file").is_err());
    std::fs::remove_file(root.path().join("nested/file")).unwrap();
    std::fs::remove_dir(root.path().join("nested")).unwrap();
    symlink(root.path(), root.path().join("nested")).unwrap();
    assert!(bindings.read("nested/file").is_err());
    for location in [
        "../nested/file",
        "/nested/file",
        "s3://nested/file",
        "other",
    ] {
        assert!(bindings.read(location).is_err());
    }
}
