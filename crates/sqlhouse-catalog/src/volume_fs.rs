use std::path::{Component, Path, PathBuf};

use chrono::{DateTime, Utc};
use tokio::fs;

use crate::error::CatalogError;
use crate::types::{DirectoryEntry, DirectoryListResponse, FileMetadata};

/// Validate a Unity Catalog identifier (catalog, schema, table, or volume name).
pub fn validate_uc_identifier(name: &str, label: &str) -> Result<String, CatalogError> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 255 {
        return Err(CatalogError::InvalidArgument(format!(
            "{label} must be between 1 and 255 characters"
        )));
    }
    if !trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(CatalogError::InvalidArgument(format!(
            "{label} contains invalid characters: '{trimmed}'"
        )));
    }
    if trimmed == "." || trimmed == ".." {
        return Err(CatalogError::InvalidArgument(format!(
            "{label} cannot be '.' or '..'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Strictly decode and sanitize a relative path inside a Unity Catalog Volume.
///
/// Rejects null bytes, backslashes, URL-encoded separators or dot segments (including
/// double-encoding), absolute paths, drive prefixes, and `..` / `.` segments.
pub fn sanitize_volume_relative_path(
    raw: &str,
    allow_empty: bool,
) -> Result<PathBuf, CatalogError> {
    if raw.contains('\0') {
        return Err(CatalogError::InvalidPath(
            "path must not contain null bytes".to_string(),
        ));
    }

    // Repeatedly percent-decode up to 4 rounds to defeat double/triple encoding attacks.
    let mut decoded = raw.to_string();
    for _ in 0..4 {
        let next = percent_decode_strict(&decoded)?;
        if next == decoded {
            break;
        }
        decoded = next;
    }

    // If percent-signs remain forming encoded dots/slashes/nulls after 4 rounds, reject.
    if decoded.contains('\0')
        || decoded.to_ascii_lowercase().contains("%2e")
        || decoded.to_ascii_lowercase().contains("%2f")
        || decoded.to_ascii_lowercase().contains("%5c")
        || decoded.to_ascii_lowercase().contains("%00")
    {
        return Err(CatalogError::InvalidPath(
            "path contains forbidden encoded characters".to_string(),
        ));
    }

    if decoded.contains('\\') {
        return Err(CatalogError::InvalidPath(
            "path must not contain backslashes".to_string(),
        ));
    }

    if decoded.starts_with('/') {
        return Err(CatalogError::InvalidPath(
            "volume-relative path must not start with '/'".to_string(),
        ));
    }

    let trimmed = decoded.trim_end_matches('/');
    if trimmed.is_empty() {
        return if allow_empty {
            Ok(PathBuf::new())
        } else {
            Err(CatalogError::InvalidPath(
                "file path must not be empty".to_string(),
            ))
        };
    }

    let mut clean = PathBuf::new();
    for segment in trimmed.split('/') {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.trim_end_matches([' ', '.']).is_empty()
        {
            return Err(CatalogError::InvalidPath(
                "path traversal or empty segment is forbidden".to_string(),
            ));
        }
        // Extra guard against Windows-style drive prefixes like C:
        if segment.len() >= 2
            && segment.as_bytes()[0].is_ascii_alphabetic()
            && segment.as_bytes()[1] == b':'
        {
            return Err(CatalogError::InvalidPath(
                "drive prefix is forbidden in volume path".to_string(),
            ));
        }
        let path_seg = Path::new(segment);
        let mut comps = path_seg.components();
        match (comps.next(), comps.next()) {
            (Some(Component::Normal(os)), None) => clean.push(os),
            _ => {
                return Err(CatalogError::InvalidPath(
                    "invalid path segment in volume path".to_string(),
                ));
            }
        }
    }

    Ok(clean)
}

fn percent_decode_strict(input: &str) -> Result<String, CatalogError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(CatalogError::InvalidPath(
                    "truncated percent-encoding in volume path".to_string(),
                ));
            }
            let hi = hex_val(bytes[i + 1]).ok_or_else(|| {
                CatalogError::InvalidPath("invalid percent-encoding in volume path".to_string())
            })?;
            let lo = hex_val(bytes[i + 2]).ok_or_else(|| {
                CatalogError::InvalidPath("invalid percent-encoding in volume path".to_string())
            })?;
            let val = (hi << 4) | lo;
            if val == 0 {
                return Err(CatalogError::InvalidPath(
                    "null byte percent-encoding is forbidden".to_string(),
                ));
            }
            out.push(val);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| CatalogError::InvalidPath("volume path is not valid UTF-8".to_string()))
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Resolve `relative_path` under `volume_root`, rejecting symlink escapes outside `volume_root`.
pub async fn resolve_safe_volume_path(
    volume_root: &Path,
    raw_relative: &str,
    allow_empty: bool,
) -> Result<(PathBuf, PathBuf), CatalogError> {
    let rel = sanitize_volume_relative_path(raw_relative, allow_empty)?;
    fs::create_dir_all(volume_root).await?;
    let canon_root = fs::canonicalize(volume_root).await?;

    let candidate = if rel.as_os_str().is_empty() {
        canon_root.clone()
    } else {
        canon_root.join(&rel)
    };

    // Walk upwards until an existing ancestor is found, canonicalize it, and verify containment.
    let mut probe = candidate.as_path();
    let mut suffix: Vec<std::ffi::OsString> = Vec::new();
    while !fs::try_exists(probe).await.unwrap_or(false) {
        if let Some(name) = probe.file_name() {
            suffix.push(name.to_os_string());
        }
        match probe.parent() {
            Some(parent) => probe = parent,
            None => {
                return Err(CatalogError::InvalidPath(
                    "path escapes volume root".to_string(),
                ));
            }
        }
    }

    let mut resolved = fs::canonicalize(probe).await?;
    if !resolved.starts_with(&canon_root) {
        return Err(CatalogError::InvalidPath(
            "path escapes volume root via symlink".to_string(),
        ));
    }
    for part in suffix.into_iter().rev() {
        resolved.push(part);
    }
    if !resolved.starts_with(&canon_root) {
        return Err(CatalogError::InvalidPath(
            "resolved path escapes volume root".to_string(),
        ));
    }

    Ok((resolved, rel))
}

/// Local filesystem backend for Unity Catalog Volumes (`/api/2.0/fs/files/...`).
#[derive(Debug, Clone)]
pub struct VolumeFs;

impl VolumeFs {
    pub async fn put_file(
        volume_root: &Path,
        raw_relative: &str,
        data: &[u8],
        overwrite: bool,
    ) -> Result<(), CatalogError> {
        let (path, _) = resolve_safe_volume_path(volume_root, raw_relative, false).await?;
        if path.exists() && path.is_dir() {
            return Err(CatalogError::InvalidPath(
                "target path is a directory".to_string(),
            ));
        }
        if !overwrite && path.exists() {
            return Err(CatalogError::AlreadyExists(
                "file already exists and overwrite is false".to_string(),
            ));
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
            // Re-verify parent containment after creation.
            let canon_root = fs::canonicalize(volume_root).await?;
            let canon_parent = fs::canonicalize(parent).await?;
            if !canon_parent.starts_with(&canon_root) {
                return Err(CatalogError::InvalidPath(
                    "parent directory escapes volume root".to_string(),
                ));
            }
        }
        let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
        fs::write(&tmp, data).await?;
        fs::rename(&tmp, &path).await?;
        Ok(())
    }

    pub async fn get_file(volume_root: &Path, raw_relative: &str) -> Result<Vec<u8>, CatalogError> {
        let (path, _) = resolve_safe_volume_path(volume_root, raw_relative, false).await?;
        if !fs::try_exists(&path).await.unwrap_or(false) {
            return Err(CatalogError::NotFound(format!(
                "file not found: {raw_relative}"
            )));
        }
        let meta = fs::metadata(&path).await?;
        if meta.is_dir() {
            return Err(CatalogError::InvalidPath(
                "cannot read directory via files endpoint".to_string(),
            ));
        }
        Ok(fs::read(&path).await?)
    }

    pub async fn head_file(
        volume_root: &Path,
        raw_relative: &str,
    ) -> Result<FileMetadata, CatalogError> {
        let (path, _) = resolve_safe_volume_path(volume_root, raw_relative, false).await?;
        if !fs::try_exists(&path).await.unwrap_or(false) {
            return Err(CatalogError::NotFound(format!(
                "file not found: {raw_relative}"
            )));
        }
        let meta = fs::metadata(&path).await?;
        if meta.is_dir() {
            return Err(CatalogError::InvalidPath(
                "target path is a directory".to_string(),
            ));
        }
        let last_modified_ms = meta
            .modified()
            .ok()
            .map(|t| DateTime::<Utc>::from(t).timestamp_millis())
            .unwrap_or(0);
        Ok(FileMetadata {
            content_length: meta.len(),
            last_modified_ms,
            content_type: "application/octet-stream",
        })
    }

    pub async fn delete_file(volume_root: &Path, raw_relative: &str) -> Result<(), CatalogError> {
        let (path, _) = resolve_safe_volume_path(volume_root, raw_relative, false).await?;
        if !fs::try_exists(&path).await.unwrap_or(false) {
            return Err(CatalogError::NotFound(format!(
                "file not found: {raw_relative}"
            )));
        }
        let meta = fs::metadata(&path).await?;
        if meta.is_dir() {
            return Err(CatalogError::InvalidPath(
                "cannot delete directory via files endpoint".to_string(),
            ));
        }
        fs::remove_file(&path).await?;
        Ok(())
    }

    pub async fn list_directory(
        volume_root: &Path,
        catalog: &str,
        schema: &str,
        volume: &str,
        raw_relative: &str,
        page_size: Option<usize>,
    ) -> Result<DirectoryListResponse, CatalogError> {
        let (dir_path, rel) = resolve_safe_volume_path(volume_root, raw_relative, true).await?;
        if !fs::try_exists(&dir_path).await.unwrap_or(false) {
            return Err(CatalogError::NotFound(format!(
                "directory not found: {raw_relative}"
            )));
        }
        let meta = fs::metadata(&dir_path).await?;
        if !meta.is_dir() {
            return Err(CatalogError::InvalidPath(
                "target path is not a directory".to_string(),
            ));
        }

        let mut entries = Vec::new();
        let mut rd = fs::read_dir(&dir_path).await?;
        while let Some(entry) = rd.next_entry().await? {
            let name = entry.file_name().to_string_lossy().to_string();
            let entry_meta = entry.metadata().await?;
            let is_dir = entry_meta.is_dir();
            let rel_child = if rel.as_os_str().is_empty() {
                name.clone()
            } else {
                format!("{}/{}", rel.to_string_lossy().replace('\\', "/"), name)
            };
            let full_path = format!("/Volumes/{catalog}/{schema}/{volume}/{rel_child}");
            let last_modified = entry_meta
                .modified()
                .ok()
                .map(|t| DateTime::<Utc>::from(t).timestamp_millis())
                .unwrap_or(0);
            entries.push(DirectoryEntry {
                path: if is_dir {
                    format!("{full_path}/")
                } else {
                    full_path
                },
                is_directory: is_dir,
                file_size: if is_dir { 0 } else { entry_meta.len() },
                last_modified,
                name,
            });
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        if let Some(limit) = page_size {
            entries.truncate(limit);
        }

        Ok(DirectoryListResponse {
            contents: entries,
            next_page_token: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tempfile::tempdir;

    #[test]
    fn rejects_traversal_variants() {
        let bad_paths = [
            "../etc/passwd",
            "a/../../secret",
            "%2e%2e/secret",
            "%252e%252e/secret",
            "a%2f..%2fb",
            "a\\b",
            "a%5cb",
            "/abs/path",
            "a/./b",
            "a//b",
            "foo\0bar",
            "foo%00bar",
            "C:/windows/system32",
            "",
        ];
        for bad in bad_paths {
            assert!(
                sanitize_volume_relative_path(bad, false).is_err(),
                "expected rejection for {bad:?}"
            );
        }
        assert!(sanitize_volume_relative_path("", true).is_ok());
        assert_eq!(
            sanitize_volume_relative_path("nested/dir/file.json", false).unwrap(),
            PathBuf::from("nested/dir/file.json")
        );
    }

    #[tokio::test]
    async fn volume_fs_crud_roundtrip() {
        let tmp = tempdir().unwrap();
        let root = tmp.path().join("vol");
        VolumeFs::put_file(&root, "dir/hello.txt", b"hello volume", true)
            .await
            .unwrap();
        let data = VolumeFs::get_file(&root, "dir/hello.txt").await.unwrap();
        assert_eq!(data, b"hello volume");
        let head = VolumeFs::head_file(&root, "dir/hello.txt").await.unwrap();
        assert_eq!(head.content_length, 12);

        let list = VolumeFs::list_directory(&root, "workspace", "default", "v", "dir", None)
            .await
            .unwrap();
        assert_eq!(list.contents.len(), 1);
        assert_eq!(list.contents[0].name, "hello.txt");

        VolumeFs::delete_file(&root, "dir/hello.txt").await.unwrap();
        assert_eq!(
            VolumeFs::get_file(&root, "dir/hello.txt")
                .await
                .unwrap_err()
                .status_code(),
            404
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rejects_symlink_escape() {
        let tmp = tempdir().unwrap();
        let root = tmp.path().join("vol");
        let outside = tmp.path().join("secret.txt");
        fs::create_dir_all(&root).await.unwrap();
        fs::write(&outside, b"top-secret").await.unwrap();
        std::os::unix::fs::symlink(&outside, root.join("link.txt")).unwrap();

        let err = VolumeFs::get_file(&root, "link.txt").await.unwrap_err();
        assert!(matches!(err, CatalogError::InvalidPath(_)));
    }

    proptest! {
        #[test]
        fn sanitizer_never_yields_parent_or_root_components(raw in ".*") {
            if let Ok(path) = sanitize_volume_relative_path(&raw, true) {
                for comp in path.components() {
                    prop_assert!(matches!(comp, Component::Normal(_)));
                    let s = comp.as_os_str().to_string_lossy();
                    prop_assert!(!s.trim_end_matches([' ', '.']).is_empty());
                    prop_assert!(!s.contains('\\'));
                    prop_assert!(!s.contains('\0'));
                }
            }
        }

        #[test]
        fn encoded_dot_dot_always_rejected(prefix in "[a-z0-9_]{0,8}", suffix in "[a-z0-9_]{0,8}") {
            let candidates = [
                format!("{prefix}/../{suffix}"),
                format!("{prefix}/%2e%2e/{suffix}"),
                format!("{prefix}/%252e%252e/{suffix}"),
                format!("{prefix}%5c..%5c{suffix}"),
            ];
            for c in candidates {
                prop_assert!(sanitize_volume_relative_path(&c, true).is_err());
            }
        }
    }
}
