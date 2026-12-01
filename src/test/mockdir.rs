// SPDX-License-Identifier: BSD-3-Clause
// Copyright (c) 2026 Nutanix, Inc.
//
// Author: Leonardo Forchini <leonardo.forchini@nutanix.com>
//
//! `tempfile::TempDir` wrapper which controls the prefix of
//! `crate::path::Path`s. This is intended to allow unit tests to be run in
//! parallel with independent path prefixes. Each test is able to get its own
//! `TempDir` which `Path`s will implicitly treat as their root and can use as
//! their working directories.

use std::{cell::RefCell, fs};

use rstest::fixture;

use crate::path::Path;

thread_local! {
    pub static ROOT_OVERRIDE: RefCell<Option<std::path::PathBuf>> = const { RefCell::new(None) };
}

/// Scoped root override for tests that access absolute paths through
/// `crate::path::Path`.
pub(crate) struct RootOverride {
    previous: Option<std::path::PathBuf>,
}

impl RootOverride {
    /// Override the root used by new `crate::path::Path`s on the current test
    /// thread. Any new absolute `Path`s will start with `"{root}/"`.
    fn new(root: impl Into<std::path::PathBuf>) -> Self {
        let previous = ROOT_OVERRIDE.with(|slot| slot.replace(Some(root.into())));
        Self { previous }
    }
}

impl Drop for RootOverride {
    /// Restore the per-thread override with the previous value.
    fn drop(&mut self) {
        ROOT_OVERRIDE.with(|root| {
            root.replace(self.previous.take());
        });
    }
}

/// Temporary mock root installed as the current test thread's
/// `crate::util::Path` prefix.
pub(crate) struct MockDir {
    /// Resets per-thread override on drop.
    _root_override: RootOverride,
    /// Delete FS dir on drop.
    dir: tempfile::TempDir,
}

impl MockDir {
    /// Create a new tempdir based `MockDir` and set the per-thread override.
    pub(crate) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let root_override = RootOverride::new(&path);
        Self {
            _root_override: root_override,
            dir,
        }
    }

    /// Populate mock `/proc/<pid>/stat` for the current process.
    pub(crate) fn populate_mock_proc(&self) {
        let id = std::process::id();

        let stat = Path::new(&format!("/proc/{id}/stat"));
        let content = format!(
            "{id} (cat) R 25857 25867 25857 34816 25867 4194304 87 0 0 0 0 0 0 0 20 0 1 0 374520 8642560 461 18446744073709551615 102306264633344 102306264650929 140726966597728 0 0 0 0 0 0 0 0 0 17 4 0 0 0 0 0 102306264664720 102306264666216 102306407137280 140726966604044 140726966604064 140726966604064 140726966607851 0"
        );

        if let Some(parent) = stat.parent() {
            let _ = fs::create_dir_all(parent);
            let _ = fs::write(&stat, content);
        }
    }
}

/// Create a new `MockDir` as an `rstest` fixture
#[fixture]
pub(crate) fn mockdir() -> MockDir {
    let md = MockDir::new();
    md.populate_mock_proc();
    md
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::path::{Path, effective_root};

    /// Ensure that a new `MockDir` actually changes the effective root.
    #[test]
    fn test_mockdir_changes_effective_root() {
        let old_root = effective_root();

        let _mockdir = MockDir::new();
        assert_ne!(old_root, effective_root());
    }

    /// Ensure new `util::Paths`s use a given `MockDir`'s prefix.
    #[rstest]
    fn test_mockdir_modifies_util_paths(mockdir: MockDir) {
        let util_path = Path::from("/etc/passwd");
        assert_ne!(mockdir.dir.path(), std::path::Path::new("/"));
        assert_eq!(
            util_path.to_path_buf(),
            mockdir.dir.path().join("etc/passwd")
        );
    }

    /// Ensure paths created before a new `MockDir` are not prefixed with its
    /// dir.
    // TODO is this the behaviour we want? MockDirs will mostly be used as
    // fixtures so I don't think it should come up too often.
    #[test]
    fn test_mockdir_preserves_existing_paths() {
        let util_path = Path::from("/etc/passwd");

        let mockdir = MockDir::new();
        assert_ne!(
            util_path.to_path_buf(),
            mockdir.dir.path().join("etc/passwd")
        );
    }

    /// Ensure once a `MockDir` goes out of scope the effective root is
    /// restored.
    // TODO how to prevent reversion corruption when dropped out of order?
    //   * panic when recursively created?
    //   * weird lifetime solution?
    //   * explicit linked list?
    // We should come up with a proper solution if/when the path stuff is
    // extracted into another crate.
    #[test]
    fn test_mockdir_reverts_on_drop() {
        let _outer = MockDir::new();
        let outer_path = effective_root();

        let inner_path = {
            let _inner = MockDir::new();
            effective_root()
        };

        let post_drop_path = effective_root();

        assert_ne!(outer_path, inner_path);
        assert_eq!(outer_path, post_drop_path);
    }
}
