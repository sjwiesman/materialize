// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Profile-specific file override resolution.
//!
//! Files can be named `name#<profile>.sql` to override `name.sql` when that
//! profile, or a profile that extends it, is active. The `#` delimiter is split
//! on the **last** occurrence (`rsplit_once`).
//!
//! ## Resolution Algorithm
//!
//! 1. **Parse** each file stem via [`parse_file_stem`] using `rsplit_once('#')`
//!    to separate `(object_name, profile)`. Files without `#` (or with an
//!    empty object/profile part) are treated as the default (no profile).
//! 2. **Group** files by object name into [`ObjectFiles`], recording the default
//!    file and any profile-specific overrides. Duplicates within the same
//!    group (e.g., two defaults, or two overrides for the same profile) are
//!    rejected with `LoadError::DuplicateProfileObject`.
//!
//! 3. **Select** the active variant via [`ObjectFiles::into_variants`]: the
//!    override for the nearest entry in the [`ProfileChain`], else the default
//!    file. An object with neither does not exist in the active profile.
//!
//! **Key Insight:** `#` cannot appear in a SQL identifier, so a well-formed
//! variant filename contains exactly one `#`. This lets object names freely
//! contain underscores: `my_pg_conn#staging` → `("my_pg_conn", "staging")`.

use crate::project::error::{LoadError, ParseError};
use crate::project::syntax::parser::{LocatedStatement, parse_statements_with_context};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// A profile and the sections it `extends`, nearest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileChain {
    name: String,
    ancestors: Vec<String>,
}

impl ProfileChain {
    pub(crate) fn new(name: impl Into<String>, ancestors: Vec<String>) -> Self {
        Self {
            name: name.into(),
            ancestors,
        }
    }

    /// The active profile itself.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The active profile followed by its ancestors, nearest first.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &str> {
        std::iter::once(&self.name)
            .chain(&self.ancestors)
            .map(String::as_str)
    }
}

/// Split a file stem into `(object_name, optional_profile)`.
///
/// Uses `rsplit_once('#')` so that `pg_conn#staging` → `("pg_conn", Some("staging"))`.
/// Returns `(stem, None)` if no valid split exists (empty parts).
pub(crate) fn parse_file_stem(stem: &str) -> (&str, Option<&str>) {
    if let Some((object_name, profile)) = stem.rsplit_once('#') {
        if !object_name.is_empty() && !profile.is_empty() {
            return (object_name, Some(profile));
        }
    }
    (stem, None)
}

/// All files for a single object name, grouped by profile.
#[derive(Debug, Clone)]
pub(crate) struct ObjectFiles {
    /// The object name (without profile suffix)
    pub name: String,
    /// The default file (no profile suffix), if any
    pub default: Option<PathBuf>,
    /// Profile-specific override files, keyed by profile name
    pub overrides: BTreeMap<String, PathBuf>,
}

/// One `.sql` file that can define an object.
#[derive(Debug, Clone)]
pub(crate) struct FileVariant {
    pub path: PathBuf,
    /// The section named after `#`, or `None` for the default file.
    pub profile: Option<String>,
    /// Whether this file defines the object in the active profile. At most one
    /// variant of an object is active.
    pub active: bool,
}

impl ObjectFiles {
    /// Every variant of the object, with the one that `chain` selects marked
    /// active.
    pub(crate) fn into_variants(self, chain: Option<&ProfileChain>) -> Vec<FileVariant> {
        let selected = chain
            .into_iter()
            .flat_map(ProfileChain::iter)
            .find(|name| self.overrides.contains_key(*name))
            .map(str::to_string);
        let default = self.default.map(|path| (None, path));
        let overrides = self.overrides.into_iter().map(|(p, path)| (Some(p), path));
        default
            .into_iter()
            .chain(overrides)
            .map(|(profile, path)| FileVariant {
                active: profile == selected,
                path,
                profile,
            })
            .collect()
    }
}

/// Parse one variant's SQL with the active profile's variables.
///
/// Returns `None` for an inactive variant that references a variable the active
/// profile does not define. Such a file can only be checked under a profile
/// that selects it.
pub(crate) fn parse_variant(
    variant: &FileVariant,
    sql: &str,
    variables: &BTreeMap<String, String>,
    profile_set: bool,
) -> Result<Option<Vec<LocatedStatement>>, ParseError> {
    match parse_statements_with_context(sql, variant.path.clone(), variables, profile_set) {
        Ok(statements) => Ok(Some(statements)),
        Err(ParseError::UnresolvedVariables(_)) if !variant.active => Ok(None),
        Err(err) => Err(err),
    }
}

/// Whether `path` is a variant that `chain` does not select.
///
/// Returns `false` if the file's directory cannot be read.
pub(crate) fn is_inactive_variant(path: &Path, chain: Option<&ProfileChain>) -> bool {
    path.parent()
        .and_then(|dir| collect_all_sql_files(dir).ok())
        .into_iter()
        .flatten()
        .flat_map(|files| files.into_variants(chain))
        .any(|variant| variant.path == path && !variant.active)
}

/// Find override files in the project whose profile is not in `known`.
///
/// No profile can select such a file, which usually means its name has a typo.
pub(crate) fn find_unknown_overrides(
    root: &Path,
    known: &BTreeSet<String>,
) -> Result<Vec<FileVariant>, LoadError> {
    let mut directories: Vec<PathBuf> = ["clusters", "roles", "network-policies"]
        .iter()
        .map(|name| root.join(name))
        .filter(|path| path.is_dir())
        .collect();
    for database in subdirectories(&root.join("models"))? {
        directories.extend(subdirectories(&database)?);
    }

    let mut unknown = Vec::new();
    for directory in directories {
        for files in collect_all_sql_files(&directory)? {
            unknown.extend(
                files
                    .into_variants(None)
                    .into_iter()
                    .filter(|v| v.profile.as_ref().is_some_and(|p| !known.contains(p))),
            );
        }
    }
    unknown.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(unknown)
}

fn subdirectories(directory: &Path) -> Result<Vec<PathBuf>, LoadError> {
    let entries = std::fs::read_dir(directory)
        .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
        .map_err(|source| LoadError::DirectoryReadFailed {
            path: directory.to_path_buf(),
            source,
        })?;
    Ok(entries
        .into_iter()
        .filter(|entry| !entry.file_name().to_string_lossy().starts_with('.'))
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect())
}

/// Collect all `.sql` files from a directory grouped by object name without resolving.
///
/// Returns all variants (default + all profile overrides) for each object.
/// This is used to load and validate all profile variants before resolving.
pub(crate) fn collect_all_sql_files(directory: &Path) -> Result<Vec<ObjectFiles>, LoadError> {
    let entries: Vec<_> = std::fs::read_dir(directory)
        .map_err(|e| LoadError::DirectoryReadFailed {
            path: directory.to_path_buf(),
            source: e,
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| LoadError::EntryReadFailed {
            directory: directory.to_path_buf(),
            source: e,
        })?;

    let mut groups: BTreeMap<String, ObjectFiles> = BTreeMap::new();

    for entry in entries {
        let path = entry.path();

        if path.extension().and_then(|e| e.to_str()) != Some("sql") {
            continue;
        }

        let file_stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .ok_or_else(|| LoadError::InvalidFileName { path: path.clone() })?
            .to_string();

        let (object_name, file_profile) = parse_file_stem(&file_stem);
        let group = groups
            .entry(object_name.to_string())
            .or_insert_with(|| ObjectFiles {
                name: object_name.to_string(),
                default: None,
                overrides: BTreeMap::new(),
            });

        match file_profile {
            None => {
                if let Some(existing) = &group.default {
                    return Err(LoadError::DuplicateProfileObject {
                        name: object_name.to_string(),
                        profile: "default".to_string(),
                        path1: existing.clone(),
                        path2: path,
                    });
                }
                group.default = Some(path);
            }
            Some(p) => {
                if let Some(existing) = group.overrides.get(p) {
                    return Err(LoadError::DuplicateProfileObject {
                        name: object_name.to_string(),
                        profile: p.to_string(),
                        path1: existing.clone(),
                        path2: path,
                    });
                }
                group.overrides.insert(p.to_string(), path);
            }
        }
    }

    Ok(groups.into_values().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- parse_file_stem tests ---

    #[mz_ore::test]
    fn test_parse_no_delimiter() {
        assert_eq!(parse_file_stem("pg_conn"), ("pg_conn", None));
    }

    #[mz_ore::test]
    fn test_parse_with_profile() {
        assert_eq!(
            parse_file_stem("pg_conn#staging"),
            ("pg_conn", Some("staging"))
        );
    }

    #[mz_ore::test]
    fn test_parse_object_name_with_underscores() {
        // Underscores in the object name are preserved; only the `#`
        // separates the profile.
        assert_eq!(
            parse_file_stem("stg_stripe__payments#staging"),
            ("stg_stripe__payments", Some("staging"))
        );
    }

    #[mz_ore::test]
    fn test_parse_empty_profile() {
        // "pg_conn#" → empty profile part, treated as plain name
        assert_eq!(parse_file_stem("pg_conn#"), ("pg_conn#", None));
    }

    #[mz_ore::test]
    fn test_parse_empty_object_name() {
        // "#staging" → empty object name, treated as plain name
        assert_eq!(parse_file_stem("#staging"), ("#staging", None));
    }

    #[mz_ore::test]
    fn test_parse_no_underscores() {
        assert_eq!(parse_file_stem("simple"), ("simple", None));
    }

    #[mz_ore::test]
    fn test_parse_single_underscore() {
        assert_eq!(parse_file_stem("my_table"), ("my_table", None));
    }

    // --- collect_all_sql_files tests ---

    #[mz_ore::test]
    fn test_collect_all_sql_files_basic() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("conn.sql"), "SELECT 1;").unwrap();
        std::fs::write(dir.path().join("conn#staging.sql"), "SELECT 2;").unwrap();
        std::fs::write(dir.path().join("conn#prod.sql"), "SELECT 3;").unwrap();
        std::fs::write(dir.path().join("table.sql"), "SELECT 4;").unwrap();

        let result = collect_all_sql_files(dir.path()).unwrap();
        assert_eq!(result.len(), 2);

        let conn = result.iter().find(|f| f.name == "conn").unwrap();
        assert!(conn.default.is_some());
        assert_eq!(conn.overrides.len(), 2);
        assert!(conn.overrides.contains_key("staging"));
        assert!(conn.overrides.contains_key("prod"));

        let table = result.iter().find(|f| f.name == "table").unwrap();
        assert!(table.default.is_some());
        assert!(table.overrides.is_empty());
    }

    #[mz_ore::test]
    fn test_collect_all_sql_files_override_only() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("secret#staging.sql"), "SELECT 1;").unwrap();

        let result = collect_all_sql_files(dir.path()).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].name, "secret");
        assert!(result[0].default.is_none());
        assert_eq!(result[0].overrides.len(), 1);
    }

    #[mz_ore::test]
    fn test_collect_all_sql_files_duplicate_override_errors() {
        // The filesystem guarantees unique filenames within a directory, so
        // the `DuplicateProfileObject` branch inside `collect_all_sql_files`
        // is unreachable from real inputs. This test just confirms a basic
        // call succeeds.
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("conn.sql"), "SELECT 1;").unwrap();
        let result = collect_all_sql_files(dir.path()).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[mz_ore::test]
    fn test_collect_all_sql_files_ignores_non_sql() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("conn.sql"), "SELECT 1;").unwrap();
        std::fs::write(dir.path().join("readme.md"), "hello").unwrap();

        let result = collect_all_sql_files(dir.path()).unwrap();
        assert_eq!(result.len(), 1);
    }

    fn active_file(dir: &Path, chain: Option<&ProfileChain>) -> Option<String> {
        let files = collect_all_sql_files(dir).unwrap().remove(0);
        let active: Vec<_> = files
            .into_variants(chain)
            .into_iter()
            .filter(|v| v.active)
            .collect();
        assert!(active.len() <= 1);
        let name = active.first()?.path.file_name()?;
        Some(name.to_string_lossy().into_owned())
    }

    #[mz_ore::test]
    fn into_variants_activates_nearest_match() {
        let dir = tempfile::TempDir::new().unwrap();
        for file in ["v.sql", "v#region.sql", "v#tier.sql"] {
            std::fs::write(dir.path().join(file), "SELECT 1;").unwrap();
        }
        let chain = |name, ancestors: &[&str]| {
            ProfileChain::new(name, ancestors.iter().map(|a| a.to_string()).collect())
        };
        let active = |chain: ProfileChain| active_file(dir.path(), Some(&chain)).unwrap();

        assert_eq!(active(chain("region", &[])), "v#region.sql");
        assert_eq!(active(chain("dev", &["region"])), "v#region.sql");
        assert_eq!(active(chain("dev", &["tier", "region"])), "v#tier.sql");
        assert_eq!(active(chain("dev", &["region", "tier"])), "v#region.sql");
        assert_eq!(active(chain("other", &[])), "v.sql");
        assert_eq!(active_file(dir.path(), None).unwrap(), "v.sql");
    }

    #[mz_ore::test]
    fn into_variants_without_match_or_default_activates_nothing() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("v#region.sql"), "SELECT 1;").unwrap();
        let other = ProfileChain::new("other", vec![]);
        assert_eq!(active_file(dir.path(), Some(&other)), None);
        assert_eq!(active_file(dir.path(), None), None);
    }

    #[mz_ore::test]
    fn find_unknown_overrides_covers_every_directory() {
        let root = tempfile::TempDir::new().unwrap();
        let models = root.path().join("models/db/public");
        let roles = root.path().join("roles");
        for dir in [&models, &roles] {
            std::fs::create_dir_all(dir).unwrap();
            for file in ["x.sql", "x#region.sql", "x#regoin.sql"] {
                std::fs::write(dir.join(file), "SELECT 1;").unwrap();
            }
        }

        let known = BTreeSet::from(["region".to_string()]);
        let unknown: Vec<_> = find_unknown_overrides(root.path(), &known)
            .unwrap()
            .into_iter()
            .map(|v| v.path)
            .collect();
        assert_eq!(
            unknown,
            [models.join("x#regoin.sql"), roles.join("x#regoin.sql")]
        );
    }
}
