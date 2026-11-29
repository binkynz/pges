//! The migration rules, checked without a database: a released migration never changes, a migration file is
//! always registered, and `min_compatible` only moves forward, to a version a release already shipped.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{collections::BTreeSet, fmt::Write as _, path::Path};

use pges_postgres::migrate;

/// A migration as it was released.
struct Released {
    scope: Scope,
    name: &'static str,
    /// SHA-256 of the SQL text, as stored in `pges.migrations.checksum`.
    checksum: &'static str,
    /// The first crate release that shipped it.
    release: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    Shared,
    Store,
    Outbox,
}

impl Scope {
    const ALL: [Self; 3] = [Self::Shared, Self::Store, Self::Outbox];

    fn migrations(self) -> &'static [migrate::Migration] {
        match self {
            Self::Shared => migrate::SHARED,
            Self::Store => migrate::STORE,
            Self::Outbox => migrate::OUTBOX,
        }
    }
}

/// Every released migration. When a release is tagged, add each migration it ships for the first time.
///
/// 0.2.0 replaced the shared migration 0001 of 0.1.x, which has no upgrade path to 0.2; the store migration
/// 0001 and `opt_outbox` kept their 0.1.0 text.
const RELEASED: &[Released] = &[
    Released {
        scope: Scope::Shared,
        name: "0001_init",
        checksum: "77072659124ec0b92d3ad79b37fb30f65c38663aaf263a63af2c32a24c95aa03",
        release: "0.2.0",
    },
    Released {
        scope: Scope::Store,
        name: "0001_init",
        checksum: "ecd8ea38c4f41c5cad7949e2e87e608b8d74c2f25ed802a0d0e4c601b0e89ee5",
        release: "0.1.0",
    },
    Released {
        scope: Scope::Outbox,
        name: "opt_outbox",
        checksum: "27f5abdea20ced4b38e64b33ce391cf5541f1b299d4316cbbb85afcc1333e79b",
        release: "0.1.0",
    },
];

/// Migration files that no list registers: `opt_dcb.sql` is applied only by a test, and is not released.
const UNREGISTERED: &[&str] = &["store/opt_dcb.sql"];

/// An edited released migration fails every existing database with `ChecksumMismatch`. Fails here first.
#[test]
fn released_migrations_are_unchanged() {
    for released in RELEASED {
        let migration = released
            .scope
            .migrations()
            .iter()
            .find(|migration| migration.name() == released.name)
            .unwrap_or_else(|| {
                panic!(
                    "{:?} migration {} (released in {}) is gone",
                    released.scope, released.name, released.release
                )
            });

        assert_eq!(
            hex(&migration.checksum()),
            released.checksum,
            "{:?} migration {} was released in {} and must not change; add a new migration instead",
            released.scope,
            released.name,
            released.release
        );
    }
}

/// Released migrations keep their place: a new one is added after them, never before or between.
#[test]
fn released_migrations_come_first() {
    for scope in Scope::ALL {
        let released: Vec<&str> = RELEASED
            .iter()
            .filter(|released| released.scope == scope)
            .map(|released| released.name)
            .collect();
        let names: Vec<&str> = scope
            .migrations()
            .iter()
            .take(released.len())
            .map(migrate::Migration::name)
            .collect();

        assert_eq!(names, released, "{scope:?}");
    }
}

/// A migration's `min_compatible` never goes down: a lower one would let a release that a contract already
/// retired run again. It is at most the migration's own version.
#[test]
fn min_compatible_never_decreases() {
    for scope in Scope::ALL {
        let mut previous = migrate::SchemaVersion::NONE;
        for migration in scope.migrations() {
            assert!(
                migration.min_compatible() >= previous,
                "{scope:?} migration {} lowers min_compatible from {previous} to {}",
                migration.name(),
                migration.min_compatible()
            );
            assert!(
                migration.min_compatible() <= migration.version(),
                "{scope:?} migration {}",
                migration.name()
            );
            previous = migration.min_compatible();
        }
    }
}

/// Expand before contract: a migration not yet released keeps the previous release working, so its
/// `min_compatible` is at most the newest released version of its scope. A contract raises it in a later
/// release.
#[test]
fn unreleased_migrations_keep_the_previous_release_working() {
    for scope in Scope::ALL {
        let released: BTreeSet<&str> = RELEASED
            .iter()
            .filter(|released| released.scope == scope)
            .map(|released| released.name)
            .collect();
        let newest_released = scope
            .migrations()
            .iter()
            .filter(|migration| released.contains(migration.name()))
            .map(migrate::Migration::version)
            .max()
            .unwrap_or(migrate::SchemaVersion::NONE);

        for migration in scope.migrations() {
            if released.contains(migration.name()) {
                continue;
            }
            assert!(
                migration.min_compatible() <= newest_released,
                "{scope:?} migration {} is not released and sets min_compatible {}, above the released {}",
                migration.name(),
                migration.min_compatible(),
                newest_released
            );
        }
    }
}

/// Every `.sql` file under `migrations/` is registered in `SHARED`, `STORE` or `OUTBOX`, so none is
/// left out of the runner (and of the checks above) by mistake.
#[test]
fn every_migration_file_is_registered() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations");
    let registered: Vec<&str> = Scope::ALL
        .iter()
        .flat_map(|scope| scope.migrations())
        .map(migrate::Migration::sql)
        .collect();

    for dir in ["pges", "store"] {
        for entry in std::fs::read_dir(root.join(dir)).unwrap() {
            let path = entry.unwrap().path();
            let file = format!("{dir}/{}", path.file_name().unwrap().to_string_lossy());
            if UNREGISTERED.contains(&file.as_str()) {
                continue;
            }
            let sql = std::fs::read_to_string(&path).unwrap();

            assert!(
                registered.contains(&sql.as_str()),
                "migrations/{file} is not in migrate::SHARED, STORE or OUTBOX"
            );
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        let _ = write!(out, "{byte:02x}");
        out
    })
}
