//! SQL templates and statement registries. This module supports the pges crates and is not a stable API: it
//! can change in any release.
//!
//! Each pges crate keeps its SQL in `.sql` files under its `sql/` directory, declares every statement in one
//! registry ([`template::Statement`] constants), and renders them with [`template::Values`] once per store.
//! [`statement`] is this crate's registry. A query's parameters and columns have Rust types ([`typed`]), so a
//! call site that binds or reads the wrong type does not compile.

pub mod statement;
pub mod template;
pub mod typed;

use uuid::Uuid;

use pges_core::{category, store as core_store};

use crate::{route, sql::typed::Query as _, store};

/// The validated name of an opened store, for rendering another crate's statements.
pub fn store_name(store: &store::Store) -> &core_store::StoreName {
    &store.inner.name
}

/// The statements a store runs on its hot paths, rendered once when it is opened.
pub(crate) struct StoreSql {
    pub(crate) append: AppendSql,
    pub(crate) stream_head: typed::Rendered<statement::stream_head::Query>,
    pub(crate) snapshot: SnapshotSql,
    pub(crate) catalog: CatalogSql,
    pub(crate) delete: DeleteSql,
}

/// The statements of an append: the append itself, and the stream locks and checks around it.
pub(crate) struct AppendSql {
    single: Append,
    pub(crate) many: typed::Rendered<statement::append_many::Query>,
    pub(crate) plan_mode: typed::Rendered<statement::plan_mode::Query>,
    pub(crate) classify: typed::Rendered<statement::classify::Query>,
    /// Finds a stored commit by id, for a command handled again.
    pub(crate) stored_commit: typed::Rendered<statement::stored_commit::Query>,
    pub(crate) lock_stream: typed::Rendered<statement::lock_stream::Query>,
    pub(crate) try_lock_stream: typed::Rendered<statement::lock_stream::Query>,
}

/// The statements that read and write a stream's snapshot.
pub(crate) struct SnapshotSql {
    pub(crate) read: typed::Rendered<statement::snapshot_read::Query>,
    /// The snapshot write inside an append.
    pub(crate) upsert: typed::Rendered<statement::snapshot_upsert::Query>,
    save: SnapshotSave,
}

/// The statements that register and look up categories and their event types.
pub(crate) struct CatalogSql {
    pub(crate) register_types: typed::Rendered<statement::register_types::Query>,
    pub(crate) select_types: typed::Rendered<statement::select_types::Query>,
    pub(crate) category_types: typed::Rendered<statement::category_types::Query>,
    pub(crate) all_types: typed::Rendered<statement::all_types::Query>,
    pub(crate) categories: typed::Rendered<statement::categories::Query>,
}

/// The statements of `delete_stream`.
pub(crate) struct DeleteSql {
    pub(crate) isolation: typed::Rendered<statement::transaction_isolation::Query>,
    pub(crate) mark_deleted: typed::Rendered<statement::mark_deleted::Query>,
    pub(crate) commits: typed::Rendered<statement::delete_commits::Query>,
    pub(crate) snapshot: typed::Rendered<statement::delete_snapshot::Query>,
}

impl StoreSql {
    /// The statements of `store`. With `leaves`, a single append names its stream's partition of `streams`
    /// (`route`), one prepared statement per partition, when they fit in `cache_capacity` (the pool's
    /// statement cache per connection) with [`STATEMENT_CACHE_RESERVE`] to spare. Otherwise it goes through
    /// `streams` itself, one prepared statement: more partition statements than the cache holds would evict
    /// each other and every other statement.
    pub(crate) fn new(
        store: &core_store::StoreName,
        outbox: store::Outbox,
        leaves: Option<route::Leaves>,
        cache_capacity: usize,
    ) -> Self {
        let values = template::Values::new().store(store);
        let append_many = match outbox {
            store::Outbox::Disabled => statement::append_many::Query::render(&values),
            store::Outbox::Enabled => {
                typed::Rendered::variant::<statement::append_many_outbox::Query>(&values)
            }
        };
        let snapshot_save = match &leaves {
            Some(leaves) => SnapshotSave::Routed {
                saves: leaves
                    .names()
                    .iter()
                    .map(|leaf| render_snapshot_save(&values.clone().stream_table(Some(leaf))))
                    .collect(),
                leaves: leaves.clone(),
            },
            None => SnapshotSave::Parent(render_snapshot_save(&values.clone().stream_table(None))),
        };
        let append = match leaves.filter(|leaves| fits(leaves, cache_capacity)) {
            Some(leaves) => Append::Routed {
                appends: leaves
                    .names()
                    .iter()
                    .map(|leaf| render_append(&values.clone().stream_table(Some(leaf)), outbox))
                    .collect(),
                leaves,
            },
            None => Append::Parent(render_append(&values.clone().stream_table(None), outbox)),
        };

        Self {
            append: AppendSql {
                single: append,
                many: append_many,
                plan_mode: statement::plan_mode::Query::fixed(),
                classify: statement::classify::Query::render(&values),
                stored_commit: statement::stored_commit::Query::render(&values),
                lock_stream: statement::lock_stream::Query::render(&values),
                try_lock_stream: typed::Rendered::variant::<statement::try_lock_stream::Query>(
                    &values,
                ),
            },
            stream_head: statement::stream_head::Query::render(&values),
            snapshot: SnapshotSql {
                read: statement::snapshot_read::Query::render(&values),
                upsert: statement::snapshot_upsert::Query::render(&values),
                save: snapshot_save,
            },
            catalog: CatalogSql {
                register_types: statement::register_types::Query::render(&values),
                select_types: statement::select_types::Query::render(&values),
                category_types: statement::category_types::Query::render(&values),
                all_types: statement::all_types::Query::render(&values),
                categories: statement::categories::Query::render(&values),
            },
            delete: DeleteSql {
                isolation: statement::transaction_isolation::Query::fixed(),
                mark_deleted: statement::mark_deleted::Query::render(&values),
                commits: statement::delete_commits::Query::render(&values),
                snapshot: statement::delete_snapshot::Query::render(&values),
            },
        }
    }
}

impl AppendSql {
    /// The single append for `stream_id`: the one naming its partition when the store routes appends.
    pub(crate) fn single(&self, stream_id: Uuid) -> &typed::Rendered<statement::append::Query> {
        match &self.single {
            Append::Parent(append) => append,
            Append::Routed { leaves, appends } => &appends[leaves.index(stream_id)],
        }
    }
}

impl SnapshotSql {
    /// The snapshot save outside an append for `stream_id`, which checks that the stream was not deleted: the
    /// one naming its partition of `streams` when the store knows its partitions, whether or not appends are
    /// routed. Run it unprepared: one statement per partition would crowd the statement cache.
    pub(crate) fn save(
        &self,
        stream_id: Uuid,
    ) -> &typed::Rendered<statement::snapshot_upsert::Query> {
        match &self.save {
            SnapshotSave::Parent(save) => save,
            SnapshotSave::Routed { leaves, saves } => &saves[leaves.index(stream_id)],
        }
    }
}

/// Whether one prepared append per partition of `leaves` fits a statement cache of `capacity` per
/// connection, with [`STATEMENT_CACHE_RESERVE`] to spare.
fn fits(leaves: &route::Leaves, capacity: usize) -> bool {
    leaves.names().len() + STATEMENT_CACHE_RESERVE <= capacity
}

/// Statement cache entries per connection left to the other statements when the per-partition appends are
/// kept prepared: the store's own (about 20, one stream read per category) and the application's. sqlx's
/// default capacity of 100 keeps the default 64 partitions prepared.
pub(crate) const STATEMENT_CACHE_RESERVE: usize = 36;

/// Lists the hash partitions of a store's `streams`, for [`route::Leaves::from_catalog`].
pub(crate) fn stream_leaves(
    store: &core_store::StoreName,
) -> typed::Rendered<statement::stream_leaves::Query> {
    statement::stream_leaves::Query::render(&template::Values::new().store(store))
}

/// Reads one stream's commits from its category's partition, one page at a time. Rendered once per category
/// a store learns about.
pub(crate) fn read_stream(
    store: &core_store::StoreName,
    category: category::CategoryName,
) -> typed::Rendered<statement::read_stream::Query> {
    statement::read_stream::Query::render(&template::Values::new().store(store).category(category))
}

/// The administration statements that name only the store, rendered once per store. Statements that name a
/// leaf or a log partition are rendered when that partition is handled.
#[derive(Debug)]
pub(crate) struct AdminSql {
    pub(crate) categories: CategorySql,
    pub(crate) retention: RetentionSql,
    pub(crate) last_position: typed::Rendered<statement::last_position::Query>,
    pub(crate) leaf_headroom: typed::Rendered<statement::leaf_headroom::Query>,
}

/// The statements that create categories and move them between buckets.
#[derive(Debug)]
pub(crate) struct CategorySql {
    pub(crate) insert_category: typed::Rendered<statement::insert_category::Query>,
    pub(crate) select_category: typed::Rendered<statement::select_category::Query>,
    pub(crate) set_bucket: typed::Rendered<statement::set_bucket::Query>,
    pub(crate) category_buckets: typed::Rendered<statement::category_buckets::Query>,
}

/// The statements that set a category's retention and drop what it no longer keeps.
#[derive(Debug)]
pub(crate) struct RetentionSql {
    pub(crate) set_category_retention: typed::Rendered<statement::set_category_retention::Query>,
    pub(crate) retention_categories: typed::Rendered<statement::retention_categories::Query>,
    pub(crate) resequenced: typed::Rendered<statement::resequenced::Query>,
    pub(crate) scan_stop: typed::Rendered<statement::scan_stop::Query>,
    pub(crate) raise_horizon: typed::Rendered<statement::raise_horizon::Query>,
    pub(crate) forget_deleted: typed::Rendered<statement::forget_deleted::Query>,
    pub(crate) horizon: typed::Rendered<statement::horizon::Query>,
    pub(crate) raise_scan_from: typed::Rendered<statement::raise_scan_from::Query>,
    pub(crate) prune_category: typed::Rendered<statement::prune_category::Query>,
}

impl AdminSql {
    pub(crate) fn new(store: &core_store::StoreName) -> Self {
        let values = template::Values::new().store(store);

        Self {
            categories: CategorySql {
                insert_category: statement::insert_category::Query::render(&values),
                select_category: statement::select_category::Query::render(&values),
                set_bucket: statement::set_bucket::Query::render(&values),
                category_buckets: statement::category_buckets::Query::render(&values),
            },
            retention: RetentionSql {
                set_category_retention: statement::set_category_retention::Query::render(&values),
                retention_categories: statement::retention_categories::Query::render(&values),
                resequenced: statement::resequenced::Query::render(&values),
                scan_stop: statement::scan_stop::Query::render(&values),
                raise_horizon: statement::raise_horizon::Query::render(&values),
                forget_deleted: statement::forget_deleted::Query::render(&values),
                horizon: statement::horizon::Query::render(&values),
                raise_scan_from: statement::raise_scan_from::Query::render(&values),
                prune_category: statement::prune_category::Query::render(&values),
            },
            last_position: statement::last_position::Query::render(&values),
            leaf_headroom: statement::leaf_headroom::Query::render(&values),
        }
    }
}

/// How a store's single appends reach `streams`.
enum Append {
    /// Through the partitioned table. The plan cache decides whether a plan prunes it to one partition: a
    /// generic plan locks every partition.
    Parent(typed::Rendered<statement::append::Query>),
    /// To the partition holding the stream: one statement per partition, by remainder.
    Routed {
        leaves: route::Leaves,
        appends: Vec<typed::Rendered<statement::append::Query>>,
    },
}

fn render_append(
    values: &template::Values,
    outbox: store::Outbox,
) -> typed::Rendered<statement::append::Query> {
    match outbox {
        store::Outbox::Disabled => statement::append::Query::render(values),
        store::Outbox::Enabled => {
            typed::Rendered::variant::<statement::append_outbox::Query>(values)
        }
    }
}

/// Which table a snapshot save outside an append locks the stream's row in.
enum SnapshotSave {
    /// `streams` itself: an unprepared save is planned for its stream, unless `plan_cache_mode` forces a
    /// generic plan, which locks every partition.
    Parent(typed::Rendered<statement::snapshot_upsert::Query>),
    /// The partition holding the stream: one statement per partition, by remainder.
    Routed {
        leaves: route::Leaves,
        saves: Vec<typed::Rendered<statement::snapshot_upsert::Query>>,
    },
}

fn render_snapshot_save(
    values: &template::Values,
) -> typed::Rendered<statement::snapshot_upsert::Query> {
    typed::Rendered::variant::<statement::snapshot_save::Query>(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ident;

    /// The table the append of a store with `partitions` updates, when its pool's connections cache
    /// `capacity` statements.
    fn append_target(partitions: u16, capacity: usize) -> String {
        let probes = route::probes();
        let rows: Vec<statement::stream_leaves::Row> = (0..partitions)
            .map(|remainder| statement::stream_leaves::Row {
                leaf: ident::hash_partition("streams", remainder, partitions),
                modulus: Some(i32::from(partitions)),
                remainder: Some(i32::from(remainder)),
                probes: Some(
                    (1..)
                        .zip(&probes)
                        .filter(|(_, probe)| route::remainder(**probe, partitions) == remainder)
                        .map(|(position, _)| position)
                        .collect(),
                ),
            })
            .collect();
        let leaves = route::Leaves::from_catalog(&rows, &probes);
        assert!(leaves.is_some());
        let sql = StoreSql::new(
            &pges_core::store_name!("es"),
            store::Outbox::Disabled,
            leaves,
            capacity,
        );
        let append = sql.append.single(probes[0]).as_str();
        let start = append.find("UPDATE es.").expect("an update of streams") + "UPDATE es.".len();

        append[start..]
            .split_whitespace()
            .next()
            .unwrap()
            .to_owned()
    }

    #[test]
    fn appends_name_partitions_only_while_their_statements_fit_the_statement_cache() {
        let partition_64 =
            ident::hash_partition("streams", route::remainder(route::probes()[0], 64), 64);
        let partition_256 =
            ident::hash_partition("streams", route::remainder(route::probes()[0], 256), 256);

        assert_eq!(append_target(64, 100), partition_64);
        assert_eq!(append_target(64, 99), "streams");
        assert_eq!(append_target(64, 0), "streams");
        assert_eq!(append_target(256, 100), "streams");
        assert_eq!(append_target(256, 291), "streams");
        assert_eq!(append_target(256, 292), partition_256);
    }

    #[test]
    fn without_partitions_the_append_goes_through_streams() {
        let sql = StoreSql::new(
            &pges_core::store_name!("es"),
            store::Outbox::Enabled,
            None,
            100,
        );
        let append = sql.append.single(uuid::Uuid::nil());

        assert!(append.as_str().contains("UPDATE es.streams s"));
        assert!(append.as_str().contains("INSERT INTO es.pending"));
    }
}
