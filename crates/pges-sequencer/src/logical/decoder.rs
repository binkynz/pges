//! Decoding of `pgoutput` messages into the transactions that inserted commits.

use uuid::Uuid;

use pges_core::{category, commit, store};
use pges_replication::pgoutput;

use crate::{log, source};

/// The commit an insert into a store's `commits` describes. Columns are looked up by name: the publication's
/// column list decides their order.
pub(super) fn commit_ref(
    store: store::StoreId,
    relation: &pgoutput::Relation,
    row: &pgoutput::Tuple,
) -> Result<source::CommitRef, source::SourceError> {
    let column = |name: &str| {
        relation
            .columns
            .iter()
            .position(|column| column.name == name)
            .and_then(|index| row.text(index))
            .ok_or_else(|| {
                source::SourceError::Invalid(format!(
                    "{}.{} has no text column {name}",
                    relation.namespace, relation.name
                ))
            })
    };
    let invalid = |name: &str, text: &str| {
        source::SourceError::Invalid(format!(
            "{}.{}: invalid {name} {text:?}",
            relation.namespace, relation.name
        ))
    };

    let text = column("commit_id")?;
    let commit_id = Uuid::parse_str(text)
        .ok()
        .and_then(commit::CommitId::from_uuid)
        .ok_or_else(|| invalid("commit_id", text))?;
    let text = column("category_id")?;
    let category = text
        .parse::<i32>()
        .map_err(|_| invalid("category_id", text))?;
    let text = column("event_count")?;
    let event_count = text
        .parse::<i16>()
        .ok()
        .and_then(log::event_count_from_sql)
        .ok_or_else(|| invalid("event_count", text))?;

    Ok(source::CommitRef::new(
        store,
        commit_id,
        category::CategoryId::new(category),
        event_count,
    ))
}
