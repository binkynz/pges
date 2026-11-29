//! Decoding of `pgoutput` messages into the transactions that inserted commits. Synchronous: the caller
//! reads the stream and the stores.

use uuid::Uuid;

use pges_core::{category, commit, lsn, store};
use pges_replication::pgoutput;

use crate::{log, logical, source};

use super::route;

/// Turns the messages of one stream into whole transactions with the commits they inserted.
#[derive(Debug, Default)]
pub(super) struct Decoder {
    relations: pgoutput::Relations,
    routes: route::Routes,
    open: Option<Transaction>,
}

/// What one message completed.
#[derive(Debug)]
pub(super) enum Decoded {
    Nothing,
    /// A transaction ended. It may hold no commit.
    Committed(Transaction),
    /// The insert names a schema missing from the routes: read the stores again, then decode `message`
    /// again. A schema that is still not a store is then skipped ([`route::Routes::skip_unknown`]).
    NeedsRoutes {
        message: pgoutput::Message,
        schema: String,
    },
}

/// One transaction with the commits it inserted, in insert order.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Transaction {
    pub(super) xid: pgoutput::TransactionId,
    pub(super) commits: Vec<source::CommitRef>,
    /// The end LSN of its commit record; zero until its commit arrived.
    pub(super) end: lsn::Lsn,
}

impl Decoder {
    pub(super) fn routes(&self) -> &route::Routes {
        &self.routes
    }

    pub(super) fn routes_mut(&mut self) -> &mut route::Routes {
        &mut self.routes
    }

    /// Whether a transaction began and has not committed yet.
    pub(super) fn in_transaction(&self) -> bool {
        self.open.is_some()
    }

    /// Forgets the relations and the open transaction of the previous stream. The routes are kept.
    pub(super) fn reset(&mut self) {
        self.relations = pgoutput::Relations::new();
        self.open = None;
    }

    /// Takes in the next message of the stream. Fails with a transient error when the stream breaks the
    /// protocol's order, and with [`source::SourceError::Invalid`] for an insert into a store's `commits`
    /// that does not describe a commit.
    pub(super) fn decode(
        &mut self,
        message: pgoutput::Message,
    ) -> Result<Decoded, source::SourceError> {
        match message {
            pgoutput::Message::Begin(begin) => {
                self.open = Some(Transaction {
                    xid: begin.xid,
                    commits: Vec::new(),
                    end: lsn::Lsn::ZERO,
                });
            }
            pgoutput::Message::Relation(relation) => self.relations.insert(relation),
            pgoutput::Message::Insert(ref insert) => {
                let Some(relation) = self.relations.get(insert.relation) else {
                    return Err(logical::transient_message(
                        "an insert arrived before its relation message",
                    ));
                };
                if relation.name != logical::COMMITS {
                    return Ok(Decoded::Nothing);
                }
                let store = match self.routes.get(&relation.namespace) {
                    Some(route::Route::Store(store)) => store,
                    Some(route::Route::Skipped) => return Ok(Decoded::Nothing),
                    None => {
                        let schema = relation.namespace.clone();
                        return Ok(Decoded::NeedsRoutes { message, schema });
                    }
                };
                let commit = commit_ref(store, relation, &insert.new)?;
                let Some(open) = &mut self.open else {
                    return Err(logical::transient_message(
                        "an insert arrived outside a transaction",
                    ));
                };
                open.commits.push(commit);
            }
            pgoutput::Message::Commit(commit) => {
                let Some(mut transaction) = self.open.take() else {
                    return Err(logical::transient_message(
                        "a commit arrived without its begin",
                    ));
                };

                transaction.end = commit.end_lsn;
                return Ok(Decoded::Committed(transaction));
            }
            _ => {}
        }

        Ok(Decoded::Nothing)
    }
}

/// The commit an insert into a store's `commits` describes. Columns are looked up by name: the publication's
/// column list decides their order.
fn commit_ref(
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
