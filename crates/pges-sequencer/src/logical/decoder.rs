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
                    xid: begin.xid(),
                    commits: Vec::new(),
                    end: lsn::Lsn::ZERO,
                });
            }
            pgoutput::Message::Relation(relation) => self.relations.insert(relation),
            pgoutput::Message::Insert(ref insert) => {
                let Some(relation) = self.relations.get(insert.relation()) else {
                    return Err(logical::transient_message(
                        "an insert arrived before its relation message",
                    ));
                };
                if relation.name() != logical::COMMITS {
                    return Ok(Decoded::Nothing);
                }
                let store = match self.routes.get(relation.namespace()) {
                    Some(route::Route::Store(store)) => store,
                    Some(route::Route::Skipped) => return Ok(Decoded::Nothing),
                    None => {
                        let schema = relation.namespace().to_owned();
                        return Ok(Decoded::NeedsRoutes { message, schema });
                    }
                };
                let commit = commit_ref(store, relation, insert.new_row())?;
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

                transaction.end = commit.end_lsn();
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
            .columns()
            .iter()
            .position(|column| column.name() == name)
            .and_then(|index| row.text(index))
            .ok_or_else(|| {
                source::SourceError::Invalid(format!(
                    "{}.{} has no text column {name}",
                    relation.namespace(),
                    relation.name()
                ))
            })
    };
    let invalid = |name: &str, text: &str| {
        source::SourceError::Invalid(format!(
            "{}.{}: invalid {name} {text:?}",
            relation.namespace(),
            relation.name()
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

#[cfg(test)]
mod tests {
    use bytes::{BufMut, BytesMut};

    use crate::sql::statement;

    use super::*;

    const RELATION: u32 = 16_400;
    const COMMIT_ID: &str = "01900000-0000-7000-8000-000000000001";

    fn decoded(build: impl FnOnce(&mut BytesMut)) -> pgoutput::Message {
        let mut buf = BytesMut::new();
        build(&mut buf);
        pgoutput::Message::decode(buf.freeze()).unwrap()
    }

    fn cstr(buf: &mut BytesMut, text: &str) {
        buf.put_slice(text.as_bytes());
        buf.put_u8(0);
    }

    fn begin(xid: u32) -> pgoutput::Message {
        decoded(|buf| {
            buf.put_u8(b'B');
            buf.put_u64(0);
            buf.put_i64(0);
            buf.put_u32(xid);
        })
    }

    fn commit(end: u64) -> pgoutput::Message {
        decoded(|buf| {
            buf.put_u8(b'C');
            buf.put_u8(0);
            buf.put_u64(end - 1);
            buf.put_u64(end);
            buf.put_i64(0);
        })
    }

    fn relation(id: u32, schema: &str, table: &str, columns: &[&str]) -> pgoutput::Message {
        decoded(|buf| {
            buf.put_u8(b'R');
            buf.put_u32(id);
            cstr(buf, schema);
            cstr(buf, table);
            buf.put_u8(b'd');
            buf.put_i16(i16::try_from(columns.len()).unwrap());
            for column in columns {
                buf.put_u8(0);
                cstr(buf, column);
                buf.put_u32(25);
                buf.put_i32(-1);
            }
        })
    }

    fn insert(id: u32, values: &[&str]) -> pgoutput::Message {
        decoded(|buf| {
            buf.put_u8(b'I');
            buf.put_u32(id);
            buf.put_u8(b'N');
            buf.put_i16(i16::try_from(values.len()).unwrap());
            for value in values {
                buf.put_u8(b't');
                buf.put_u32(u32::try_from(value.len()).unwrap());
                buf.put_slice(value.as_bytes());
            }
        })
    }

    fn commits_relation(schema: &str) -> pgoutput::Message {
        relation(
            RELATION,
            schema,
            "commits",
            &["commit_id", "category_id", "event_count"],
        )
    }

    fn decoder_for(stores: &[(i32, &str, bool)]) -> Decoder {
        let rows = stores
            .iter()
            .map(|(id, schema, outbox)| statement::logical_stores::Row {
                store_id: *id,
                schema_name: (*schema).to_owned(),
                outbox: *outbox,
            })
            .collect();
        let mut decoder = Decoder::default();
        *decoder.routes_mut() = route::Routes::default().merged(rows).unwrap();
        decoder
    }

    fn nothing(decoded: Result<Decoded, source::SourceError>) {
        assert!(matches!(decoded, Ok(Decoded::Nothing)), "{decoded:?}");
    }

    fn committed(decoded: Result<Decoded, source::SourceError>) -> Transaction {
        match decoded {
            Ok(Decoded::Committed(transaction)) => transaction,
            other => panic!("expected a committed transaction, got {other:?}"),
        }
    }

    fn transient(decoded: Result<Decoded, source::SourceError>) {
        assert!(
            matches!(decoded, Err(source::SourceError::Transient(_))),
            "{decoded:?}"
        );
    }

    fn expected_commit(store: i32, category: i32, events: u16) -> source::CommitRef {
        source::CommitRef::new(
            store::StoreId::new(store),
            commit::CommitId::from_uuid(Uuid::parse_str(COMMIT_ID).unwrap()).unwrap(),
            category::CategoryId::new(category),
            commit::EventCount::new(events).unwrap(),
        )
    }

    #[test]
    fn a_transaction_carries_its_commits_and_end() {
        let mut decoder = decoder_for(&[(1, "orders", false)]);

        nothing(decoder.decode(begin(7)));
        assert!(decoder.in_transaction());
        nothing(decoder.decode(commits_relation("orders")));
        nothing(decoder.decode(insert(RELATION, &[COMMIT_ID, "3", "2"])));
        let transaction = committed(decoder.decode(commit(0x500)));

        assert!(!decoder.in_transaction());
        assert_eq!(
            transaction,
            Transaction {
                xid: pgoutput::TransactionId::new(7),
                commits: vec![expected_commit(1, 3, 2)],
                end: lsn::Lsn::new(0x500),
            }
        );
    }

    #[test]
    fn columns_are_found_by_name() {
        let mut decoder = decoder_for(&[(1, "orders", false)]);

        nothing(decoder.decode(begin(7)));
        nothing(decoder.decode(relation(
            RELATION,
            "orders",
            "commits",
            &["event_count", "stream_id", "category_id", "commit_id"],
        )));
        nothing(decoder.decode(insert(RELATION, &["4", "x", "9", COMMIT_ID])));

        assert_eq!(
            committed(decoder.decode(commit(0x500))).commits,
            vec![expected_commit(1, 9, 4)]
        );
    }

    #[test]
    fn other_tables_and_skipped_schemas_add_nothing() {
        let mut decoder = decoder_for(&[(1, "orders", false), (2, "mail", true)]);

        nothing(decoder.decode(begin(7)));
        nothing(decoder.decode(relation(RELATION, "orders", "streams", &["commit_id"])));
        nothing(decoder.decode(insert(RELATION, &[COMMIT_ID])));
        nothing(decoder.decode(commits_relation("mail")));
        nothing(decoder.decode(insert(RELATION, &[COMMIT_ID, "3", "2"])));

        assert!(committed(decoder.decode(commit(0x500))).commits.is_empty());
    }

    #[test]
    fn an_unknown_schema_needs_the_routes_and_is_then_skipped() {
        let mut decoder = decoder_for(&[]);
        nothing(decoder.decode(begin(7)));
        nothing(decoder.decode(commits_relation("later")));

        let Ok(Decoded::NeedsRoutes { message, schema }) =
            decoder.decode(insert(RELATION, &[COMMIT_ID, "3", "2"]))
        else {
            panic!("an unknown schema needs the routes");
        };
        assert_eq!(schema, "later");

        decoder.routes_mut().skip_unknown(schema);
        nothing(decoder.decode(message));
        assert!(committed(decoder.decode(commit(0x500))).commits.is_empty());
    }

    #[test]
    fn messages_out_of_protocol_order_are_transient_errors() {
        let mut decoder = decoder_for(&[(1, "orders", false)]);
        transient(decoder.decode(insert(RELATION, &[COMMIT_ID, "3", "2"])));
        transient(decoder.decode(commit(0x500)));

        nothing(decoder.decode(commits_relation("orders")));
        transient(decoder.decode(insert(RELATION, &[COMMIT_ID, "3", "2"])));
    }

    #[test]
    fn a_reset_forgets_relations_and_the_open_transaction() {
        let mut decoder = decoder_for(&[(1, "orders", false)]);
        nothing(decoder.decode(commits_relation("orders")));
        nothing(decoder.decode(begin(7)));

        decoder.reset();
        assert!(!decoder.in_transaction());
        nothing(decoder.decode(begin(8)));
        transient(decoder.decode(insert(RELATION, &[COMMIT_ID, "3", "2"])));
    }

    #[test]
    fn an_invalid_commit_row_is_invalid() {
        for values in [
            ["not a uuid", "3", "2"],
            ["01900000-0000-4000-8000-000000000001", "3", "2"],
            [COMMIT_ID, "three", "2"],
            [COMMIT_ID, "3", "0"],
        ] {
            let mut decoder = decoder_for(&[(1, "orders", false)]);
            nothing(decoder.decode(begin(7)));
            nothing(decoder.decode(commits_relation("orders")));

            assert!(
                matches!(
                    decoder.decode(insert(RELATION, &values)),
                    Err(source::SourceError::Invalid(_))
                ),
                "{values:?}"
            );
        }

        let mut decoder = decoder_for(&[(1, "orders", false)]);
        nothing(decoder.decode(begin(7)));
        nothing(decoder.decode(relation(
            RELATION,
            "orders",
            "commits",
            &["commit_id", "category_id"],
        )));
        assert!(matches!(
            decoder.decode(insert(RELATION, &[COMMIT_ID, "3"])),
            Err(source::SourceError::Invalid(_))
        ));
    }
}
