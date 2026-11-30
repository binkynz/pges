//! The `testing` seams: a batch and its events built without a database.

#![cfg(feature = "testing")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::Bytes;

use pges_core::{category, commit, event, metadata, position, stream, version};
use pges_subscribe::batch::{Batch, RawEvent, RawRecorded};

const ORDERS: category::CategoryName = match category::CategoryName::new("orders") {
    Ok(name) => name,
    Err(_) => panic!("valid category"),
};

fn raw(position: u64, version: u64, type_name: &str, data: &'static [u8]) -> RawEvent {
    RawEvent::for_tests(
        position::Position::new(position).unwrap(),
        stream::StreamId::new_v7(),
        ORDERS,
        category::CategoryId::new(7),
        version::Version::new(version).unwrap(),
        commit::CommitId::generate(),
        metadata::Metadata::default(),
        type_name,
        event::SchemaVersion::new(1).unwrap(),
        Bytes::from_static(data),
    )
}

#[test]
fn for_tests_batch_keeps_order_and_on_unknown() {
    let first = raw(3, 1, "Opened", b"a");
    let second = raw(9, 2, "Closed", b"b");
    assert_eq!(first.recorded_at, first.commit_id.recorded_at());

    let batch = Batch::for_tests(
        vec![RawRecorded::Event(first), RawRecorded::Event(second)],
        event::OnUnknown::Skip,
    );

    let positions: Vec<u64> = batch.iter().map(|r| r.position().get()).collect();
    assert_eq!(positions, [3, 9]);
    assert_eq!(batch.last_position().get(), 9);
    assert_eq!(batch.on_unknown(), event::OnUnknown::Skip);
    assert_eq!(batch.len(), 2);

    let RawRecorded::Event(last) = batch.iter().last().unwrap() else {
        panic!("an event");
    };
    assert_eq!(&*last.type_name, "Closed");
    assert_eq!(last.data, Bytes::from_static(b"b"));
}
