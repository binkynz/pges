use std::time::Duration;

use uuid::Uuid;

use pges_core::commit;

use crate::store;

/// A new commit id for an append whose generated one was at or below the stream's last commit id `last`.
///
/// When `last` is less than `recent` older than a fresh id (or ahead of it), the new id is just above `last`,
/// in its millisecond. On a hot stream the appends queued for its row lock hold ids generated a moment ago,
/// mostly above `last`; a fresh id would jump past all of them, so each would fail its recheck and retry in
/// turn. Staying just above `last` lets them succeed. It also never moves commit ids further into the future
/// than a writer whose clock is ahead.
///
/// When `last` is older, the new id is fresh, so the stream's ids keep up with the clock.
pub(super) fn commit_id_above(last: Uuid, recent: Duration) -> commit::CommitId {
    commit_id_above_at(last, recent, commit::CommitId::generate())
}

/// [`commit_id_above`] with `fresh` as the id generated now.
fn commit_id_above_at(last: Uuid, recent: Duration, fresh: commit::CommitId) -> commit::CommitId {
    let above = random_commit_id_above(last);

    let recent =
        unix_millis(last).saturating_add(recent.as_millis()) >= unix_millis(fresh.as_uuid());
    if recent { above } else { fresh.max(above) }
}

/// How far behind a fresh id a stream's last commit id may be for a retry to take the id just above it: 1 s,
/// or half the writer's clock skew if that is smaller. The new id is then at most that far in the past, well
/// inside the skew the append statement checks.
pub(super) fn recent_last_commit(store: &store::Store) -> Duration {
    const AT_MOST: Duration = Duration::from_secs(1);

    AT_MOST.min(store::duration(store.inner.max_clock_skew) / 2)
}

/// The UUIDv7 timestamp: milliseconds since the Unix epoch, in the top 48 bits.
fn unix_millis(id: Uuid) -> u128 {
    id.as_u128() >> 80
}

/// A UUIDv7 above `id` by a random step of 1 to 2^60, in `id`'s millisecond unless its 74 counter and random
/// bits overflow.
///
/// The step is random because two appends can pick an id above the same last id: one that chose its id under
/// a row lock its transaction then gave up (an `append_many` batch that starts over, a commit whose reply was
/// lost), or one that did not get the lock (`SKIP LOCKED`). The same id for both would make the second look
/// like a retry of the first, and it would be reported as deduplicated without being written.
fn random_commit_id_above(id: Uuid) -> commit::CommitId {
    const STEP_BITS: u32 = 60;
    const RANDOM_BITS: u32 = 32;

    // Only the low 32 bits of a fresh UUIDv7 are random: the 42 above them are a counter, which two ids
    // of one process in one millisecond share but for its last bits. Two ids give 64 random bits.
    let random = || commit::CommitId::generate().as_uuid().as_u128() & ((1 << RANDOM_BITS) - 1);
    let random = (random() << RANDOM_BITS) | random();
    let step = (random & ((1 << STEP_BITS) - 1)) + 1;

    commit_id_above_by(id, step)
}

/// The UUIDv7 `step` above `id`, counting its 74 bits after the version and variant as one number. On
/// overflow it moves to the next millisecond, `step` into it.
fn commit_id_above_by(id: Uuid, step: u128) -> commit::CommitId {
    const RAND_B_BITS: u32 = 62;
    const RAND_B: u128 = (1 << RAND_B_BITS) - 1;
    const COUNTER_LIMIT: u128 = 1 << 74;

    let value = id.as_u128();
    let millis = value >> 80;
    let counter = (((value >> 64) & 0xfff) << RAND_B_BITS) | (value & RAND_B);
    let (millis, counter) = match counter.checked_add(step) {
        Some(sum) if sum < COUNTER_LIMIT => (millis, sum),
        _ => (millis + 1, step.min(COUNTER_LIMIT - 1)),
    };
    let next = (millis << 80)
        | (0x7 << 76)
        | ((counter >> RAND_B_BITS) << 64)
        | (0b10 << RAND_B_BITS)
        | (counter & RAND_B);

    commit::CommitId::from_uuid(Uuid::from_u128(next)).unwrap_or_else(commit::CommitId::generate)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    /// A new id is just above a recent or future last id, and fresh when the last id is older than `recent`.
    #[test]
    fn new_commit_ids_are_just_above_a_recent_last_one_or_fresh() {
        // The clock's millisecond, with rand_b at 2^61: a step of at most 2^60 then never carries into rand_a,
        // so the step is the plain difference of the ids. (A generated rand_b carries for about one step in
        // eight, which adds the two variant bits to the difference.)
        let now_ms = unix_millis(commit::CommitId::generate().as_uuid());
        let fresh = commit::CommitId::from_uuid(Uuid::from_u128(
            (now_ms << 80) | 0x7800_a000_0000_0000_0000,
        ))
        .unwrap();
        let now = fresh.as_uuid().as_u128();
        let at = |offset_ms: i128| Uuid::from_u128((now as i128 + (offset_ms << 80)) as u128);
        let second = Duration::from_secs(1);

        let old = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0000);
        for last in [old, at(-1_001), at(-1_500)] {
            assert_eq!(commit_id_above_at(last, second, fresh), fresh);
        }

        for last in [at(-1_000), at(-500), at(-10), at(0), at(10_000)] {
            let above = commit_id_above_at(last, second, fresh).as_uuid();
            assert!(above > last);
            assert!(above.as_u128() - last.as_u128() <= 1 << 60);
        }

        let narrow = commit_id_above_at(at(-100), Duration::from_millis(50), fresh);
        assert_eq!(narrow, fresh);

        // With the clock: an old last id gets an id generated now.
        let generated = commit_id_above(old, second);
        assert!(unix_millis(generated.as_uuid()) >= now_ms);
    }

    /// Two ids picked above the same last id differ.
    #[test]
    fn ids_picked_above_the_same_id_differ() {
        let last = Uuid::now_v7();
        let picked: HashSet<Uuid> = (0..1000)
            .map(|_| random_commit_id_above(last).as_uuid())
            .collect();

        assert_eq!(picked.len(), 1000);
        assert!(
            picked
                .iter()
                .all(|id| *id > last && id.get_version_num() == 7)
        );
    }

    #[test]
    fn ids_above_carry_into_rand_a_and_the_timestamp() {
        let id = Uuid::now_v7();
        assert_eq!(
            commit_id_above_by(id, 1).as_uuid().as_u128(),
            id.as_u128() + 1
        );

        let rand_b_full = Uuid::from_u128(0x0190_0000_0000_7000_bfff_ffff_ffff_ffff);
        assert_eq!(
            commit_id_above_by(rand_b_full, 1).as_uuid(),
            Uuid::from_u128(0x0190_0000_0000_7001_8000_0000_0000_0000)
        );

        let all_full = Uuid::from_u128(0x0190_0000_0000_7fff_bfff_ffff_ffff_ffff);
        let next = commit_id_above_by(all_full, 3).as_uuid();
        assert_eq!(
            next,
            Uuid::from_u128(0x0190_0000_0001_7000_8000_0000_0000_0003)
        );
        assert_eq!(next.get_version_num(), 7);
    }
}
