//! New commit ids above a stream's last one, for an append whose generated id fell behind it.
//!
//! A UUIDv7 is, from the top: 48 bits of Unix milliseconds, 4 version bits, 12 bits `rand_a`, 2 variant bits
//! and 62 bits `rand_b` (RFC 9562). The 74 bits of `rand_a` and `rand_b` count as one number here.

use std::time::Duration;

use uuid::Uuid;

use pges_core::commit;

/// The upper bound of [`recent_last_commit`]: a new id at most this far in the past keeps a hot stream's
/// queued appends succeeding, and is well inside any clock skew a writer allows.
const RECENT_AT_MOST: Duration = Duration::from_secs(1);

/// The random step above the last id is 1 to 2^60: far below the 2^74 counter, so it rarely carries into
/// the next millisecond, and wide enough that two picks collide with negligible odds.
const STEP_BITS: u32 = 60;

/// The random bits at the bottom of a fresh UUIDv7 from [`commit::CommitId::generate`]; the bits above them
/// are a counter that two ids of one process in one millisecond share.
const RANDOM_BITS: u32 = 32;

const TIMESTAMP_SHIFT: u32 = 80;
const VERSION_SHIFT: u32 = 76;
const VERSION_7: u128 = 0x7;
const RAND_A_SHIFT: u32 = 64;
const RAND_A: u128 = 0xfff;
const RAND_B_BITS: u32 = 62;
const RAND_B: u128 = (1 << RAND_B_BITS) - 1;
/// The RFC 9562 variant, `0b10`, just above `rand_b`.
const VARIANT: u128 = 0b10;
const COUNTER_LIMIT: u128 = 1 << 74;
/// The last millisecond the 48-bit timestamp can name, in the year 10889.
const LAST_MILLIS: u128 = (1 << 48) - 1;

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

/// How far behind a fresh id a stream's last commit id may be for a retry to take the id just above it:
/// [`RECENT_AT_MOST`], or half the writer's `max_clock_skew` if that is smaller. The new id is then at most
/// that far in the past, well inside the skew the append statement checks.
pub(super) fn recent_last_commit(max_clock_skew: Duration) -> Duration {
    RECENT_AT_MOST.min(max_clock_skew / 2)
}

/// The UUIDv7 timestamp: milliseconds since the Unix epoch, in the top 48 bits.
fn unix_millis(id: Uuid) -> u128 {
    id.as_u128() >> TIMESTAMP_SHIFT
}

/// A UUIDv7 above `id` by a random step of 1 to 2^60, in `id`'s millisecond unless its 74 counter and random
/// bits overflow.
///
/// The step is random because two appends can pick an id above the same last id: one that chose its id under
/// a row lock its transaction then gave up (an `append_many` batch that starts over, a commit whose reply was
/// lost), or one that did not get the lock (`SKIP LOCKED`). The same id for both would make the second look
/// like a retry of the first, and it would be reported as deduplicated without being written.
fn random_commit_id_above(id: Uuid) -> commit::CommitId {
    // Two fresh ids give 64 random bits.
    let random = || commit::CommitId::generate().as_uuid().as_u128() & ((1 << RANDOM_BITS) - 1);
    let random = (random() << RANDOM_BITS) | random();
    let step = (random & ((1 << STEP_BITS) - 1)) + 1;

    commit_id_above_by(id, step)
}

/// The UUIDv7 `step` above `id`, counting its 74 bits after the version and variant as one number. On
/// overflow it moves to the next millisecond, `step` into it. In the last millisecond it stops at the highest
/// UUIDv7, which may not be above `id`: the store then refuses the append as out of order.
fn commit_id_above_by(id: Uuid, step: u128) -> commit::CommitId {
    let value = id.as_u128();
    let millis = value >> TIMESTAMP_SHIFT;
    let counter = (((value >> RAND_A_SHIFT) & RAND_A) << RAND_B_BITS) | (value & RAND_B);
    let (millis, counter) = match counter.checked_add(step) {
        Some(sum) if sum < COUNTER_LIMIT => (millis, sum),
        _ if millis < LAST_MILLIS => (millis + 1, step.min(COUNTER_LIMIT - 1)),
        _ => (LAST_MILLIS, COUNTER_LIMIT - 1),
    };
    let next = (millis << TIMESTAMP_SHIFT)
        | (VERSION_7 << VERSION_SHIFT)
        | ((counter >> RAND_B_BITS) << RAND_A_SHIFT)
        | (VARIANT << RAND_B_BITS)
        | (counter & RAND_B);

    commit::CommitId::from_uuid(Uuid::from_u128(next)).unwrap_or_else(commit::CommitId::generate)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use proptest::prelude::*;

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

    #[test]
    fn ids_above_stop_at_the_last_millisecond() {
        let highest = v7(LAST_MILLIS, COUNTER_LIMIT - 1);

        for (counter, step) in [
            (COUNTER_LIMIT - 1, 1),
            (COUNTER_LIMIT - 2, 1 << STEP_BITS),
            (0, 1),
        ] {
            let above = commit_id_above_by(v7(LAST_MILLIS, counter), step).as_uuid();

            assert!(above >= v7(LAST_MILLIS, counter), "{counter} {step}");
            assert_eq!(unix_millis(above), LAST_MILLIS);
            assert_eq!(above.get_version_num(), 7);
        }
        assert_eq!(commit_id_above_by(highest, 1).as_uuid(), highest);
    }

    #[test]
    fn recent_is_at_most_a_second_and_half_the_skew() {
        assert_eq!(recent_last_commit(Duration::from_secs(10)), RECENT_AT_MOST);
        assert_eq!(recent_last_commit(Duration::from_secs(2)), RECENT_AT_MOST);
        assert_eq!(
            recent_last_commit(Duration::from_millis(500)),
            Duration::from_millis(250)
        );
    }

    /// A UUIDv7 with this millisecond and these 74 counter bits.
    fn v7(millis: u128, counter: u128) -> Uuid {
        Uuid::from_u128(
            (millis << TIMESTAMP_SHIFT)
                | (VERSION_7 << VERSION_SHIFT)
                | ((counter >> RAND_B_BITS) << RAND_A_SHIFT)
                | (VARIANT << RAND_B_BITS)
                | (counter & RAND_B),
        )
    }

    /// Below the last millisecond UUIDv7 can name, so moving to the next one does not wrap.
    const MAX_MILLIS: u128 = LAST_MILLIS - 1;

    proptest! {
        /// An id `step` above another is above it, a valid commit id, and exactly `step` further in the
        /// millisecond and counter bits; on overflow it is in the next millisecond.
        #[test]
        fn ids_above_by_a_step_count_up(
            millis in 0..=MAX_MILLIS,
            counter in 0..COUNTER_LIMIT,
            step in 1_u128..=(1 << STEP_BITS),
        ) {
            let id = v7(millis, counter);
            let above = commit_id_above_by(id, step).as_uuid();

            prop_assert!(above > id);
            prop_assert_eq!(above.get_version_num(), 7);
            prop_assert_eq!(above.get_variant(), uuid::Variant::RFC4122);
            if counter + step < COUNTER_LIMIT {
                prop_assert_eq!(above, v7(millis, counter + step));
            } else {
                prop_assert_eq!(unix_millis(above), millis + 1);
            }
        }

        /// The new id is always above the last one, and never below a fresh id unless the last one is recent.
        #[test]
        fn new_ids_are_above_the_last(
            last_millis in 1_000..=MAX_MILLIS,
            counter in 0..COUNTER_LIMIT,
            fresh_offset in -5_000_i64..5_000,
            recent_ms in 1_u64..2_000,
        ) {
            let last = v7(last_millis, counter);
            let fresh_millis = (last_millis as i128 + i128::from(fresh_offset)).max(0) as u128;
            let fresh = commit::CommitId::from_uuid(v7(fresh_millis, 0)).unwrap();
            let recent = Duration::from_millis(recent_ms);

            let id = commit_id_above_at(last, recent, fresh);

            prop_assert!(id.as_uuid() > last);
            if last_millis + u128::from(recent_ms) < fresh_millis {
                prop_assert!(id >= fresh);
            } else {
                prop_assert!(unix_millis(id.as_uuid()) <= last_millis + 1);
            }
        }
    }
}
