-- Whether the primary reports the replica of replica::Pair::start_synchronous as its synchronous standby.
SELECT EXISTS (
  SELECT FROM pg_stat_replication WHERE application_name = 'pges_standby' AND sync_state = 'sync'
)
