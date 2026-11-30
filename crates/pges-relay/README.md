# pges-relay

Publishes pges log events to a message broker. A relay is an at-least-once subscription handler: it maps each
batch to broker messages, publishes them, and returns only after the broker acknowledged every one, so the
subscription checkpoints after the broker has the batch.
