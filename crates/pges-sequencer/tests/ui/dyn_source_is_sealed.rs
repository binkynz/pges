use futures_util::future::BoxFuture;
use pges_sequencer::source;

struct Direct;

impl source::DynSource for Direct {
    fn kind(&self) -> source::SourceKind {
        pges_sequencer::source_kind!("direct")
    }

    fn open<'a>(
        &'a mut self,
        _token: Option<&'a [u8]>,
    ) -> BoxFuture<'a, Result<(), source::SourceError>> {
        Box::pin(async { Ok(()) })
    }

    fn ready(&mut self) -> BoxFuture<'_, Result<(), source::SourceError>> {
        Box::pin(async { Ok(()) })
    }

    fn next<'a>(
        &'a mut self,
        _tx: &'a mut sqlx::PgConnection,
        _limit: std::num::NonZeroUsize,
    ) -> BoxFuture<'a, Result<source::SourceBatch, source::SourceError>> {
        Box::pin(async { Ok(source::SourceBatch::default()) })
    }

    fn ack<'a>(&'a mut self, _token: &'a [u8]) -> BoxFuture<'a, Result<(), source::SourceError>> {
        Box::pin(async { Ok(()) })
    }

    fn keep_alive(&mut self) -> BoxFuture<'_, Result<(), source::SourceError>> {
        Box::pin(async { Ok(()) })
    }

    fn close(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn main() {}
