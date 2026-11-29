use pges_derive::Event;

#[derive(Event)]
#[event(category = "jobs")]
enum JobEvent {
    #[event(
        name = "job.created",
        version = 3,
        upcast(1 => cast, 2 => cast),
        write_version = 1,
        downcast(3 => cast, 1 => cast)
    )]
    Created { title: String },
    #[event(name = "job.assigned", version = 2, upcast(1 => cast), write_version = 3)]
    Assigned { assignee: String },
    #[event(name = "job.closed", downcast(1 => cast))]
    Closed,
}

fn cast(value: serde_json::Value) -> Result<serde_json::Value, pges_core::event::BoxError> {
    Ok(value)
}

fn main() {}
