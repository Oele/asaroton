//! Rooms: the local event pipeline, room creation, membership and timeline access.

pub mod arriving_history;
pub(crate) mod contexts;
pub mod create;
pub mod gone;
pub mod guests;
pub mod making;
pub mod membership;
pub mod pipeline;
pub mod policy;
pub mod power;
pub mod relations;
pub mod search;
pub mod timeline;
pub mod tips;
pub mod upgrade;

pub use pipeline::LocalEvent;
