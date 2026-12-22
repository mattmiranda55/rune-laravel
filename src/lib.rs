#![doc = include_str!("../README.md")]

mod backend;
mod bridge;
mod inbox;

pub use backend::{Backend, StartError, Task};
pub use bridge::{Bridge, Call};
pub use inbox::Emitter;
