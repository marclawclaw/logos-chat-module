//! Runs a chat network of its own: a message node, the contact directory, and
//! the invitation that members load in the chat app.

pub mod data_dir;
pub mod directory;
pub mod http;
pub mod network;
pub mod node;

pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T, E = Error> = std::result::Result<T, E>;
