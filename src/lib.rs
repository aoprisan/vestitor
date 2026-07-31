//! Vestitor — news alerting ingestion service.
//!
//! One process, one task per source, one normalized event stream.
//!
//! Exposed as a library so the ingestion path can be driven end to end from
//! integration tests without going through the binary.

pub mod adapters;
pub mod bus;
pub mod catalyst;
pub mod claim_collision;
pub mod config;
pub mod dedup;
pub mod enrich;
pub mod event;
pub mod health;
pub mod http;
pub mod ignition;
pub mod impact;
pub mod normalize;
pub mod pipeline;
pub mod probe;
pub mod replay;
pub mod score;
pub mod service;
pub mod session;
pub mod store;
