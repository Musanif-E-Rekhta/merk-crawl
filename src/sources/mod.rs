//! Site-specific `Source` impls live here. Each implementation owns
//! its own HTML parsing + URL extraction; the orchestrator is
//! source-agnostic.

pub mod fixture;

#[cfg(feature = "rekhta")]
pub mod rekhta;
