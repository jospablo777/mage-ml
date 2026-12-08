//! Which blocks run together as a chain (one R session, one Rust program, compiled SQL), and
//! the facts the planner decides it from.

use super::{Block, HashMap, Language};

/// How a chain of blocks runs as one unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChainKind {
    /// In the service's Rust binary: each block's query extends the previous block's lazy
    /// plan, and Polars optimizes the chain as one.
    Rust,
    /// In one Python worker request: each block takes the previous block's outputs in
    /// memory, and consecutive R blocks share one R session.
    Worker,
}

pub(crate) fn chain_kind(block: &Block) -> Option<ChainKind> {
    match block.language {
        Language::Rust if block.entry.is_some() => Some(ChainKind::Rust),
        Language::Rust => None,
        Language::Python | Language::R | Language::Sql => Some(ChainKind::Worker),
        // Window, lookup and pattern blocks are stream blocks; the manifest check keeps them
        // out of runs.
        Language::Window | Language::Lookup | Language::Pattern => None,
    }
}

/// Chains of blocks that run as one unit, keyed by their first block, from the planner that
/// MageML uses too (`mage_service_core::plan`, I-18): blocks of one kind where each is the
/// only downstream block of the one before and has no other upstream block, so nothing else
/// needs the outputs in between. Only the last block's outputs are written.
/// `MAGE_SERVICE_CHAINS=off` runs every block on its own; `MAGE_SERVICE_RUST_CHAINS=off` does
/// that for Rust blocks only.
pub(crate) fn block_chains(order: &[Block]) -> HashMap<String, (ChainKind, Vec<Block>)> {
    use mage_service_core::plan;

    let off = |name: &str| std::env::var(name).is_ok_and(|v| v == "off");
    let facts: Vec<plan::BlockFacts> = order.iter().map(service_facts).collect();
    let options = plan::Options {
        target: plan::Target::Service,
        groups: !off("MAGE_SERVICE_CHAINS"),
        segments: false,
        rust_chains: !off("MAGE_SERVICE_RUST_CHAINS"),
    };
    let Ok(planned) = plan::plan(&facts, &options) else {
        return HashMap::new();
    };
    let by_uuid: HashMap<&str, &Block> = order.iter().map(|b| (b.uuid.as_str(), b)).collect();
    planned
        .groups
        .into_iter()
        .filter(|group| group.len() > 1)
        .filter_map(|group| {
            let blocks: Vec<Block> = group.iter().map(|u| by_uuid[u.as_str()].clone()).collect();
            let kind = chain_kind(&blocks[0])?;
            Some((blocks[0].uuid.clone(), (kind, blocks)))
        })
        .collect()
}

/// What the planner needs to know about a block of a service.
pub(crate) fn service_facts(block: &Block) -> mage_service_core::plan::BlockFacts {
    use mage_service_core::plan::{BlockFacts, Language as PlanLanguage};

    // A block with conditions runs on its own, so its conditions see its inputs; one with a
    // contract or monitors too, so its output is written and checked.
    let alone = if !block.conditions.is_empty() {
        Some("conditions decide whether it runs".to_string())
    } else if block.contract.is_some() {
        Some("its data contract checks its own output".to_string())
    } else if !block.monitors.is_empty() {
        Some("its monitors check its own output".to_string())
    } else {
        None
    };
    BlockFacts {
        uuid: block.uuid.clone(),
        language: Some(match block.language {
            Language::Python => PlanLanguage::Python,
            Language::R => PlanLanguage::R,
            Language::Rust => PlanLanguage::Rust,
            Language::Sql => PlanLanguage::Sql,
            Language::Window | Language::Lookup | Language::Pattern => PlanLanguage::Other,
        }),
        upstream: block.upstream.clone(),
        worker: block.python_worker.clone(),
        environment: block.language_environment(),
        // One Rust process has one MAGE_IO_CONFIG: blocks with different profiles split.
        profile: block
            .io_config
            .as_ref()
            .map(std::string::ToString::to_string),
        alone,
        compiled: block.entry.is_some(),
        ..Default::default()
    }
}

pub fn sanitize(uuid: &str) -> String {
    uuid.replace(['/', '\\'], "__")
}
