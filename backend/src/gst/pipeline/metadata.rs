//! Timed metadata pushed into a running flow.
//!
//! The manager only looks up the handle a block registered at build time
//! (`BlockBuildContext::register_metadata_source`). How the item enters the
//! stream, and what the stream's consumer does with it, is the blocks' own
//! business.

use super::PipelineManager;
use crate::metadata::{MetadataPushError, TimedMetadata};

impl PipelineManager {
    /// Push one item of timed metadata into the source block `block_id`.
    /// Returns the running time (ns) the item was stamped with.
    pub fn push_metadata(
        &self,
        block_id: &str,
        item: TimedMetadata,
    ) -> Result<u64, MetadataPushError> {
        let source = self
            .metadata_sources
            .get(block_id)
            .ok_or_else(|| MetadataPushError::NoSuchSource(block_id.to_string()))?;
        source.push(item)
    }
}
