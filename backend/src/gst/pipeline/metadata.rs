//! Timed metadata pushed into a running flow.
//!
//! The manager only looks up the handle a block registered at build time
//! (`BlockBuildContext::register_metadata_source`). How the item enters the
//! stream, and what the stream's consumer does with it, is the blocks' own
//! business.

use super::PipelineManager;
use crate::metadata::{MetadataPushError, MetadataSourceHandle, TimedMetadata};

impl PipelineManager {
    /// Push one item of timed metadata into the source block `block_id`.
    /// Returns the running time (ns) the item was stamped with.
    pub fn push_metadata(
        &self,
        block_id: &str,
        item: TimedMetadata,
    ) -> Result<u64, MetadataPushError> {
        self.metadata_source(block_id)?.push(item)
    }

    /// The last item pushed into `block_id` and the running time (ns) of that
    /// push, `None` before the first one.
    pub fn latest_metadata(
        &self,
        block_id: &str,
    ) -> Result<Option<(TimedMetadata, u64)>, MetadataPushError> {
        Ok(self.metadata_source(block_id)?.latest())
    }

    fn metadata_source(&self, block_id: &str) -> Result<&MetadataSourceHandle, MetadataPushError> {
        self.metadata_sources
            .get(block_id)
            .ok_or_else(|| MetadataPushError::NoSuchSource(block_id.to_string()))
    }
}
