//! World census: counts, chunks and hotspot ranking.
//!
//! The host exposes per-world `ChunkCensus` snapshots through
//! `ServerMetricsHost::world_census`. This module derives totals and ranks
//! loaded worlds into hotspots by entity load and entity density.

use sunrise_plugin_sdk::identity::WorldId;
use sunrise_plugin_sdk::server_metrics::{ChunkCensus, WorldCensus};

/// Aggregate census totals across every loaded world.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CensusTotals {
    pub worlds: usize,
    pub loaded_chunks: u64,
    pub ticket_chunks: u64,
    pub entities: u64,
    pub block_entities: u64,
}

impl CensusTotals {
    pub fn entities_per_chunk(&self) -> f64 {
        if self.loaded_chunks == 0 {
            0.0
        } else {
            self.entities as f64 / self.loaded_chunks as f64
        }
    }
}

/// One ranked world entry in the census hotspot list.
#[derive(Debug, Clone, PartialEq)]
pub struct WorldHotspot {
    pub world: WorldId,
    pub census: ChunkCensus,
    pub entities_per_chunk: f64,
}

/// Totals derived from a host census snapshot.
pub fn totals(census: &WorldCensus) -> CensusTotals {
    let mut totals = CensusTotals {
        worlds: census.worlds.len(),
        ..CensusTotals::default()
    };
    for entry in &census.worlds {
        totals.loaded_chunks = totals
            .loaded_chunks
            .saturating_add(entry.census.loaded_chunks);
        totals.ticket_chunks = totals
            .ticket_chunks
            .saturating_add(entry.census.ticket_chunks);
        totals.entities = totals.entities.saturating_add(entry.census.entity_count);
        totals.block_entities = totals
            .block_entities
            .saturating_add(entry.census.block_entity_count);
    }
    totals
}

/// Ranks worlds into hotspots: entity count first, then entity density, then
/// chunk count and world id for a deterministic order.
pub fn rank_hotspots(census: &WorldCensus, limit: usize) -> Vec<WorldHotspot> {
    let mut hotspots: Vec<WorldHotspot> = census
        .worlds
        .iter()
        .map(|entry| WorldHotspot {
            world: entry.world.clone(),
            census: entry.census.clone(),
            entities_per_chunk: if entry.census.loaded_chunks == 0 {
                0.0
            } else {
                entry.census.entity_count as f64 / entry.census.loaded_chunks as f64
            },
        })
        .collect();
    hotspots.sort_by(|left, right| {
        right
            .census
            .entity_count
            .cmp(&left.census.entity_count)
            .then_with(|| right.entities_per_chunk.total_cmp(&left.entities_per_chunk))
            .then_with(|| right.census.loaded_chunks.cmp(&left.census.loaded_chunks))
            .then_with(|| left.world.as_str().cmp(right.world.as_str()))
    });
    hotspots.truncate(limit);
    hotspots
}

#[cfg(test)]
mod tests {
    use sunrise_plugin_sdk::server_metrics::WorldCensusEntry;

    use super::*;

    fn census() -> WorldCensus {
        WorldCensus::new(vec![
            WorldCensusEntry::new(
                WorldId::new("nether").unwrap(),
                ChunkCensus::new(10, 2, 90, 3),
            ),
            WorldCensusEntry::new(
                WorldId::new("overworld").unwrap(),
                ChunkCensus::new(25, 4, 50, 9),
            ),
            WorldCensusEntry::new(WorldId::new("end").unwrap(), ChunkCensus::new(0, 0, 0, 0)),
        ])
    }

    #[test]
    fn totals_sum_every_world() {
        let totals = totals(&census());
        assert_eq!(totals.worlds, 3);
        assert_eq!(totals.loaded_chunks, 35);
        assert_eq!(totals.ticket_chunks, 6);
        assert_eq!(totals.entities, 140);
        assert_eq!(totals.block_entities, 12);
        assert!((totals.entities_per_chunk() - 4.0).abs() < 1e-9);
    }

    #[test]
    fn hotspots_rank_by_entities_then_density() {
        let hotspots = rank_hotspots(&census(), 2);
        assert_eq!(hotspots.len(), 2);
        assert_eq!(hotspots[0].world.as_str(), "nether");
        assert!((hotspots[0].entities_per_chunk - 9.0).abs() < 1e-9);
        assert_eq!(hotspots[1].world.as_str(), "overworld");
        assert!((hotspots[1].entities_per_chunk - 2.0).abs() < 1e-9);
    }

    #[test]
    fn zero_chunks_do_not_divide_by_zero() {
        let hotspots = rank_hotspots(&census(), 10);
        let end = hotspots
            .iter()
            .find(|hotspot| hotspot.world.as_str() == "end")
            .unwrap();
        assert_eq!(end.entities_per_chunk, 0.0);
    }
}
