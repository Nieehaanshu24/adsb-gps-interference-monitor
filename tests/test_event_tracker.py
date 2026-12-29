"""Unit tests for spatial-temporal event clustering and confidence scoring."""

from __future__ import annotations

from datetime import datetime, timezone

from src.event_tracker import CellHourNode, cluster_affected_cell_hours, compute_confidence


def test_cluster_affected_cell_hours_merges_adjacent_and_splits_distant():
    h10 = datetime(2026, 12, 28, 10, 0, tzinfo=timezone.utc)
    h11 = datetime(2026, 12, 28, 11, 0, tzinfo=timezone.utc)
    h15 = datetime(2026, 12, 28, 15, 0, tzinfo=timezone.utc)

    nodes = [
        # Cluster 1: adjacent in space & time (55,20)@10h -> (56,21)@11h
        CellHourNode("55_20", 55, 20, h10, 10, 5, 0.50),
        CellHourNode("56_21", 56, 21, h11, 12, 6, 0.50),
        # Cluster 2: same place but 4 hours later -> separate event
        CellHourNode("55_20", 55, 20, h15, 8, 4, 0.50),
        # Cluster 3: far away at h10 -> separate event
        CellHourNode("30_35", 30, 35, h10, 6, 3, 0.50),
    ]

    clusters = cluster_affected_cell_hours(nodes)
    assert len(clusters) == 3
    sizes = sorted(len(c) for c in clusters)
    assert sizes == [1, 1, 2]


def test_compute_confidence_levels():
    high_score, high_lvl = compute_confidence(affected_aircraft=12, peak_pct_degraded=0.80, total_cell_hours=6)
    assert high_score >= 0.70
    assert high_lvl == "high"

    med_score, med_lvl = compute_confidence(affected_aircraft=4, peak_pct_degraded=0.40, total_cell_hours=2)
    assert 0.40 <= med_score < 0.70
    assert med_lvl == "medium"

    low_score, low_lvl = compute_confidence(affected_aircraft=3, peak_pct_degraded=0.25, total_cell_hours=1)
    assert low_score < 0.40
    assert low_lvl == "low"
