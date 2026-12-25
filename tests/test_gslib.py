"""Regression tests for Petrel grid exports."""

from __future__ import annotations

import pandas as pd
import polars as pl
import pytest

from petrelpy.gslib import (
    get_facies_histograms,
    get_facies_stats,
    get_midpoint_cell_columns,
    load_from_petrel,
    match_ijz_petrel,
)


@pytest.fixture
def model(tmp_path):
    names = [
        "i_index",
        "j_index",
        "k_index",
        "z_coord",
        "UWI-index",
        "Mainzones",
        "Facies",
        "Phi",
        "Sw",
        "OOIP",
    ]
    rows = [
        "1 2 1 100 10 1 1 0.25 0.5 10",
        "1 2 2 110 -999.00 1 1 0.5 0.5 20",
        "1 2 3 120 11 1 2 1 0.25 30",
        "2 1 1 100 12 2 1 0 1 40",
        "1 1 1 100 -999 2 1 0.25 1 50",
        "2 2 1 -999.00 -999 -999 -999 -999 -999 -999",
    ]
    path = tmp_path / "grid.txt"
    header = ["PETREL: Properties", str(len(names)), *(f"{k} unit scale" for k in names)]
    path.write_bytes(("\r\n".join(header + [r + " " for r in rows]) + "\r\n").encode())
    return load_from_petrel(path)


def test_grid_alignment(model):
    assert isinstance(model, pl.LazyFrame)
    cells = model.collect()
    assert cells.shape == (6, 10)
    assert cells.row(0)[:5] == (1, 2, 1, 100, 10)
    assert cells["UWI-index"].null_count() == 3
    assert cells["OOIP"][-1] is None


def test_exact_columns(model, tmp_path):
    cells = get_midpoint_cell_columns(model, str(tmp_path / "columns"))
    assert sorted(cells.index) == [(1, 2, 1), (1, 2, 2), (1, 2, 3), (2, 1, 1)]


def test_overlapping_wells(model, tmp_path):
    wells = pd.DataFrame({"UWI-Index": [10, 11, 12], "UWI": ["a", "b", "c"]})
    cells = match_ijz_petrel(model, wells, str(tmp_path), zdmax=20)
    assert sorted(cells[["UWI", "k_index"]].itertuples(index=False, name=None)) == [
        ("a", 1),
        ("a", 2),
        ("b", 2),
        ("b", 3),
        ("c", 1),
    ]


def test_facies_stats(model):
    stats = get_facies_stats(model, attrs={"OOIP": "sum", "Phi": "mean"})
    assert stats.loc[(1, 1), "Phi"] == pytest.approx(0.375)
    assert stats["OOIP"].sum() == 150


def test_histogram_conservation(model):
    bins, conversion, maxima = get_facies_histograms(model)
    assert maxima.to_dict() == {"Phi": 1, "Sw": 1}
    assert conversion.loc[25, "Phi"] == pytest.approx(0.25)
    assert bins.loc[100, (1, 2, "Phi")] == 30
    for prop in ("Phi", "Sw"):
        assert bins.xs(prop, axis=1, level="Property").sum().sum() == 150


def test_missing_and_zero_properties(model):
    grid = model.with_columns(pl.lit(None, dtype=pl.Float64).alias("Phi"), pl.lit(0.0).alias("Sw"))
    bins, _, _ = get_facies_histograms(grid)
    assert bins[(1, 1, "Phi")].isna().all()
    assert bins[(2, 2, "Sw")].isna().all()
    assert bins.loc[0, (1, 1, "Sw")] == 30
