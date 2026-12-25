"""Work with gslib geomodel format."""

from __future__ import annotations

import logging
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
from scipy.spatial import cKDTree

_IJ = ["i_index", "j_index"]
_IJK = [*_IJ, "k_index"]


def load_from_petrel(fin: Path | str) -> pl.LazyFrame:
    """Load a Petrel GSLIB geomodel as a lazy Polars frame.

    The reader uses the first word of each property description as the column
    name. Grid indices are integers and other properties are floating point.
    Numeric values equal to -999 become nulls.

    Args:
        fin (Path | str): Path to a numeric Petrel export with single spaces
            between values and an optional trailing space on each row.

    Returns:
        pl.LazyFrame: A scan of the grid. Select columns and filter cells before
        calling ``collect()`` to limit the amount of data loaded into memory.

    Raises:
        ValueError: If the header contains duplicate column names.

    Example:
        >>> grid = load_from_petrel("model.gslib")  # doctest: +SKIP
        >>> grid.sink_parquet("model.parquet")  # doctest: +SKIP

    """
    with Path(fin).open() as stream:
        next(stream)
        count = int(next(stream))
        names = [next(stream).split()[0] for _ in range(count)]
        padded = stream.readline().rstrip("\r\n").endswith(" ")

    if len(set(names)) != count:
        msg = "Duplicate GSLIB column names"
        raise ValueError(msg)
    schema = {name: pl.Int64 if name in _IJK else pl.Float64 for name in names}
    # Some Petrel versions append a delimiter after the last property.
    if padded:
        schema["_padding"] = pl.String
    return pl.scan_csv(
        fin,
        skip_lines=count + 2,
        has_header=False,
        separator=" ",
        schema=schema,
    ).select(pl.col(name).replace(-999, None) for name in names)


def get_midpoint_cell_columns(geomodel: pl.LazyFrame, dir_out: str | None = None) -> pd.DataFrame:
    """Find vertical columns of cells that contain a well midpoint.

    A non-null ``UWI-index`` marks a midpoint. Each selected column includes
    all layers at that exact (i, j) location, even when several wells share it.

    Args:
        geomodel (pl.LazyFrame): Grid with ``i_index``, ``j_index``, ``k_index``
            and ``UWI-index`` columns.
        dir_out (str, optional): Directory in which to write ``cells.parquet``.
            By default, no file is written.

    Returns:
        pd.DataFrame: Selected cells with a sorted three-level index of
        ``i_index``, ``j_index`` and ``k_index``.

    """
    pairs = geomodel.filter(pl.col("UWI-index").is_not_null()).select(_IJ).unique()
    cells = geomodel.join(pairs, on=_IJ, how="semi").collect(engine="streaming")
    if dir_out is not None:
        folder = Path(dir_out)
        folder.mkdir(parents=True, exist_ok=True)
        cells.write_parquet(folder / "cells.parquet")
    return cells.to_pandas().set_index(_IJK).sort_index()


def _get_header(fin: Path | str) -> list[str]:
    """Extract gslib header."""
    with Path(fin).open() as f:
        header_lines = []
        in_header = False
        for line in f:
            clean_line = line.strip()
            if clean_line == "BEGIN HEADER":
                in_header = True
            elif in_header:
                header_lines.append(clean_line)
            elif clean_line == "END HEADER":
                break
    return header_lines


def load_petrel_tops_file(tops_file: Path | str):
    """Load in petrel tops file and return pandas dataframe."""
    colnames = _get_header(tops_file)
    header_rows = 1
    with Path(tops_file).open() as f:
        for line in f:
            header_rows += 1
            if line.strip() == "END HEADER":
                break
    well_tops = pd.read_csv(
        tops_file, skiprows=header_rows, names=colnames, sep="\\s+", na_values=-999
    )
    return well_tops


def match_well_to_cell(
    midpoints: pd.DataFrame, geomodel: pd.DataFrame, distance_upper_bound: float = 2000
) -> pd.DataFrame:
    """Give each well in df_wells the i,j,k index of the nearest cell in df_cells.

    Args:
        midpoints (pd.DataFrame): well midpoint locations. Columns include Well,X,Y,Z
        geomodel (pd.DataFrame): geocellular model. Columns include x_coord,y_coord,z_coord
        distance_upper_bound (float, optional): max distance between well and center of cell.
            Defaults to 2000.

    Returns:
        pd.DataFrame: geomodel cells nearest to each well midpoint

    """
    # make tree in 3D for getting nearest neighbors
    tree_cells = cKDTree(geomodel[["x_coord", "y_coord", "z_coord"]])
    dist, locs = tree_cells.query(
        midpoints.loc[:, ["X", "Y", "Z"]],
        k=1,
        distance_upper_bound=distance_upper_bound,
        n_jobs=4,
    )
    logging.warning((~np.isfinite(dist)).sum(), "wells could not get matches")

    # make output dataframe
    well_cell = midpoints.loc[:, ["Well", "X", "Y", "Z"]]
    for i in ("i_index", "j_index", "k_index"):
        well_cell.loc[:, i] = np.nan

    # assign i,j,k for each well to nearest cell
    for label, _w in well_cell.iterrows():
        if np.isfinite(dist[label]):
            well_cell.loc[label, ["i_index", "j_index", "k_index"]] = geomodel.iloc[
                locs[label]
            ].name
    return well_cell


def match_ijz_petrel(
    geomodel: pl.LazyFrame,
    uwi_to_index: pd.DataFrame,
    wdir: str | None = None,
    zdmax: float = 1000,
) -> pd.DataFrame:
    """Match geomodel cells to nearby well midpoints in the same grid column.

    A cell can appear more than once when the depth ranges of two wells
    overlap. Each match carries the identifier of its midpoint.

    Args:
        geomodel (pl.LazyFrame): Grid with ``i_index``, ``j_index``, ``z_coord``
            and a non-null ``UWI-index`` at each well midpoint.
        uwi_to_index (pd.DataFrame): Lookup table mapping integer ``UWI-Index``
            values to well identifiers in ``UWI``.
        wdir (str, optional): Accepted for compatibility. The join no longer
            writes intermediate files.
        zdmax (float, optional): Maximum vertical separation in the units of
            ``z_coord``. Cells exactly at the limit are excluded. Defaults to 1000.

    Returns:
        pd.DataFrame: Cell properties and well information for each match.
        Cells whose midpoint has no lookup entry retain their ``UWI-Index``.

    """
    del wdir
    midpoints = geomodel.filter(pl.col("UWI-index").is_not_null()).select(
        *_IJ,
        pl.col("z_coord").alias("_mid_z"),
        pl.col("UWI-index").cast(pl.Int64).alias("UWI-Index"),
    )
    cells = (
        geomodel.drop("UWI-index")
        .join(midpoints, on=_IJ, how="inner")
        .filter((pl.col("z_coord") - pl.col("_mid_z")).abs() < zdmax)
        .drop("_mid_z")
        .collect(engine="streaming")
        .to_pandas()
    )
    return cells.merge(uwi_to_index.astype({"UWI-Index": int}), on="UWI-Index", how="left")


def aggregate_well_properties(
    geomodel_ijmatched: pd.DataFrame,
    well_midponts: pd.DataFrame | None = None,
    zdmax: float = 200,
    agg_arg="mean",
    uwi_col="UWI-Index",
) -> pd.DataFrame:
    """Find average geocellular properties about well midpoint.

    Args:
        geomodel_ijmatched (pd.DataFrame): geomodel after paring down to nearby cells
        well_midponts (pd.DataFrame | None, optional): geocells nearest each well midpoint.
            Defaults to None. If none, cuts geomodel_ijmatched down to those with a valid uwi_col

        zdmax (float, optional): Max vertical distance between well and geocell. Defaults to 200.
        agg_arg (str, optional): method for aggregating. Defaults to "mean".
        uwi_col (str, optional): geocellular column with well identifier. Defaults to "UWI-Index".

    Returns:
        pd.DataFrame: average properties for each well index

    """
    if well_midponts is None:
        well_midponts = geomodel_ijmatched.dropna(subset=uwi_col)
    df_out_index = geomodel_ijmatched[uwi_col].dropna().unique()
    df_out_columns = geomodel_ijmatched.iloc[0:1].agg(agg_arg).columns
    well_properties = pd.DataFrame(index=df_out_index, columns=df_out_columns)

    for _, (i, j, z, uwi) in well_midponts[["i_index", "j_index", "z_coord", uwi_col]].iterrows():
        ijmatch = geomodel_ijmatched.xs((i, j), level=(0, 1), drop_level=False)
        zmatch = ijmatch[abs(ijmatch["z_coord"] - z) < zdmax]
        well_properties.loc[uwi] = zmatch.agg(agg_arg).iloc[0]
    return well_properties


def get_facies_stats(df: pl.LazyFrame, zonename="Mainzones", faciesname="Facies", attrs=None):
    """Summarize geomodel properties for each combination of zone and facies.

    Args:
        df (pl.LazyFrame): Geomodel containing the grouping and property columns.
        zonename (str, optional): Zone column. Defaults to ``Mainzones``.
        faciesname (str, optional): Facies column. Defaults to ``Facies``.
        attrs (dict): Map each property to one aggregation, for example
            ``{"OOIP": "sum", "Phi": "mean"}``. Supported operations are
            ``sum``, ``mean``, ``min``, ``max``, ``count``, ``std``, ``var`` and ``median``.

    Returns:
        pd.DataFrame: One column per property, indexed by zone and facies.
        Cells missing either grouping value are excluded.

    Raises:
        ValueError: If ``attrs`` is omitted or empty.
        KeyError: If an aggregation name is unsupported.

    """
    keys = [zonename, faciesname]
    if not attrs:
        msg = "Provide a mapping of properties to aggregation names"
        raise ValueError(msg)
    operations = {
        "sum": pl.Expr.sum,
        "mean": pl.Expr.mean,
        "min": pl.Expr.min,
        "max": pl.Expr.max,
        "count": pl.Expr.count,
        "std": pl.Expr.std,
        "var": pl.Expr.var,
        "median": pl.Expr.median,
    }
    return (
        df.drop_nulls(keys)
        .group_by(keys)
        .agg(operations[op](pl.col(name)) for name, op in attrs.items())
        .sort(keys)
        .collect(engine="streaming")
        .to_pandas()
        .set_index(keys)
    )


def get_facies_histograms(
    geomodel: pl.LazyFrame,
    zone_name: str = "Mainzones",
    facies_name: str = "Facies",
    properties: list[str] | None = None,
    ooip_name: str = "OOIP",
) -> tuple[pd.DataFrame, pd.DataFrame, pd.Series]:
    """Calculate original oil in place (OOIP) by property bin, zone and facies.

    Each bin is the integer percentage of the property's maximum across the
    entire grid, rounded down. For example, porosity of 0.05 falls in bin 25
    when the maximum is 0.20. If the maximum is zero, all values go in bin 0.
    Cells missing the zone, facies or property are excluded from that histogram.

    Args:
        geomodel (pl.LazyFrame): Grid of cell properties and oil volumes.
        zone_name (str, optional): Zone column. Defaults to ``Mainzones``.
        facies_name (str, optional): Facies column. Defaults to ``Facies``.
        properties (list[str], optional): Properties to bin independently.
            Defaults to ``["Phi", "Sw"]``.
        ooip_name (str, optional): Oil volume column to sum. Defaults to ``OOIP``.

    Returns:
        tuple[pd.DataFrame, pd.DataFrame, pd.Series]: Three pandas objects in order.

        * OOIP totals indexed by bin with (zone, facies, property) columns.
        * A table mapping each bin to its lower edge in original property units.
        * The global maximum of each property.

    """
    if properties is None:
        properties = ["Phi", "Sw"]
    keys = [zone_name, facies_name]
    summary = (
        geomodel.group_by(keys)
        .agg(pl.col(properties).max())
        .collect(engine="streaming")
        .to_pandas()
    )
    maxima = summary[properties].max()
    columns = pd.MultiIndex.from_product(
        [summary[key].dropna().unique() for key in keys] + [properties],
        names=["Zone", "Facies", "Property"],
    )
    tables = {}
    for prop in properties:
        maximum = maxima[prop]
        percent = pl.col(prop) * 100 / maximum if maximum else pl.lit(0)
        totals = (
            geomodel.drop_nulls([*keys, prop])
            .with_columns(percent.floor().cast(pl.Int64).alias("_bin"))
            .group_by([*keys, "_bin"])
            .agg(pl.col(ooip_name).sum())
            .collect(engine="streaming")
            .to_pandas()
        )
        tables[prop] = totals.pivot_table(
            index="_bin", columns=keys, values=ooip_name, aggfunc="sum"
        )
    splits = pd.concat(tables, axis=1).reorder_levels([1, 2, 0], axis=1)
    splits.columns.names = ["Zone", "Facies", "Property"]
    splits = splits.reindex(columns=columns).sort_index(axis=1).sort_index()
    splits.index.name = None
    conversion = pd.DataFrame(
        {prop: splits.index * maxima[prop] / 100 for prop in properties}, index=splits.index
    )
    return splits, conversion, maxima
