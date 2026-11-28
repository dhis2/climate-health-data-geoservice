"""merge_cubes_list: merge any number of cubes in one node.

openEO's `merge_cubes` is binary by spec (`cube1`, `cube2`), so combining five columns takes four
chained nodes. This merges a list in order with the same implementation core registers for
`merge_cubes` (Open Geo Service's wrapper around openeo-processes-dask, which stacks named,
single-variable cubes on one axis and checks that their other labels agree), so the result is
exactly what the chain would give.
"""

from __future__ import annotations

from functools import reduce
from typing import Any

from open_geo_service.process import process


@process(
    summary="Merge a list of data cubes, in order, as chained merge_cubes would",
    parameters={
        "cubes": {"description": "Two or more data cubes with distinct variable names and the same other labels."},
    },
)
def merge_cubes_list(cubes: list[Any]) -> Any:
    """Return *cubes* merged left to right with core's merge_cubes."""
    if not isinstance(cubes, list | tuple) or len(cubes) < 2:
        raise ValueError("merge_cubes_list: give a list of at least two cubes")
    from open_geo_service.openeo.execution import _make_named_merge_cubes
    from openeo_processes_dask.process_implementations.cubes.merge import merge_cubes

    merge = _make_named_merge_cubes(merge_cubes)
    return reduce(lambda left, right: merge(cube1=left, cube2=right), cubes)
