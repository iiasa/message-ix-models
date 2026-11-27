"""Utility code for MESSAGEix-Transport."""

import logging
from collections.abc import Iterable
from typing import TYPE_CHECKING

from message_ix_models.util import region_path_fallback as _rpf

if TYPE_CHECKING:
    import numbers
    from pathlib import Path

    from sdmx.model.common import Code

    from message_ix_models import Context

log = logging.getLogger(__name__)

#: Common, fixed values for some dimensions of MESSAGE parameters.
COMMON = dict(mode="all", time="year", time_dest="year", time_origin="year")

#: Mapping from :mod:`message_ix` parameter dimensions to source dimensions in some
#: quantities.
DIMS = dict(
    emission="e",
    node="n",
    node_loc="nl",
    year="y",
    year_vtg="yv",
    year_act="ya",
    technology="t",
    commodity="c",
    level="l",
)

#: Keyword arguments for :func:`genno.operator.interpolate`.
EXTRAPOLATE = dict(kwargs=dict(fill_value="extrapolate"))


def has_input_commodity(technology: "Code", commodity: str) -> bool:
    """Return :any:`True` if `technology` has an ‘input’ annotation with `commodity`.

    :func:`.filter` helper for sequences of technology codes.
    """
    if input_info := technology.eval_annotation(id="input"):
        return commodity in input_info["commodity"]
    else:
        return False


def region_path_fallback(context_or_regions: "Context | str", *parts) -> "Path":
    """Return a :class:`.Path` constructed from `parts`.

    If ``context.model.regions`` (or a string value as the first argument) is defined
    and the file exists in a subdirectory of :file:`data/transport/{regions}/`, return
    its path; otherwise, return the path in :file:`data/transport/`.
    """
    return _rpf(context_or_regions, "transport", ..., *parts)


def sum_numeric(iterable: Iterable, /, start=0) -> "numbers.Real":
    """Sum only the numeric values in `iterable`."""
    result = start
    for item in iterable:
        try:
            result += item
        except TypeError:
            pass
    return result
