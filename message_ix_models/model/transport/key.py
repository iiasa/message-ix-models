"""Keys to refer to various quantities."""

from types import SimpleNamespace

from genno import Key

from message_ix_models.report.key import GDP, PRICE_COMMODITY
from message_ix_models.util.genno import Keys

from . import data
from .data import iter_files

__all__ = [
    "GDP",
    "agg",
    "c",
    "cg",
    "coord",
    "cost",
    "exo",
    "fv",
    "fv_cny",
    "gdp_cap",
    "gdp_index",
    "gdp_ppp",
    "input",
    "ldv_cny",
    "ldv_ny",
    "ldv_nycg",
    "map_t",
    "mer_to_ppp",
    "ms",
    "n",
    "pdt_cap",
    "pdt_cny",
    "pdt_ny",
    "pdt_nyt",
    "pop",
    "pop_at",
    "price",
    "sw",
    "t",
    "t_modes",
    "y",
]

# Existing keys, either from Reporter.from_scenario() or .build.add_structure()
gdp_exo = Key("gdp", "ny")
mer_to_ppp = Key("MERtoPPP", "ny")

# Keys for new quantities

#: Structures for aggregation. Each refers to a :py:`dict[str, dict[str, list[str]]]`.
#: Top-level keys are dimension IDs. Second-level keys are coordinates along the
#: respective dimension to be created by aggregation. Second-level values are lists of
#: coordinates to be aggregated.
agg = Keys(
    c="agg:c:T",
    t="agg:t:T",
    y_annual="agg:y:T+annual",
)

#: Quantities for broadcasting (t) to (t, c, l). See :func:`.broadcast_t_c_l`.
#:
#: - :py:`.input`: Quantity for broadcasting (all values 1) from every transport |t|
#:   (same as ``t::transport``) to the :math:`(c, l)` that that technology receives as
#:   input.
#: - :py:`.output`: same as above, but for the :math:`(c, l)` that the technology
#:   produces as output.
bcast_tcl = Keys(
    input="broadcast:t-c-l:transport+input",
    output="broadcast:t-c-l:transport+output",
)

#: Quantities for broadcasting (y) to (yv, ya). See :func:`.broadcast_y_yv_ya`.
#:
#: - :py:`.all`: Quantity for broadcasting (all values 1) from every |y| to every
#:   possible combination of :math:`(y^V=y, y^A)`—including historical periods.
#: - :py:`.model`: same as above, but only model periods (``y::model``).
#: - :py:`.no_vintage`: same as above, but only the cases where :math:`y^V = y^A`.
bcast_y = Keys(
    all="broadcast:y-yv-ya:all",
    model="broadcast:y-yv-ya:model",
    no_vintage="broadcast:y-yv-ya:no vintage",
)

#: List of all transport commodities.
c = Key("c::T")

#: Shares of population with consumer group (`cg`) dimension.
cg = Key("cg share:n-y-cg")

#: Coordinates for indexing and selecting, for instance with
#: :func:`genno.operator.select`. Each refers to a :py:`dict[str, ...]` in which the
#: keys are dimension IDs, and values are either:
#:
#: 1. lists of (1 or more) coordinates along the respective dimension to index or
#:    select; or
#: 2. a single coord to select **and drop** the respective dimension.
#:
#: Some entries include:
#:
#: :py:`coord.scenario_label_A`, :py:`coord.scenario_label_B`:
#:    These are the transport scenario label (see :attr:`~.Config.label`) tranformed
#:    using some :class:`.Substitutions` from :data:`.LABEL_SUBS`. For instance,
#:    :py:`coord.scenario_label_A` is the label transformed using :py:`LABEL_SUBS["A"]`.
#:    These coordinates are used to select data for a single transport scenario from a
#:    quantity with a ``scenario`` dimension and values for multiple scenarios.
coord = Keys(
    c="coords:c:T",
    t="coords:t:T",
    scenario_label_A="coords:scenario:label+A",
    scenario_label_B="coords:scenario:label+B",
    scenario_label_C="coords:scenario:label+C",
    scenario_label_D="coords:scenario:label+D",
    scenario_label_E="coords:scenario:label+E",
    scenario="coords:scenario:T",
    y_0="coords:y:y0",
    y_0_drop="coords:y:y0+drop",
    y_to_y0="coords:y:to y0",
    yv_hist="coords:yv:T+historical",
    yv_1plus="coords:yv:y1+",
)

cost = Key("cost", "nyct")

debug = Key("transport debug")

demand_base = Key("demand:c-h-l-n-y:base")

#: Population.
pop = Key("population", "ny")

#: Population with `area_type` dimension.
pop_at = pop * "area_type"

#: GDP at purchasing power parity.
gdp_ppp = GDP + "PPP"

#: :data:`.gdp_ppp` per capita.
gdp_cap = gdp_ppp + "capita"

gdp_index = gdp_cap + "index"

fv = Key("freight activity", "nty")
fv_cny = Key("freight activity", "cny")

#: ``input`` parameter data as a :class:`Quantity`.
input = Keys(
    LDV="input:c-l-n-t-ya-yv:LDV",
    vehicle="input:c-l-n-t-ya-yv:vehicle",
)

ldv_cny = Key("pdt ldv", "cny")
ldv_ny = Key("pdt ldv", "ny")
ldv_nycg = Key("pdt ldv") * cg

#: Mapping from transport modes (e.g. ``F ROAD``) to each of the technologies that is
#: a member of that mode.
map_t = Key("map:t:T")

ms = Key("mode share", "nty")

#: Passenger distance travelled.
_pdt = Key("pdt", "ny")

#: PDT per capita.
pdt_cap = _pdt + "capita"

#: PDT with 'c' dimension, for demand.
pdt_cny = _pdt * "c"
pdt_ny = _pdt + "total"

#: PDT with 't' dimension. The labels along the 't' dimension are modes, not individual
#: technologies.
pdt_nyt = _pdt * "t"

#: Prices.
price = Key(PRICE_COMMODITY / ("h", "l") + "transport")

#: Keys for :mod:`.transport.report`.
report = SimpleNamespace(
    all="transport all",
    plot="transport plot",
    sdmx=Key("transport::sdmx"),
)

sw = Key("share weight", "nty")

# Keys for (partial or full) sets

#: List of nodes, excepting "World" or "*_GLB".
n = "n::ex world"

#: List of all transport technologies.
t = Key("t::T")

#: List of transport modes.
t_modes = "t::transport modes"

#: List of model periods.
y = "y::model"

y_ = Keys(
    historical="y::historical",
)

#: Keys referring to input data flows (exogenous data loaded from files and possibly
#: transformed). Attributes correspond to the members of :mod:`.transport.data`; see
#: :doc:`/transport/input` for a complete list.
#:
#: .. code-block:: python
#:
#:    >>> from message_ix_models.model.transport.key import exo
#:    >>> exo.act_non_ldv
#:    <activity:n-t-y:non-ldv+exo>
exo = Keys(
    activity_vehicle=data.ActivityVehicle.key,
    cap_share_t=data.CapShareT.key,
    inv_cost=data.InvestmentCost.key,
    lifetime=data.Lifetime.key,
    load_factor_f=data.LoadFactorF.key,
    load_factor_ldv=data.LoadFactorLDV.key,
)

for name, df in iter_files():
    setattr(exo, name, df.key)
