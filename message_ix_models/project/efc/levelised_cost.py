"""Single-period levelised cost of the technologies producing one commodity.

For every technology and mode with ``node_loc`` equal to the chosen node that
outputs the product (``commodity@level``) to that node, the cost of a plant built in
a period and run in that same period, at that period's own shadow prices, per unit
of product:

- capital: ``inv_cost * (1 + r) ** construction_time * CRF(r, technical_lifetime)``
  divided by ``capacity_factor * min(1, operation_factor)``, with ``r`` the
  ``interestrate``; ``CRF`` is ``1 / technical_lifetime`` where ``r`` is 0. The model
  applies ``operation_factor`` only below 1. This is the usual levelised capital
  cost: the investment is paid before the plant starts.
- fixed: ``fix_cost`` divided by the same utilisation
- variable: ``var_cost``
- inputs: each input coefficient times its ``PRICE_COMMODITY`` at ``node_origin``
- emissions: each emission factor times the shadow price of that emission (see
  :func:`emission_price`)
- relation costs: ``relation_activity * relation_cost`` in the same period

Missing ``fix_cost``, ``var_cost``, ``construction_time``, ``capacity_factor`` and
``operation_factor`` take the model's defaults (0, 0, 0, 1, 1). ``gross`` is the sum
of the terms above. Each other output, product sent to another node included, is
credited at its own ``PRICE_COMMODITY`` at ``node_dest``; ``net`` is ``gross`` less
those credits. Everything is divided by the product output per unit of activity.
Only the plant built in the period is costed (``year_vtg`` equal to ``year_act``).

``capital_model`` is ``capital`` as the model's prices carry it. The model counts a
period's new capacity as installed from the start of the period, but books its
investment over the period's years, so the investment is paid later than the plant
starts: ``capital_model`` is ``capital * (1 - (1 + r) ** -d) / (r * d)`` for a
period of ``d`` years, 0.87 times ``capital`` for 5-year periods at 5%. This is
exact where the technical lifetime is a whole number of periods and the interest
rate stays the same over it. A lifetime ending partway through a period, or a
changing rate, moves the model's charge by a few percent (about 1% for a 30-year
plant whose life ends halfway through a 10-year period, about 5% for a 10-year
plant). A plant whose lifetime is shorter than one period is charged the investment
divided by the lifetime, without interest: 5% above ``capital_model`` for 3 years in
a 5-year period, 10% for 1 year, 12% for 5 years in a 10-year period. ``net_model``
is ``net`` with ``capital_model`` in place of ``capital``.

Other columns: ``in_*``, ``em_*`` and ``out_*`` split ``inputs``, ``emissions`` and
``byproduct_credit`` by commodity or emission, summed over levels and nodes
(``out_`` of the product holds the product sent to other nodes);
``product_price`` is the product's ``PRICE_COMMODITY`` at the node; ``activity`` is
``ACT`` of the technology and mode in the period, all vintages; ``new_capacity`` is
``CAP_NEW`` of the technology in the period, an annual rate, so the capacity added
over the period is the period length times it; it is repeated on every mode of the
technology, so do not sum it over modes; ``product_per_activity`` is the divisor
above; ``unit`` is the label given on the command line.

A producer is listed but not costed, with the reason in ``note``, when it has no
``inv_cost`` for the period's vintage (trade, imports), produces only from earlier
vintages, has sub-annual time slices or a capacity factor of 0, or uses a commodity
without a price. Other data errors raise, as does a node with more than one parent
in the spatial hierarchy where a technology's emission has a price.

Carbon booked where fuel enters a region (the ``CO2_Emission`` relation in
MESSAGEix-GLOBIOM) reaches a technology through its input prices, and the credit for
stored CO2 through the price of the captured CO2 it outputs, so neither is added
again. Shadow prices of relations, activity bounds and growth limits are not stored
on the platform: when one binds, it is a cost this table cannot show. The
``relations`` column lists the relations the technology enters that have a bound or a
cost (``name@year_rel``); the ``bounds`` column lists the bounds, growth and initial
limits set on the technology in the period. Share constraints are not listed.

Reading the table. Units follow the model: costs in the model's currency (2005 USD
in MESSAGEix-GLOBIOM) per t of product for products in Mt, per kWa for products in
GWa (divide by 31.536 for USD/GJ). This is one period at that period's prices, not a
lifetime cost: the model builds with foresight over the plant life, and by-product
credits move with the constraints that set their prices, so ``net`` can swing
between periods. Compare ``capital`` and ``net`` across routes and with published
costs; compare ``net_model`` with ``product_price``. For a technology the model
builds at the margin, with no binding limit, ``net_model`` comes close to
``product_price``: the model weighs the investment against what the plant earns on
its capacity over its whole life, so the two match, within the conditions given for
``capital_model``, where those earnings are the same in every period. Level prices
and unchanged coefficients of the vintage (``fix_cost``, ``var_cost``, inputs,
outputs, emission factors, ``relation_activity``, ``capacity_factor``,
``operation_factor``) are enough for that but not needed; one period's table cannot
check it. Where the plant outlives the horizon, the model scales its investment by
``end_of_horizon_factor``, which values the years beyond the horizon at the plant's
average discounted earnings within it and counts the first of them undiscounted. The
model's capital charge then falls below ``capital_model`` by up to about 3% (4% where
the last period is 5 years), and ``net_model`` sits slightly above
``product_price``; do not apply the factor to it.

For an existing plant that sets the price,
``net - capital - fix <= product_price <= net - capital``: the upper end holds where
the model retires such capacity, because it charges ``fix`` on installed capacity,
the lower end where it keeps the plant idle for later periods; this table uses the
new vintage's coefficients, so for an older plant the comparison is approximate.
Where an emission cap is in force, the emission price is a bound, normally an upper
one, so ``gross`` and ``net`` are bounds too; ``note`` says in which direction. That
bound is read from ``PRICE_EMISSION`` as message_ix 3.10 and later compute it. In a
scenario solved with an earlier version, ``PRICE_EMISSION`` holds only the dual of
each type's own bound, which can be below the price, so a note of upper bounds can
be wrong.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pandas as pd

if TYPE_CHECKING:
    from pathlib import Path

    import ixmp
    import message_ix

log = logging.getLogger(__name__)

#: Relative tolerance when comparing emission prices.
RTOL = 1e-6

#: Items read per technology and node, with the year dimension they are filtered on.
TECH_ITEMS = {
    "inv_cost": "year_vtg",
    "technical_lifetime": "year_vtg",
    "construction_time": "year_vtg",
    "fix_cost": "year_act",
    "var_cost": "year_act",
    "capacity_factor": "year_act",
    "operation_factor": "year_act",
    "input": "year_act",
    "output": "year_act",
    "emission_factor": "year_act",
    "relation_activity": "year_act",
}

#: Limits listed in the ``bounds`` column, with the year dimension they are set on.
BOUND_ITEMS = {
    f"{kind}_{what}_{side}": "year_vtg" if what == "new_capacity" else "year_act"
    for kind, what in [
        ("bound", "activity"),
        ("growth", "activity"),
        ("initial", "activity"),
        ("bound", "new_capacity"),
        ("growth", "new_capacity"),
        ("initial", "new_capacity"),
        ("bound", "total_capacity"),
    ]
    for side in ("up", "lo")
}

#: Columns every table has, costed or not; input, emission and credit columns vary.
COLUMNS = [
    "technology",
    "mode",
    "year",
    "capital",
    "fix",
    "var",
    "inputs",
    "emissions",
    "relation_cost",
    "gross",
    "byproduct_credit",
    "net",
    "capital_model",
    "net_model",
    "product_per_activity",
    "relations",
    "bounds",
    "note",
]


class NotCostedError(Exception):
    """A route that cannot be costed: missing price or sub-annual time slices."""


#: Prefix of the detail columns that come before each total.
PARTS_OF = {"inputs": "in_", "emissions": "em_", "byproduct_credit": "out_"}
PARTS = tuple(PARTS_OF.values())

#: Note for a producing technology without investment cost in the period.
NOT_COSTED = "no inv_cost for this vintage; not costed"

#: Note for a technology producing in the period only from earlier vintages.
OLD_VINTAGES = "produces only from earlier vintages; not costed"


def open_readonly(
    mp: "ixmp.Platform", model: str, scenario: str, version: int
) -> "message_ix.Scenario":
    """Open a solved scenario version for reading only.

    The object is built through :class:`ixmp.TimeSeries`, so message_ix's
    ``initialize`` step is skipped: it can check out a scenario, a solved one
    included, and so lock it until the platform is closed. ``par``, ``var`` and
    ``set`` reads work. On message-jdbc-pg, opening and reading a solved
    version this way left ``is_locked`` at 0 throughout (checked 2026-12-07). A
    locked version is refused rather than read.
    """
    import ixmp
    import message_ix

    info = mp.scenario_list(model=model, scen=scenario, default=False)
    info = info[info["version"].astype(int) == int(version)]
    if len(info) != 1:
        raise ValueError(f"{model}/{scenario}#{version}: not found")
    row = info.iloc[0]
    if bool(row["is_locked"]):
        raise RuntimeError(
            f"{model}/{scenario}#{version} is locked by {row['lock_user']} since "
            f"{row['lock_date']}; not opening. If no process of that user still "
            "holds it, the lock is stale and only its owner should release it."
        )

    scen = message_ix.Scenario.__new__(message_ix.Scenario)
    ixmp.TimeSeries.__init__(scen, mp, model, scenario, version=int(version))
    if not scen.has_solution():
        raise ValueError(f"{model}/{scenario}#{version} has no solution")
    return scen


def load(
    scen: "message_ix.Scenario",
    commodity: str,
    level: str,
    node: str,
    years: list[int],
) -> dict[str, pd.DataFrame]:
    """Read the items :func:`levelised_cost` needs for one product and node."""
    years = sorted({int(y) for y in years})
    first = int(scen.firstmodelyear)
    periods = {int(y) for y in scen.set("year")}
    bad = [y for y in years if y not in periods or y < first]
    if bad:
        raise ValueError(
            f"years {bad} are not model periods of {scen.scenario}#{scen.version} "
            f"(first model year {first})"
        )
    producers = scen.par(
        "output",
        filters={
            "commodity": [commodity],
            "level": [level],
            "node_loc": [node],
            "year_act": years,
        },
    )
    technologies = sorted(set(producers["technology"]))
    if not technologies:
        raise ValueError(f"no technology outputs {commodity}@{level} in {node}")

    data = {
        name: scen.par(
            name,
            filters={"technology": technologies, "node_loc": [node], year_dim: years},
        )
        for name, year_dim in (TECH_ITEMS | BOUND_ITEMS).items()
    }
    relations = sorted(set(data["relation_activity"]["relation"]))
    for name in ("relation_cost", "relation_upper", "relation_lower"):
        data[name] = (
            scen.par(name, filters={"relation": relations})
            if relations
            else pd.DataFrame(columns=["relation", "node_rel", "year_rel", "value"])
        )
    commodities = sorted(
        set(data["input"]["commodity"]) | set(data["output"]["commodity"])
    )
    data["PRICE_COMMODITY"] = scen.var(
        "PRICE_COMMODITY", filters={"commodity": commodities, "year": years}
    )
    data["PRICE_EMISSION"] = scen.var("PRICE_EMISSION", filters={"year": years})
    data["interestrate"] = scen.par("interestrate", filters={"year": years})
    data["duration_period"] = scen.par("duration_period", filters={"year": years})
    data["emission_scaling"] = scen.par("emission_scaling")
    data["tax_emission"] = scen.par("tax_emission")
    data["bound_emission"] = scen.par("bound_emission")
    data["cat_emission"] = scen.set("cat_emission")
    data["cat_year"] = scen.set("cat_year")
    data["cat_tec"] = scen.set("cat_tec", filters={"technology": technologies})
    data["map_spatial_hierarchy"] = scen.set("map_spatial_hierarchy")
    data["ACT"] = scen.var(
        "ACT",
        filters={"technology": technologies, "node_loc": [node], "year_act": years},
    )
    data["CAP_NEW"] = scen.var(
        "CAP_NEW",
        filters={"technology": technologies, "node_loc": [node], "year_vtg": years},
    )
    return data


def crf(rate: float, lifetime: float) -> float:
    """Capital recovery factor, as the model annualises investment."""
    if rate < 0 or lifetime <= 0:
        raise ValueError(
            f"CRF needs rate >= 0 and lifetime > 0, got {rate}, {lifetime}"
        )
    if rate == 0:
        return 1 / lifetime
    growth = (1 + rate) ** lifetime
    return rate * growth / (growth - 1)


def _one(df: pd.DataFrame, what: str, default: float | None = None) -> float:
    """The single value of a filtered frame.

    Several values are an error; none is an error unless a `default` is given.
    """
    values = df["value"].dropna().unique()
    if len(values) == 0 and default is not None:
        return default
    if len(values) != 1:
        raise ValueError(f"{what}: expected one value, found {len(values)}")
    return float(values[0])


def _ancestors(hierarchy: pd.DataFrame, node: str) -> list[str]:
    """`node` and every node above it in the spatial hierarchy.

    Only a single chain of parents is handled; a node with several is refused.
    """
    links = hierarchy.loc[
        hierarchy["node"] != hierarchy["node_parent"], ["node", "node_parent"]
    ].drop_duplicates()
    parents = links.groupby("node")["node_parent"].agg(list).to_dict()
    result = [node]
    while result[-1] in parents:
        above = parents[result[-1]]
        if len(above) > 1:
            raise ValueError(f"{result[-1]} has several parents {above}; not handled")
        if above[0] in result:
            raise ValueError(f"cycle in map_spatial_hierarchy above {node}")
        result.append(above[0])
    return result


def _commodity_price(
    prices: pd.DataFrame, commodity: str, level: str, node: str, year: int, what: str
) -> float:
    row = prices[
        (prices["commodity"] == commodity)
        & (prices["level"] == level)
        & (prices["node"] == node)
        & (prices["year"].astype(int) == year)
        & (prices["time"] == "year")
    ]
    if len(row) != 1:
        # A missing shadow price is not a free commodity: a zero price is stored, as
        # a row of about 5e-324.
        raise NotCostedError(
            f"{what}: {len(row)} PRICE_COMMODITY rows for {commodity}@{level} "
            f"at {node} in {year}"
        )
    return float(row["lvl"].iloc[0])


def _scaling(data: dict[str, pd.DataFrame], emission: str) -> dict[str, float]:
    """Nonzero ``emission_scaling`` of `emission` by type, as the model reads it.

    For a type in ``cat_emission`` a missing or zero value is 1, because GAMS cannot
    tell the two apart. A negative value, which would turn the upper bound read from
    ``PRICE_EMISSION`` into a lower one, is refused.
    """
    cat = data["cat_emission"]
    members = set(cat.loc[cat["emission"] == emission, "type_emission"])
    explicit = data["emission_scaling"]
    explicit = explicit[explicit["emission"] == emission]
    result = dict.fromkeys(members, 1.0)
    for t, value in zip(explicit["type_emission"], explicit["value"].astype(float)):
        if value < 0:
            raise ValueError(f"negative emission_scaling {value} of {emission} in {t}")
        if value > 0:
            result[t] = value
    return result


def emission_price(
    data: dict[str, pd.DataFrame], technology: str, node: str, emission: str, year: int
) -> tuple[float, set[str]]:
    """Shadow price of one unit of `emission` from `technology` at `node`, and why it
    may not be exact.

    The model charges an emission through its own accounting equation at `node` and
    every node above it, for every ``type_tec`` holding the technology. The marginal
    of each is the sum, over the emission types containing the emission, of its
    ``emission_scaling`` times the type's ``tax_emission`` and the dual of the type's
    ``bound_emission``. Bound duals are not stored, so where no bound on a type
    containing the emission is in force the price is computed from the taxes, and is
    exact.

    Where one is in force the price is read from ``PRICE_EMISSION``. As message_ix 3.10
    and later compute it, a type's price is the largest member marginal divided by
    that member's scaling, so price times
    scaling is an upper bound on this emission's marginal; a type without a price row
    has every member marginal at 0. The smallest reading is used and flagged
    "upper". A reading below the tax charge means the stored prices disagree with
    the taxes; it is flagged "below tax" and the charge is used, which under a cap
    is only a lower bound on the price ("lower"). Taxes must not be negative.
    """
    scaling = _scaling(data, emission)
    if not scaling:
        return 0.0, set()
    cat = data["cat_emission"]
    members = set(cat.loc[cat["emission"] == emission, "type_emission"])
    cat_year = data["cat_year"]
    type_years = set(
        cat_year.loc[cat_year["year"].astype(int) == year, "type_year"].astype(str)
    )
    # message_ix maps every technology to type_tec "all" for the solve; the platform
    # does not store that mapping in cat_tec.
    type_tecs = set(
        data["cat_tec"].loc[data["cat_tec"]["technology"] == technology, "type_tec"]
    ) | {"all"}
    prices = data["PRICE_EMISSION"]
    prices = prices[prices["year"].astype(int) == year]

    def in_force(name: str, n: str, type_tec: str) -> pd.DataFrame:
        df = data[name]
        return df[
            (df["node"] == n)
            & (df["type_tec"] == type_tec)
            & df["type_year"].astype(str).isin(type_years)
        ]

    total, flags = 0.0, set()
    for n in _ancestors(data["map_spatial_hierarchy"], node):
        for type_tec in sorted(type_tecs):
            where = f"{technology} {emission} at {n}, {type_tec}, {year}"
            level = prices[(prices["node"] == n) & (prices["type_tec"] == type_tec)]
            level = level.set_index("type_emission")["lvl"]
            readings = {t: float(level.get(t, 0.0)) * scaling[t] for t in members}
            tax = in_force("tax_emission", n, type_tec)
            if (tax["value"].astype(float) < 0).any():
                raise ValueError(f"{where}: negative tax_emission not handled")
            charge = sum(
                scaling.get(t, 0.0) * float(v)
                for t, v in zip(tax["type_emission"], tax["value"])
            )
            capped = (
                in_force("bound_emission", n, type_tec)["type_emission"]
                .isin(members)
                .any()
            )
            low = {
                t: r
                for t, r in readings.items()
                if r < charge - RTOL * max(abs(charge), 1.0)
            }
            if low:
                log.warning(
                    f"{where}: PRICE_EMISSION readings {low} are below the tax charge "
                    f"{charge}; using the tax charge"
                )
                flags.add("below tax")
            if capped and not low:
                total += min(readings.values())
                flags.add("upper")
            else:
                # Under a cap with readings below the charge, the charge is still a
                # lower bound on the price: bound duals are not negative.
                total += charge
                if capped:
                    flags.add("lower")
    return total, flags


def _relations(
    data: dict[str, pd.DataFrame], technology: str, mode: str, year: int
) -> tuple[float, str]:
    """Relation cost in the period, and the relations with a bound or a cost."""
    rel = data["relation_activity"]
    rel = rel[
        (rel["technology"] == technology)
        & (rel["mode"] == mode)
        & (rel["year_act"].astype(int) == year)
        & (rel["value"] != 0)
    ]
    keys = ["relation", "node_rel", "year_rel"]

    def indexed(name: str) -> pd.Series:
        df = data[name]
        return pd.Series(
            df["value"].to_numpy(dtype=float),
            index=pd.MultiIndex.from_arrays(
                [df["relation"], df["node_rel"], df["year_rel"].astype(int)]
            ),
            dtype=float,
        )

    cost_of = indexed("relation_cost")
    held = set(cost_of.index) | set(indexed("relation_upper").index)
    held |= set(indexed("relation_lower").index)
    cost = 0.0
    listed = set()
    for r in rel[keys + ["value"]].itertuples(index=False):
        key = (r.relation, r.node_rel, int(r.year_rel))
        if key in held:
            listed.add(f"{r.relation}@{int(r.year_rel)}")
        if int(r.year_rel) == year:
            cost += r.value * float(cost_of.get(key, 0.0))
    return cost, ", ".join(sorted(listed))


def _at(
    data: dict[str, pd.DataFrame], name: str, year: int, dim: str = "year_act"
) -> pd.DataFrame:
    """Rows of `name` for `year`; for vintaged items, the plant built that year."""
    df = data[name]
    df = df[df[dim].astype(int) == year]
    if "year_vtg" in df.columns:
        df = df[df["year_vtg"].astype(int) == year]
    return df


def _flows(
    flows: pd.DataFrame,
    prices: pd.DataFrame,
    node_col: str,
    prefix: str,
    year: int,
    where: str,
) -> dict[str, float]:
    """Coefficient times price for each flow, by commodity."""
    result: dict[str, float] = {}
    for r in flows.itertuples():
        value = r.value * _commodity_price(
            prices, r.commodity, r.level, getattr(r, node_col), year, where
        )
        key = f"{prefix}{r.commodity}"
        result[key] = result.get(key, 0.0) + value
    return result


def _annual_only(data: dict[str, pd.DataFrame], tech: str, where: str) -> None:
    """Refuse a technology with sub-annual time slices in any item read for it."""
    for name in TECH_ITEMS:
        df = data[name]
        df = df[df["technology"] == tech]
        for column in (c for c in df.columns if c.startswith("time")):
            if (df[column] != "year").any():
                raise NotCostedError(
                    f"{where}: sub-annual time slices in {name} are not handled"
                )


def _bounds(data: dict[str, pd.DataFrame], tech: str, mode: str, year: int) -> str:
    """Bounds, growth and initial limits set on the technology in the period."""
    names = []
    for name, dim in BOUND_ITEMS.items():
        df = data[name]
        df = df[(df["technology"] == tech) & (df[dim].astype(int) == year)]
        if "mode" in df.columns:
            df = df[df["mode"].isin([mode, "all"])]
        if len(df):
            names.append(name)
    return ", ".join(names)


def _plant(
    data: dict[str, pd.DataFrame], tech: str, mode: str, year: int, where: str
) -> dict[str, float]:
    """Capital, fixed and variable cost per unit of activity."""
    rate = _one(
        data["interestrate"][data["interestrate"]["year"].astype(int) == year],
        f"interestrate {year}",
    )
    duration = _one(
        data["duration_period"][data["duration_period"]["year"].astype(int) == year],
        f"duration_period {year}",
    )
    mine = "technology == @tech"
    life = _one(
        _at(data, "technical_lifetime", year, "year_vtg").query(mine),
        f"{where} technical_lifetime",
    )
    inv = _one(_at(data, "inv_cost", year, "year_vtg").query(mine), f"{where} inv_cost")
    build = _one(
        _at(data, "construction_time", year, "year_vtg").query(mine),
        f"{where} construction_time",
        0.0,
    )
    cf = _one(
        _at(data, "capacity_factor", year).query(mine),
        f"{where} capacity_factor",
        1.0,
    )
    operation = _one(
        _at(data, "operation_factor", year).query(mine),
        f"{where} operation_factor",
        1.0,
    )
    fix = _one(_at(data, "fix_cost", year).query(mine), f"{where} fix_cost", 0.0)
    var = _one(
        _at(data, "var_cost", year).query(mine + " and mode == @mode"),
        f"{where} var_cost",
        0.0,
    )
    if cf == 0:
        raise NotCostedError(f"{where}: capacity_factor 0, the plant cannot run")
    # GAMS reads an explicit 0 operation_factor as missing, so as 1, and applies it
    # only below 1.
    output_per_capacity = cf * min(1.0, operation or 1.0)
    capital = inv * (1 + rate) ** build * crf(rate, life) / output_per_capacity
    # The model counts a period's new capacity as installed from the period's start
    # and books its investment over the period's years (df_period), so the price
    # carries the annuity scaled by the present value of that delay.
    delay = (1 - (1 + rate) ** -duration) / (rate * duration) if rate else 1.0
    return {
        "capital": capital,
        "fix": fix / output_per_capacity,
        "var": var,
        "capital_model": capital * delay,
    }


def _emission_note(flagged: dict[tuple[str, str], float]) -> str:
    """Note on emission prices that are not exact, from (flag, emission): factor.

    Under a cap the price is a bound, usually an upper one; with a negative factor (a
    credit) the direction on the cost reverses.
    """
    notes = []
    # True where the term overstates the cost: an upper-bound price on a positive
    # factor, or a lower-bound price on a negative one.
    capped: dict[str, set[bool]] = {}
    for (flag, e), f in flagged.items():
        if flag in ("upper", "lower"):
            capped.setdefault(e, set()).add((f > 0) == (flag == "upper"))
    if capped:
        signs = set().union(*capped.values())
        what = (
            "upper bounds"
            if signs == {True}
            else "lower bounds"
            if signs == {False}
            else "not bounded either way"
        )
        notes.append(
            f"gross and net are {what}: emission cap in force on "
            + ", ".join(sorted(capped))
        )
    low = sorted(e for flag, e in flagged if flag == "below tax")
    if low:
        notes.append(
            f"PRICE_EMISSION below the tax charge on {', '.join(low)}; charge used"
        )
    return "; ".join(notes)


def _cost_row(
    data: dict[str, pd.DataFrame],
    tech: str,
    mode: str,
    units: float,
    commodity: str,
    level: str,
    node: str,
    year: int,
) -> dict:
    """All cost terms of one technology and mode, per unit of product."""
    where = f"{tech} {mode} {year}"
    if units <= 0:
        raise ValueError(f"{where}: product output {units} per unit of activity")
    _annual_only(data, tech, where)
    prices = data["PRICE_COMMODITY"]
    row: dict = {"technology": tech, "mode": mode, "year": year}
    row.update(_plant(data, tech, mode, year, where))

    mine = "technology == @tech and mode == @mode"
    inputs = _flows(
        _at(data, "input", year).query(mine), prices, "node_origin", "in_", year, where
    )
    row.update(inputs)
    row["inputs"] = sum(inputs.values())

    emissions: dict[str, float] = {}
    flagged: dict[tuple[str, str], float] = {}
    for r in _at(data, "emission_factor", year).query(mine).itertuples():
        if r.value != 0:
            price, flags = emission_price(data, tech, node, r.emission, year)
            for flag in flags:
                flagged[(flag, r.emission)] = r.value
            if price != 0:
                key = f"em_{r.emission}"
                emissions[key] = emissions.get(key, 0.0) + r.value * price
    row.update(emissions)
    row["emissions"] = sum(emissions.values())

    row["relation_cost"], relations = _relations(data, tech, mode, year)
    row["gross"] = sum(
        row[k]
        for k in ("capital", "fix", "var", "inputs", "emissions", "relation_cost")
    )

    others = _at(data, "output", year).query(mine)
    others = others[
        ~(
            (others["commodity"] == commodity)
            & (others["level"] == level)
            & (others["node_dest"] == node)
        )
    ]
    credits = _flows(others, prices, "node_dest", "out_", year, where)
    row.update(credits)
    row["byproduct_credit"] = sum(credits.values())
    row["net"] = row["gross"] - row["byproduct_credit"]
    row["net_model"] = row["net"] - row["capital"] + row["capital_model"]

    row = {k: v / units if isinstance(v, float) else v for k, v in row.items()}
    row.update(
        product_per_activity=units,
        relations=relations,
        bounds=_bounds(data, tech, mode, year),
        note=_emission_note(flagged),
    )
    return row


def levelised_cost(
    data: dict[str, pd.DataFrame],
    commodity: str,
    level: str,
    node: str,
    year: int,
) -> pd.DataFrame:
    """Cost table for one period, one row per technology and mode.

    A producer that cannot be costed gets a row with only its activity and the reason
    in ``note``. Without a price for the product itself, this raises.
    """
    year = int(year)
    output = data["output"]
    output = output[
        (output["year_act"].astype(int) == year)
        & (output["commodity"] == commodity)
        & (output["level"] == level)
        & (output["node_dest"] == node)
    ]
    current = output[output["year_vtg"].astype(int) == year]
    with_capital = set(_at(data, "inv_cost", year, "year_vtg")["technology"])

    rows = []
    for tech, mode in sorted(set(zip(output["technology"], output["mode"]))):
        bare = {"technology": tech, "mode": mode, "year": year}
        prod = current[(current["technology"] == tech) & (current["mode"] == mode)]
        if prod.empty:
            rows.append(bare | {"note": OLD_VINTAGES})
        elif tech not in with_capital:
            rows.append(bare | {"note": NOT_COSTED})
        else:
            units = float(prod["value"].sum())
            try:
                rows.append(
                    _cost_row(data, tech, mode, units, commodity, level, node, year)
                )
            except NotCostedError as e:
                log.warning(f"Not costed: {e}")
                rows.append(bare | {"note": f"not costed: {e}"})
    if not rows:
        raise ValueError(f"no technology outputs {commodity}@{level} in {year}")

    result = pd.DataFrame(rows)
    missing = [c for c in COLUMNS if c not in result.columns]
    result = result.reindex(columns=list(result.columns) + missing)
    try:
        result["product_price"] = _commodity_price(
            data["PRICE_COMMODITY"], commodity, level, node, year, "product"
        )
    except NotCostedError as e:
        raise ValueError(str(e)) from None
    act = data["ACT"]
    act = act[act["year_act"].astype(int) == year]
    act = act.groupby(["technology", "mode"])["lvl"].sum()
    result["activity"] = [
        float(act.get((t, m), 0.0))
        for t, m in zip(result["technology"], result["mode"])
    ]
    new = data["CAP_NEW"]
    new = new[new["year_vtg"].astype(int) == year].groupby("technology")["lvl"].sum()
    result["new_capacity"] = result["technology"].map(new).fillna(0.0)
    return order_columns(result)


def cost_table(
    data: dict[str, pd.DataFrame],
    commodity: str,
    level: str,
    node: str,
    years: list[int],
    unit: str,
) -> pd.DataFrame:
    """:func:`levelised_cost` for each of `years`, in one table labelled `unit`."""
    tables = [levelised_cost(data, commodity, level, node, y) for y in years]
    return order_columns(pd.concat(tables).assign(unit=unit))


def order_columns(table: pd.DataFrame) -> pd.DataFrame:
    """Columns in a fixed order, each group of detail next to its total."""
    detail = {p: sorted(c for c in table.columns if c.startswith(p)) for p in PARTS}
    order = []
    for c in COLUMNS + ["product_price", "activity", "new_capacity", "unit"]:
        order += detail.get(PARTS_OF.get(c, ""), []) + [c]
    order = [c for c in order if c in table.columns]
    return table[order + [c for c in table.columns if c not in order]]


def _merge_identical_modes(table: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    """One row per technology where all its modes cost the same, else one per mode.

    Adds a `label` column; activity of merged modes is summed.
    """
    rows = []
    for (tech, year), group in table.groupby(["technology", "year"], sort=False):
        values = group[columns].fillna(0.0)
        spread = (values.max() - values.min()).abs().max()
        if len(group) > 1 and spread <= 1e-9 * max(1.0, values.abs().max().max()):
            row = group.iloc[0].copy()
            row["activity"] = group["activity"].sum()
            row["label"] = f"{tech} ({len(group)} modes)"
            rows.append(row.to_frame().T)
        else:
            rows.append(group.assign(label=group["technology"] + " " + group["mode"]))
    result = pd.concat(rows, ignore_index=True)
    return result.astype({c: float for c in columns + ["activity", "product_price"]})


def plot(table: pd.DataFrame, title: str, unit: str, path: "Path") -> None:
    """Bars of `gross` by component, a diamond at `net_model`, one per period.

    Input and emission costs are shown per commodity and per emission; components
    below zero extend left of zero. Rows that were not costed are left out.
    """
    import matplotlib.pyplot as plt

    if "gross" not in table.columns or table["gross"].isna().all():
        raise ValueError("no costed technology to plot")
    table = table[table["gross"].notna()]
    detail = sorted(c for c in table.columns if c.startswith(("in_", "em_")))
    components = ["capital", "fix", "var"] + detail + ["relation_cost"]
    gap = (table[components].fillna(0.0).sum(axis=1) - table["gross"]).abs().max()
    scale = max(1.0, table["gross"].abs().max())
    if gap > 1e-6 * scale:
        raise ValueError(f"components miss the gross cost by {gap}")
    components = [c for c in components if table[c].abs().max() > 1e-6 * scale]

    labels = {
        "capital": "Capital",
        "fix": "Fixed O&M",
        "var": "Variable O&M",
        "relation_cost": "Relation cost",
    }
    cmap = plt.get_cmap("tab20")
    palette = [cmap(i) for i in list(range(0, 20, 2)) + list(range(1, 20, 2))]
    colours = {name: palette[i % len(palette)] for i, name in enumerate(components)}
    values = table[components].fillna(0.0)
    low = min(
        0.0,
        values.clip(upper=0).sum(axis=1).min(),
        table["net_model"].min(),
        table["product_price"].min(),
    )
    high = max(
        values.clip(lower=0).sum(axis=1).max(),
        table["net_model"].max(),
        table["product_price"].max(),
    )
    span = high - low
    years = sorted(table["year"].unique())
    table = _merge_identical_modes(table, components + ["net_model", "gross"])
    order = table.sort_values("gross")["label"].drop_duplicates().tolist()

    fig, axes = plt.subplots(
        1,
        len(years),
        sharey=True,
        squeeze=False,
        figsize=(5.5 * len(years), max(3.5, 1.2 + 0.45 * len(order))),
    )
    for ax, year in zip(axes[0], years):
        data = table[table["year"] == year].set_index("label").reindex(order)
        pos = pd.Series(0.0, index=data.index)
        neg = pd.Series(0.0, index=data.index)
        for name in components:
            value = data[name].fillna(0.0)
            if name in labels:
                label = labels[name]
            elif name.startswith("in_"):
                label = f"{name[3:]} input"
            else:
                label = f"{name[3:]} emission"
            ax.barh(
                range(len(order)),
                value.abs(),
                left=pos.where(value >= 0, neg + value),
                height=0.62,
                color=colours[name],
                label=label,
            )
            pos = pos + value.clip(lower=0)
            neg = neg + value.clip(upper=0)
        ax.scatter(
            data["net_model"],
            range(len(order)),
            marker="D",
            s=50,
            color="black",
            zorder=3,
            label="Net of by-product credits, capital as the model prices it",
        )
        price = table.loc[table["year"] == year, "product_price"].iloc[0]
        ax.axvline(
            price,
            color="black",
            linestyle="--",
            linewidth=1,
            zorder=1,
            label="Product price in the model",
        )
        for i, (cost, act) in enumerate(zip(data["gross"], data["activity"])):
            if pd.notna(cost):
                ax.annotate(
                    f"{cost:.0f} ({act:.2f})",
                    (max(pos.iloc[i], data["net_model"].iloc[i]), i),
                    xytext=(8, 0),
                    textcoords="offset points",
                    va="center",
                    fontsize=8,
                )
        ax.set_title(f"{year} (price {price:.0f})")
        ax.set_xlabel(unit)
        ax.set_xlim(low - 0.05 * span, high + 0.3 * span)
        ax.set_yticks(range(len(order)), order)
    handles, names = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, names, loc="lower center", ncol=4, frameon=False, fontsize=8)
    fig.suptitle(
        f"{title}\nsingle period at that period's prices; bar: gross cost; "
        "in brackets: activity in that period"
    )
    fig.tight_layout(rect=(0, 0.12, 1, 1))
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=200)
    plt.close(fig)
