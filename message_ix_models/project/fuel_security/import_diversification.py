# -*- coding: utf-8 -*-
"""Soft import-diversification penalty for bilateral gas and oil trade.

Without it, the LP sends each importer's gas through its single cheapest route (e.g.
FSU pipelines supplying ~100% of WEU/EEU gas by 2060). This adds, for one fuel (see
:data:`FUELS`) and every importer j, exporter i, model year and tier k, a relation

    ACT(i->j) - s_k * BASE(j) - SLACK(i, j, k) <= 0

where ACT(i->j) is i's exports of the fuel to j (all its trade routes, e.g. pipeline
+ LNG for gas) and BASE(j) is, with basis="imports" (default), j's total imports of
the fuel, or with basis="supply", j's total supply: domestic extraction + all
imports - j's own exports.
SLACK(i, j, k) is the activity of a slack technology with var_cost c_k, so every GWa
that route i->j supplies above s_k of j's supply costs c_k (USD/kWa) relative to
buying that GWa elsewhere. Tiers add up: above s_3 an extra GWa costs c_1 + c_2 + c_3.
The penalty is soft, so shocks (bounds on routes) always stay feasible.

c_k is either a fixed USD/kWa per tier, or a fraction f_k of the importer's price of the
fuel: c_k(j, y) = f_k * PRICE_COMMODITY(j, y) of the fuel's delivered commodity (see
:data:`FUELS`), read from a solved reference scenario (see :func:`importer_prices`).
A price-based penalty scales with the value of the fuel, so the same fractions weigh
the same for gas and oil, and track regional and future price differences.

Written out as relation_activity coefficients at node_rel = j (relation_upper = 0):
    i's routes to j:                1 - s_k
    other exporters' routes to j:   -s_k
    j's domestic extraction:        -s_k   (basis="supply" only)
    j's own export routes:          +s_k   (basis="supply" only)
    slack technology at j:          -1
"""
import logging
import re

import message_ix
import pandas as pd

log = logging.getLogger(__name__)

# (threshold share, penalty in USD/kWa) per tier
DEFAULT_TIERS = [(0.40, 25.0), (0.55, 50.0), (0.70, 100.0)]

# Per fuel: bilateral trade technologies (<prefix>_exp_<importer suffix>), the
# domestic extraction technologies used by basis="supply", and the (commodity, level)
# whose PRICE_COMMODITY is the importer's price of the fuel (the level imports are
# delivered to). "oil" is crude; the oil products have domestic=None (their domestic
# supply is refinery output, not extraction), so they support basis="imports" only.
FUELS = {
    "gas": {"routes": ("gas_piped", "LNG_shipped"), "domestic": r"^gas_extr_\d+$",
            "price": ("gas", "secondary")},
    "oil": {"routes": ("crudeoil_piped", "crudeoil_shipped"),
            "domestic": r"^oil_extr_\d+$", "price": ("crudeoil", "secondary")},
    "foil": {"routes": ("foil_piped", "foil_shipped"), "domestic": None,
             "price": ("fueloil", "secondary")},
    "loil": {"routes": ("loil_piped", "loil_shipped"), "domestic": None,
             "price": ("lightoil", "secondary")},
}

SLACK_LEVEL = "dummy_slack"


def _slack_commodity(fuel: str) -> str:
    return f"{fuel}_share_slack"


def _suffix(node: str) -> str:
    return node.split("_")[-1].lower()


def _relation_name(fuel: str, exporter: str, importer: str, tier: int) -> str:
    return f"{fuel}_share_{_suffix(exporter)}_{_suffix(importer)}_t{tier}"


def _slack_tec(fuel: str, exporter: str, tier: int) -> str:
    return f"{fuel}_share_slack_{_suffix(exporter)}_t{tier}"


def _tec_modes(scenario: message_ix.Scenario, years: list[int], fuel: str) -> pd.DataFrame:
    """(node_loc, technology, mode, year_act) of `fuel`'s routes and domestic extraction.

    Taken from the scenario's output parameter, so only technologies that exist are
    used. Adds `importer` (destination of a route, NaN for extraction) and `kind`.
    """
    route_prefixes = tuple(f"{p}_exp_" for p in FUELS[fuel]["routes"])
    # A pattern that matches nothing when the fuel has no domestic technologies
    domestic_pattern = FUELS[fuel]["domestic"] or r"(?!)"
    techs = [t for t in scenario.set("technology")
             if t.startswith(route_prefixes) or re.match(domestic_pattern, t)]
    out = scenario.par("output", filters={"technology": techs, "year_act": years})
    out = out[["node_loc", "technology", "mode", "year_act", "node_dest"]].drop_duplicates()

    is_route = ~out["technology"].str.match(domestic_pattern)
    out["kind"] = "domestic"
    out.loc[is_route, "kind"] = "route"
    out["importer"] = None
    out.loc[is_route, "importer"] = out.loc[is_route, "node_dest"]
    # One row per tec/mode/year: vintages collapse since relation_activity has no year_vtg
    return out.drop(columns="node_dest").drop_duplicates()


def importer_prices(scenario: message_ix.Scenario, fuel: str, nodes: list[str],
                    years: list[int]) -> pd.DataFrame:
    """Price of `fuel` at each importer and year, from a solved `scenario`.

    Reads PRICE_COMMODITY of the fuel's (commodity, level) in :data:`FUELS`, in the
    scenario's own unit (USD_2010/kWa in MESSAGEix-GLOBIOM, the var_cost unit). A
    missing or non-positive price is filled with the mean over the other nodes in that
    year, then from the nearest year of the same node.

    Returns:
        Columns node_loc, year_act, price: one row per node and year.
    """
    if not scenario.has_solution():
        raise ValueError(f"{scenario.model}/{scenario.scenario} has no solution; a "
                         "solved scenario is needed for price-based penalties")
    commodity, level = FUELS[fuel]["price"]
    p = scenario.var("PRICE_COMMODITY", filters={"commodity": [commodity],
                                                 "level": [level]})
    if p.empty:
        raise ValueError(f"No PRICE_COMMODITY for {commodity}/{level} in "
                         f"{scenario.model}/{scenario.scenario}")
    p = p[p["time"] == "year"] if "time" in p.columns else p
    wide = (p.assign(year=p["year"].astype(int))
            .pivot_table(index="node", columns="year", values="lvl", aggfunc="mean")
            .reindex(index=nodes, columns=years))
    wide = wide.where(wide > 0)
    missing = wide.isna()
    if missing.any().any():
        log.warning(f"{fuel}: filling {int(missing.sum().sum())} missing/non-positive "
                    f"{commodity}/{level} prices at "
                    f"{sorted(wide.index[missing.any(axis=1)])}")
        wide = wide.apply(lambda col: col.fillna(col.mean()))  # other nodes, same year
        wide = wide.ffill(axis=1).bfill(axis=1)  # same node, nearest year
    if wide.isna().any().any():
        raise ValueError(f"No usable {commodity}/{level} price for {fuel} in some years")
    return (wide.rename_axis(index="node_loc", columns="year_act")
            .stack().rename("price").reset_index())


def _node_prices(prices: pd.DataFrame, node: str, years: list[int], fuel: str):
    """Array of `node`'s price in each of `years`, from :func:`importer_prices`."""
    p = prices[prices["node_loc"] == node].set_index("year_act")["price"].reindex(years)
    if p.isna().any():
        raise ValueError(f"No {fuel} price for {node} in years "
                         f"{list(p.index[p.isna()])}")
    return p.to_numpy()


def build_diversification(scenario: message_ix.Scenario,
                          tiers: list[tuple[float, float]] = DEFAULT_TIERS,
                          importers: list[str] | None = None,
                          basis: str = "imports",
                          fuel: str = "gas",
                          prices: pd.DataFrame | None = None,
                          ) -> dict[str, pd.DataFrame]:
    """Build the relation and slack-technology data (does not modify `scenario`).

    Args:
        tiers: (threshold share, penalty) per tier. The penalty is in USD/kWa, or a
            fraction of the importer's price of the fuel if `prices` is given.
        prices: From :func:`importer_prices` (node_loc, year_act, price). If given,
            tier k at importer j in year y costs penalty_k * price(j, y).
        importers: Nodes to apply it to. Default: every node with an incoming route.
        basis: Denominator of the share. "imports": the importer's total imports of
            the fuel. "supply": imports + domestic extraction - the importer's exports.
        fuel: A key of :data:`FUELS`: "gas", "oil" (crude), "foil" or "loil".

    Returns:
        Dict of parameter name -> data, plus "relation" and "technology" set members.
    """
    if basis not in ("imports", "supply"):
        raise ValueError(f"basis must be 'imports' or 'supply', not {basis!r}")
    if fuel not in FUELS:
        raise ValueError(f"fuel must be one of {sorted(FUELS)}, not {fuel!r}")
    if basis == "supply" and FUELS[fuel]["domestic"] is None:
        raise ValueError(f"basis='supply' is not available for {fuel!r} (no domestic "
                         "extraction technologies); use basis='imports'")
    fmy = scenario.firstmodelyear
    years = sorted(int(y) for y in scenario.set("year") if int(y) >= fmy)
    tm = _tec_modes(scenario, years, fuel)
    routes = tm[tm["kind"] == "route"]
    domestic = tm[tm["kind"] == "domestic"]
    if routes.empty:
        raise ValueError(f"No {fuel} trade routes {FUELS[fuel]['routes']} in the scenario")

    if importers is None:
        importers = sorted(routes["importer"].unique())

    var_unit = scenario.par("var_cost", filters={"technology": ["LNG_regas"]})
    var_unit = var_unit["unit"].iloc[0] if len(var_unit) else "-"

    rel_rows, slack_rows = [], []
    for j in importers:
        into_j = routes[routes["importer"] == j]
        dom_j = domestic[domestic["node_loc"] == j]
        exp_j = routes[routes["node_loc"] == j]
        price_j = 1.0 if prices is None else _node_prices(prices, j, years, fuel)
        for i in sorted(into_j["node_loc"].unique()):
            for k, (share, cost) in enumerate(tiers, start=1):
                rel = _relation_name(fuel, i, j, k)
                parts = [into_j.assign(value=lambda d: (d["node_loc"] == i) * 1.0 - share)]
                if basis == "supply":
                    parts += [dom_j.assign(value=-share), exp_j.assign(value=share)]
                df = pd.concat(parts)
                df["relation"] = rel
                rel_rows.append(df)
                slack_rows.append(pd.DataFrame({"node_loc": j,
                                                "technology": _slack_tec(fuel, i, k),
                                                "mode": "M1", "year_act": years,
                                                "relation": rel, "value": -1.0,
                                                "cost": cost * price_j}))

    rel_df = pd.concat(rel_rows + [s.drop(columns="cost") for s in slack_rows])
    rel_df = rel_df.merge(
        # node_rel is the importer: the node of the slack technology in each relation
        pd.concat(slack_rows)[["relation", "node_loc"]].drop_duplicates()
        .rename(columns={"node_loc": "node_rel"}),
        on="relation")
    # Routes into j, j's exports and j's extraction are disjoint; sum only defensively
    keys = ["relation", "node_rel", "node_loc", "technology", "mode", "year_act"]
    rel_df = rel_df.groupby(keys, as_index=False)["value"].sum()
    rel_df = rel_df[rel_df["value"] != 0]

    relation_activity = message_ix.make_df(
        "relation_activity", **rel_df.assign(year_rel=rel_df["year_act"]), unit="-")
    upper = rel_df[["relation", "node_rel"]].drop_duplicates()
    relation_upper = message_ix.make_df(
        "relation_upper",
        **upper.merge(pd.DataFrame({"year_rel": years}), how="cross"),
        value=0.0, unit="-")

    slack = pd.concat(slack_rows)[["node_loc", "technology", "mode", "year_act", "cost"]]
    slack = slack.drop_duplicates()
    common = dict(node_loc=slack["node_loc"], technology=slack["technology"],
                  year_vtg=slack["year_act"], year_act=slack["year_act"],
                  mode=slack["mode"], time="year")
    var_cost = message_ix.make_df("var_cost", **common, value=slack["cost"], unit=var_unit)
    # Dummy output so MESSAGE creates ACT for the slack technology (as import_tracking
    # in NAM_boost); its balance is >= 0, so the surplus is harmless.
    output = message_ix.make_df("output", **common, node_dest=slack["node_loc"],
                                commodity=_slack_commodity(fuel), level=SLACK_LEVEL,
                                time_dest="year", value=1.0, unit="GWa")

    return {
        "relation": sorted(rel_df["relation"].unique()),
        "technology": sorted(slack["technology"].unique()),
        "relation_activity": relation_activity,
        "relation_upper": relation_upper,
        "var_cost": var_cost,
        "output": output,
    }


def add_import_diversification(scenario: message_ix.Scenario,
                               tiers: list[tuple[float, float]] = DEFAULT_TIERS,
                               importers: list[str] | None = None,
                               basis: str = "imports",
                               fuel: str = "gas",
                               price_scenario: message_ix.Scenario | None = None,
                               ) -> dict[str, pd.DataFrame]:
    """Add the soft import-diversification penalty for `fuel` to `scenario` (unsolved).

    See the module docstring for the formulation and `build_diversification` for the
    other arguments. Returns the data that was added.

    Args:
        price_scenario: Solved scenario to take importer prices from. If given, the
            second value of each tier is a fraction of that price (see
            :func:`importer_prices`), not USD/kWa.
    """
    prices = None
    if price_scenario is not None:
        fmy = scenario.firstmodelyear
        years = sorted(int(y) for y in scenario.set("year") if int(y) >= fmy)
        if importers is None:
            tm = _tec_modes(scenario, years, fuel)
            nodes = sorted(tm.loc[tm["kind"] == "route", "importer"].unique())
        else:
            nodes = list(importers)
        prices = importer_prices(price_scenario, fuel, nodes, years)
        log.info(f"{fuel} prices from {price_scenario.model}/{price_scenario.scenario} "
                 f"(USD/kWa), mean by year: "
                 f"{prices.groupby('year_act')['price'].mean().round(1).to_dict()}")
    data = build_diversification(scenario, tiers=tiers, importers=importers, basis=basis,
                                 fuel=fuel, prices=prices)
    with scenario.transact(f"Add {fuel} import diversification penalty"):
        scenario.add_set("commodity", _slack_commodity(fuel))
        scenario.add_set("level", SLACK_LEVEL)
        scenario.add_set("technology", data["technology"])
        scenario.add_set("relation", data["relation"])
        for par in ["output", "var_cost", "relation_activity", "relation_upper"]:
            scenario.add_par(par, data[par])

    log.info(f"{fuel} import diversification ({basis} basis, "
             f"{'price-fraction' if prices is not None else 'USD/kWa'} tiers): "
             f"{len(data['relation'])} relations, "
             f"{len(data['relation_activity'])} relation_activity rows, tiers {tiers}")
    return data


def diversification_slack(scenario: message_ix.Scenario,
                          fuels: list[str] | None = None) -> pd.DataFrame:
    """Slack activity and penalty cost by fuel, importer, exporter, tier, year (solved).

    Use this to report the penalty separately from system costs. `fuels` defaults to
    all of :data:`FUELS`.
    """
    prefixes = tuple(f"{f}_share_slack_" for f in (fuels or FUELS))
    act = scenario.var("ACT", filters={"technology": [
        t for t in scenario.set("technology") if t.startswith(prefixes)]})
    if act.empty:
        return act
    cost = scenario.par("var_cost", filters={"technology": act["technology"].unique().tolist()})
    act = act.groupby(["node_loc", "technology", "year_act"], as_index=False)["lvl"].sum()
    act = act.merge(cost[["node_loc", "technology", "year_act", "value"]],
                    on=["node_loc", "technology", "year_act"], how="left")
    act["penalty"] = act["lvl"] * act["value"]
    m = act["technology"].str.extract(r"^([a-z]+)_share_slack_(\w+)_t(\d+)$")
    act["fuel"] = m[0]
    act["exporter"] = "R12_" + m[1].str.upper()
    act["tier"] = m[2].astype(int)
    return act.rename(columns={"node_loc": "importer", "lvl": "slack_gwa"})[
        ["fuel", "importer", "exporter", "tier", "year_act", "slack_gwa", "value",
         "penalty"]]
