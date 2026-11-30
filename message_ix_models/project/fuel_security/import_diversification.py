# -*- coding: utf-8 -*-
"""Soft import-diversification penalty for bilateral gas trade.

Without it, the LP sends each importer's gas through its single cheapest route (e.g.
FSU pipelines supplying ~100% of WEU/EEU gas by 2060). This adds, for every importer
j, exporter i, model year and tier k, a relation

    ACT(i->j) - s_k * BASE(j) - SLACK(i, j, k) <= 0

where ACT(i->j) is i's gas exports to j (pipeline + LNG routes) and BASE(j) is, with
basis="imports" (default), j's total gas imports, or with basis="supply", j's total
natural gas supply: domestic extraction + all gas imports - j's own gas exports.
SLACK(i, j, k) is the activity of a slack technology with var_cost c_k, so every GWa
that route i->j supplies above s_k of j's supply costs c_k (USD/kWa) relative to
buying that GWa elsewhere. Tiers add up: above s_3 an extra GWa costs c_1 + c_2 + c_3.
The penalty is soft, so shocks (bounds on routes) always stay feasible.

Written out as relation_activity coefficients at node_rel = j (relation_upper = 0):
    i's routes to j:                1 - s_k
    other exporters' routes to j:   -s_k
    j's domestic extraction:        -s_k   (basis="supply" only)
    j's own gas export routes:      +s_k   (basis="supply" only)
    slack technology at j:          -1
"""
import logging
import re

import message_ix
import pandas as pd

log = logging.getLogger(__name__)

# (threshold share, penalty in USD/kWa) per tier
DEFAULT_TIERS = [(0.40, 25.0), (0.55, 50.0), (0.70, 100.0)]

# Bilateral gas trade technologies: <prefix>_exp_<importer suffix>
GAS_ROUTE_PREFIXES = ("gas_piped", "LNG_shipped")
DOMESTIC_TEC_PATTERN = r"^gas_extr_\d+$"

SLACK_COMMODITY = "gas_share_slack"
SLACK_LEVEL = "dummy_slack"


def _suffix(node: str) -> str:
    return node.split("_")[-1].lower()


def _relation_name(exporter: str, importer: str, tier: int) -> str:
    return f"gas_share_{_suffix(exporter)}_{_suffix(importer)}_t{tier}"


def _slack_tec(exporter: str, tier: int) -> str:
    return f"gas_share_slack_{_suffix(exporter)}_t{tier}"


def _gas_tec_modes(scenario: message_ix.Scenario, years: list[int]) -> pd.DataFrame:
    """(node_loc, technology, mode, year_act) of gas routes and domestic extraction.

    Taken from the scenario's output parameter, so only technologies that exist are
    used. Adds `importer` (destination of a route, NaN for extraction) and `kind`.
    """
    techs = [t for t in scenario.set("technology")
             if t.startswith(tuple(f"{p}_exp_" for p in GAS_ROUTE_PREFIXES))
             or re.match(DOMESTIC_TEC_PATTERN, t)]
    out = scenario.par("output", filters={"technology": techs, "year_act": years})
    out = out[["node_loc", "technology", "mode", "year_act", "node_dest"]].drop_duplicates()

    is_route = ~out["technology"].str.match(DOMESTIC_TEC_PATTERN)
    out["kind"] = "domestic"
    out.loc[is_route, "kind"] = "route"
    out["importer"] = None
    out.loc[is_route, "importer"] = out.loc[is_route, "node_dest"]
    # One row per tec/mode/year: vintages collapse since relation_activity has no year_vtg
    return out.drop(columns="node_dest").drop_duplicates()


def build_diversification(scenario: message_ix.Scenario,
                          tiers: list[tuple[float, float]] = DEFAULT_TIERS,
                          importers: list[str] | None = None,
                          basis: str = "imports",
                          ) -> dict[str, pd.DataFrame]:
    """Build the relation and slack-technology data (does not modify `scenario`).

    Args:
        tiers: (threshold share, penalty in USD/kWa).
        importers: Nodes to apply it to. Default: every node with an incoming gas route.
        basis: Denominator of the share. "imports": the importer's total gas imports.
            "supply": imports + domestic extraction - the importer's own gas exports.

    Returns:
        Dict of parameter name -> data, plus "relation" and "technology" set members.
    """
    if basis not in ("imports", "supply"):
        raise ValueError(f"basis must be 'imports' or 'supply', not {basis!r}")
    fmy = scenario.firstmodelyear
    years = sorted(int(y) for y in scenario.set("year") if int(y) >= fmy)
    tm = _gas_tec_modes(scenario, years)
    routes = tm[tm["kind"] == "route"]
    domestic = tm[tm["kind"] == "domestic"]

    if importers is None:
        importers = sorted(routes["importer"].unique())

    var_unit = scenario.par("var_cost", filters={"technology": ["LNG_regas"]})
    var_unit = var_unit["unit"].iloc[0] if len(var_unit) else "-"

    rel_rows, slack_rows = [], []
    for j in importers:
        into_j = routes[routes["importer"] == j]
        dom_j = domestic[domestic["node_loc"] == j]
        exp_j = routes[routes["node_loc"] == j]
        for i in sorted(into_j["node_loc"].unique()):
            for k, (share, cost) in enumerate(tiers, start=1):
                rel = _relation_name(i, j, k)
                parts = [into_j.assign(value=lambda d: (d["node_loc"] == i) * 1.0 - share)]
                if basis == "supply":
                    parts += [dom_j.assign(value=-share), exp_j.assign(value=share)]
                df = pd.concat(parts)
                df["relation"] = rel
                rel_rows.append(df)
                slack_rows.append(pd.DataFrame({"node_loc": j, "technology": _slack_tec(i, k),
                                                "mode": "M1", "year_act": years,
                                                "relation": rel, "value": -1.0, "cost": cost}))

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
                                commodity=SLACK_COMMODITY, level=SLACK_LEVEL,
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
                               ) -> dict[str, pd.DataFrame]:
    """Add the soft gas import-diversification penalty to `scenario` (unsolved).

    See the module docstring for the formulation and `build_diversification` for the
    arguments. Returns the data that was added.
    """
    data = build_diversification(scenario, tiers=tiers, importers=importers, basis=basis)
    with scenario.transact("Add gas import diversification penalty"):
        scenario.add_set("commodity", SLACK_COMMODITY)
        scenario.add_set("level", SLACK_LEVEL)
        scenario.add_set("technology", data["technology"])
        scenario.add_set("relation", data["relation"])
        for par in ["output", "var_cost", "relation_activity", "relation_upper"]:
            scenario.add_par(par, data[par])

    log.info(f"Import diversification ({basis} basis): {len(data['relation'])} relations, "
             f"{len(data['relation_activity'])} relation_activity rows, tiers {tiers}")
    return data


def diversification_slack(scenario: message_ix.Scenario) -> pd.DataFrame:
    """Slack activity and penalty cost by importer, exporter, tier and year (solved).

    Use this to report the penalty separately from system costs.
    """
    act = scenario.var("ACT", filters={"technology": [
        t for t in scenario.set("technology") if t.startswith("gas_share_slack_")]})
    if act.empty:
        return act
    cost = scenario.par("var_cost", filters={"technology": act["technology"].unique().tolist()})
    act = act.groupby(["node_loc", "technology", "year_act"], as_index=False)["lvl"].sum()
    act = act.merge(cost[["node_loc", "technology", "year_act", "value"]],
                    on=["node_loc", "technology", "year_act"], how="left")
    act["penalty"] = act["lvl"] * act["value"]
    m = act["technology"].str.extract(r"gas_share_slack_(\w+)_t(\d+)")
    act["exporter"] = "R12_" + m[0].str.upper()
    act["tier"] = m[1].astype(int)
    return act.rename(columns={"node_loc": "importer", "lvl": "slack_gwa"})[
        ["importer", "exporter", "tier", "year_act", "slack_gwa", "value", "penalty"]]
