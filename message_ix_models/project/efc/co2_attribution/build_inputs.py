"""Build the input tables of the CO2 attribution calculator from regional dumps.

Reads two dumps in the format of dump.py
(var_ACT, par_input, par_output, par_relation_activity for one region) and the
mapping files in message_ix_models/data/efc/co2_attribution, and writes the
input tables of section 14 of method.md (in this folder) as CSV files.

    python -m message_ix_models.project.efc.co2_attribution.build_inputs \
        --baseline flows/chn_baseline_sf \
        --policy flows/chn_nz2060_sf --out co2_attribution/tables

Accounting (section 2 and 15 of the document):

- A flow is the activity of a vintage times the coefficient of that vintage.
- Direct fuels (coal, gas, crude oil, biomass) carry the carbon booked by the
  CO2_Emission rows of their extraction and import technologies.
- A plant with outputs in several carriers splits its inputs and its stored CO2
  between them by the energy content of the outputs.
- A carrier passing between levels (transport, distribution, balancing) is
  counted once; what it loses on the way is taken by the carrier itself.
- Output nobody takes is removed with everything upstream that made it and is
  booked on the line `unused output`, valued at the intensities of the system it
  came from (the `surplus` column of the mapping file carriers.csv; `absorb` charges it
  to the used output instead).
- Every technology active in 2030-2060 in either dump is mapped or excluded with
  a reason; an unmapped one, a commodity without a mapping, or a CO2_Emission
  row that no rule consumes stops the run.
"""

from __future__ import annotations

import argparse
import re
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

from message_ix_models.util import package_data_path

MAPPING = package_data_path("efc", "co2_attribution")
MTC = 44.0 / 12.0  # Mt CO2 per Mt C
YEARS = tuple(range(2030, 2061, 5))
REGION = "R12_CHN"
GLOBAL_NODE = "R12_GLB"
ACTIVE = 1e-9  # activity below this is treated as inactive
TOL = 1e-6  # relative tolerance of the balance guards
ABS = 1e-9

FURNACE_SERVICE = {
    "cement": "process heat cement",
    "aluminum": "process heat aluminium",
    "petro": "process heat chemicals",
    "refining": "process heat refining",
}
# Material services: `stage` is where imports and exports enter (the quantity of
# service delivered), `made` measures each route's production for route shares.
MATERIALS = {
    "steel": {
        "stage": "steel@useful_material",
        "made": "steel@final_material",
        "export": "steel export",
    },
    "aluminium": {
        "stage": "aluminum@product",
        "made": "aluminum@final_material",
        "export": "aluminium export",
    },
    "cement": {"stage": "cement@demand", "made": "cement@product"},
    "plastics": {
        "stage": "HVC@demand",
        "made": "(ethylene|propylene|BTX)@final_material",
    },
    "nitrogen fertiliser": {
        "stage": "Fertilizer Use\\|Nitrogen@final_material",
        "made": "Fertilizer Use\\|Nitrogen@final_material",
        "export": "fertiliser export",
    },
    "ammonia feedstock": {"stage": "NH3@final_material", "made": "NH3@final_material"},
    "methanol chemicals": {"stage": "methanol@demand", "made": "methanol@demand"},
    "formaldehyde": {
        "stage": "formaldehyde@final_material",
        "made": "formaldehyde@final_material",
    },
}
LINES = (
    "stored biogenic",
    "stored air-captured",
    "land use",
    "exported fuels",
    "products",
    "unused output",
)
SPONGE = "sponge_iron@tertiary_material"
CAPTURE = {
    "fic_co2@secondary": "fossil",
    "bic_co2@secondary": "biogenic",
    "dac_co2@secondary": "air",
}
STORED = {"fic_co2": "fossil", "bic_co2": "biogenic", "dac_co2": "air"}
SOLID = "carbon_black@secondary"
DEFAULT_LABEL = {
    "electricity": "electrification",
    "hydrogen": "fuel shift: hydrogen",
    "ammonia": "fuel shift: ammonia",
    "methanol fuel": "fuel shift: methanol",
    "methanol feedstock": "fuel shift: methanol",
    "coal": "none",
    "oil products": "none",
}
TABLE_COLUMNS = {
    "end_use": [
        "sector",
        "service",
        "kind",
        "factor",
        "serves",
        "group",
        "label",
        "service_delivered",
    ],
    "group_inputs": ["service", "group", "carrier", "amount"],
    "group_capture": ["service", "group", "captured_co2"],
    "carriers": [
        "carrier",
        "kind",
        "label",
        "delivered",
        "direct_co2",
        "imports",
        "import_content",
        "captured_co2",
        "solid_carbon",
    ],
    "carrier_inputs": ["carrier", "input_carrier", "amount"],
    "power_mix": ["source", "category", "generation", "co2", "captured_co2"],
    "power_inputs": ["source", "input_carrier", "amount"],
    "process": ["process", "serves", "gross_co2", "captured_co2"],
    "lines": ["line", "co2"],
    "totals": ["co2"],
}


# --- dumps ----------------------------------------------------------------------


def load_dump(path: Path) -> dict[str, pd.DataFrame]:
    """The four parquet files of one regional dump; raises FileNotFoundError naming a missing one."""  # noqa: E501
    files = {
        "act": "var_ACT",
        "input": "par_input",
        "output": "par_output",
        "relation": "par_relation_activity",
    }
    out = {}
    for key, name in files.items():
        f = Path(path) / f"{name}.parquet"
        if not f.is_file():
            raise FileNotFoundError(f"dump file missing: {f}")
        out[key] = pd.read_parquet(f)
    return out


def tech_flows(dump: dict, years=YEARS, region: str = REGION) -> pd.DataFrame:
    """Flows per technology, mode, year, direction, commodity and level: sum over vintages of ACT x coefficient."""  # noqa: E501
    keys = ["technology", "year_vtg", "year_act", "mode"]
    act = dump["act"]
    act = act[(act["node_loc"] == region) & act["year_act"].isin(years)]
    act = act.groupby(keys, as_index=False)["lvl"].sum()
    parts = []
    for name, direction in (("input", "in"), ("output", "out")):
        p = dump[name]
        p = p[(p["node_loc"] == region) & p["year_act"].isin(years)]
        m = p.merge(act, on=keys, how="inner")
        m["flow"] = m["value"] * m["lvl"]
        bad = m[m["flow"].isna()]
        if not bad.empty:  # groupby().sum() would read NaN as zero
            r = bad.iloc[0]
            raise ValueError(
                f"NaN {name} flow of {r['technology']}|{r['mode']} {r['commodity']}@{r['level']} in "  # noqa: E501
                f"{r['year_act']} ({len(bad)} NaN flows in all)"
            )
        m["dir"] = direction
        parts.append(
            m.groupby(
                ["technology", "mode", "year_act", "dir", "commodity", "level"],
                as_index=False,
            )["flow"].sum()
        )
    f = pd.concat(parts, ignore_index=True).rename(columns={"year_act": "year"})
    return f[f["flow"] != 0].reset_index(drop=True)


def relation_bookings(
    dump: dict,
    relation: str,
    years=YEARS,
    region: str = REGION,
    node_rel: str | None = None,
) -> pd.DataFrame:
    """sum(relation_activity x ACT) per technology, mode and year in the relation's own units (Mt C).

    `node_rel` is the node of the relation (default: the region itself); the land-use terms of
    China sit in CO2_Emission_Global_Total on R12_GLB.
    """  # noqa: E501
    act = dump["act"]
    act = (
        act[act["node_loc"] == region]
        .groupby(["technology", "year_act", "mode"], as_index=False)["lvl"]
        .sum()
    )
    rel = dump["relation"]
    rel = rel[
        (rel["relation"] == relation)
        & (rel["node_rel"] == (node_rel or region))
        & (rel["node_loc"] == region)
        & (rel["year_rel"] == rel["year_act"])
        & rel["year_act"].isin(years)
    ]
    m = rel.merge(act, on=["technology", "year_act", "mode"], how="inner")
    m["mtc"] = m["value"] * m["lvl"]
    m = m.groupby(["technology", "mode", "year_act"], as_index=False)["mtc"].sum()
    return m[m["mtc"] != 0].rename(columns={"year_act": "year"}).reset_index(drop=True)


def active_technologies(
    dump: dict, years=YEARS, region: str = REGION
) -> set[tuple[str, str]]:
    act = dump["act"]
    act = act[(act["node_loc"] == region) & act["year_act"].isin(years)]
    a = act.groupby(["technology", "mode"])["lvl"].apply(lambda s: s.abs().max())
    return set(a[a > ACTIVE].index)


# --- mapping --------------------------------------------------------------------


def read_mapping(folder: Path = MAPPING) -> dict[str, pd.DataFrame]:
    out = {}
    for name in ("technologies", "commodities", "services", "carriers"):
        f = Path(folder) / f"{name}.csv"
        if not f.is_file():
            raise FileNotFoundError(f"mapping file missing: {f}")
        out[name] = pd.read_csv(f, dtype=str, keep_default_na=False, comment="#")
    return out


def _first_match(
    rules: pd.DataFrame, cols: tuple[str, str], values: tuple[str, str]
) -> dict | None:
    for rec in rules.to_dict("records"):
        if all(re.fullmatch(rec[c], v) for c, v in zip(cols, values)):
            return rec
    return None


def resolve_technologies(
    rules: pd.DataFrame, techs: set[tuple[str, str]]
) -> dict[tuple[str, str], dict]:
    """First matching rule for every (technology, mode); raises ValueError listing all unmapped ones."""  # noqa: E501
    resolved, missing = {}, []
    for tech, mode in sorted(techs):
        rec = _first_match(rules, ("technology", "mode"), (tech, mode))
        if rec is None:
            missing.append(f"{tech}|{mode}")
        else:
            resolved[(tech, mode)] = rec
    if missing:
        raise ValueError(
            f"{len(missing)} active technologies without a mapping: {', '.join(missing)}"  # noqa: E501
        )
    return resolved


class CommodityMap:
    """(commodity, level) -> (carrier or '', factor to carrier units); raises on an unmapped pair."""  # noqa: E501

    def __init__(self, rules: pd.DataFrame):
        self.rules = rules
        self.cache: dict[tuple[str, str], tuple[str, float]] = {}

    def __call__(self, commodity: str, level: str) -> tuple[str, float]:
        key = (commodity, level)
        if key not in self.cache:
            rec = _first_match(self.rules, ("commodity", "level"), key)
            if rec is None:
                raise ValueError(
                    f"commodity {commodity}@{level} has no row in the mapping file commodities.csv"  # noqa: E501
                )
            self.cache[key] = (
                rec["carrier"],
                float(rec["factor"]) if rec["carrier"] else 0.0,
            )
        return self.cache[key]


# --- one scenario-year ----------------------------------------------------------


def _nested():
    return defaultdict(lambda: defaultdict(float))


class YearBook:
    """Accumulators of one scenario-year before they become tables."""

    def __init__(self):
        self.group_inputs = _nested()  # (service, group) -> carrier -> amount
        self.service_scale = {}  # service -> service per unit of vehicle output
        self.group_delivered = defaultdict(
            float
        )  # (service, group) -> service delivered
        self.group_capture = defaultdict(float)  # (service, group) -> Mt CO2 stored
        self.group_label: dict = {}
        self.z = _nested()  # carrier -> input carrier -> amount
        self.direct = defaultdict(float)  # Mt CO2
        self.imports = defaultdict(float)
        self.import_co2 = defaultdict(float)
        self.captured = defaultdict(float)
        self.solid = defaultdict(float)
        self.gen = defaultdict(float)
        self.source_co2 = defaultdict(float)
        self.source_captured = defaultdict(float)
        self.source_inputs = _nested()
        self.category: dict = {}
        self.process = defaultdict(
            lambda: {"serves": "", "gross_co2": 0.0, "captured_co2": 0.0}
        )
        self.lines = defaultdict(float)
        self.material = defaultdict(
            lambda: {
                "routes": _nested(),
                "capture": defaultdict(float),
                "made": defaultdict(float),
                "sponge": defaultdict(float),
                "pro_rata": defaultdict(float),
                "sponge_inputs": defaultdict(float),
                "sponge_made": 0.0,
                "stage": 0.0,
                "imports": 0.0,
                "exports": 0.0,
                "labels": {},
            }
        )
        self.blend = 0.0  # hydrogen blended into gas (carrier units of hydrogen)
        self.supply = defaultdict(float)  # all outputs per carrier
        self.use = defaultdict(float)  # all inputs per carrier
        self.production = defaultdict(
            float
        )  # outputs of converters, power and imports per carrier
        self.total_mtc = 0.0
        self.contents: list[
            dict
        ] = []  # supply rows of direct fuels and imports, with their CO2_Emission rows
        self.land_mtc = 0.0


def _split_flows(rows: pd.DataFrame, cmap: CommodityMap):
    """Carrier amounts in and out, and the raw (commodity@level -> flow) of the rest."""
    cin, cout = defaultdict(float), defaultdict(float)
    raw_in, raw_out = defaultdict(float), defaultdict(float)
    for r in rows.itertuples(index=False):
        carrier, factor = cmap(r.commodity, r.level)
        key = f"{r.commodity}@{r.level}"
        if r.dir == "in":
            raw_in[key] += r.flow
            if carrier:
                cin[carrier] += r.flow * factor
        else:
            raw_out[key] += r.flow
            if carrier:
                cout[carrier] += r.flow * factor
    return cin, cout, raw_in, raw_out


def _sum_matching(raw: dict, pattern: str) -> float:
    return sum(v for k, v in raw.items() if re.fullmatch(pattern, k))


def _service_meta(services: pd.DataFrame) -> dict[str, dict]:
    return {r["service"]: r for r in services.to_dict("records")}


def _service_scales(
    f: pd.DataFrame, services: dict, scenario: str, year: int, notes: list
) -> dict[str, float]:
    """Service per unit of vehicle output, for services with usage technologies.

    The transport usage technologies turn vehicle output into passenger-km or
    tonne-km at a coefficient that differs between years (road freight: 10 in
    2025, 40 in 2060). Vehicle output alone would then misstate how the service
    changes between two years.
    """
    scales = {}
    for service, meta in services.items():
        if not meta.get("usage"):
            continue
        rows = f[[bool(re.fullmatch(meta["usage"], t)) for t in f["technology"]]]
        keys = rows["commodity"] + "@" + rows["level"]
        taken = rows[
            (rows["dir"] == "in")
            & [bool(re.fullmatch(meta["outputs"], k)) for k in keys]
        ]["flow"].sum()
        made = rows[rows["dir"] == "out"]["flow"].sum()
        if taken > 0:
            scales[service] = made / taken
            notes.append(
                {
                    "scenario": scenario,
                    "year": year,
                    "item": f"service per unit of vehicle output: {service}",
                    "amount": made / taken,
                }
            )
    return scales


def build_year(  # noqa: C901
    flows: pd.DataFrame,
    bookings: pd.DataFrame,
    land: pd.DataFrame,
    resolved: dict,
    maps: dict,
    cmap: CommodityMap,
    absorb: set[str],
    scenario: str,
    year: int,
) -> tuple[dict, list]:
    """Tables of one scenario-year and its notes (decision log rows)."""
    services = _service_meta(maps["services"])
    carriers = {r["carrier"]: r for r in maps["carriers"].to_dict("records")}
    gwa = {c: float(r["gwa_per_unit"]) for c, r in carriers.items()}
    yb = YearBook()
    notes: list[dict] = []
    f = flows[flows["year"] == year]
    b = bookings[bookings["year"] == year]
    if f.empty:
        raise ValueError(
            f"scenario {scenario}, year {year}: no flows (a scenario-year with no activity is an error)"  # noqa: E501
        )
    booked = {(r.technology, r.mode): r.mtc for r in b.itertuples(index=False)}
    by_tech = {k: g for k, g in f.groupby(["technology", "mode"])}
    yb.service_scale = _service_scales(f, services, scenario, year, notes)

    # Fossil CO2 stored, credited to the capturing plants pro rata to what they capture.
    capture_out = {"fossil": 0.0, "biogenic": 0.0, "air": 0.0}
    solid_out = 0.0
    store_booking = {"fossil": 0.0, "biogenic": 0.0, "air": 0.0}
    solid_booking = 0.0
    for key, rows in by_tech.items():
        rec = resolved.get(key)
        if rec is None:
            continue
        out = rows[rows["dir"] == "out"]
        for r in out.itertuples(index=False):
            ck = f"{r.commodity}@{r.level}"
            if ck in CAPTURE:
                capture_out[CAPTURE[ck]] += r.flow
            elif ck == SOLID:
                solid_out += r.flow
        if rec["role"] == "co2_storage":
            stored_in = rows[(rows["dir"] == "in")]
            kinds = {STORED[c] for c in stored_in["commodity"] if c in STORED}
            if len(kinds) != 1:
                raise ValueError(
                    f"scenario {scenario}, year {year}: co2_stor mode {key[1]} stores {sorted(kinds)}"  # noqa: E501
                )
            store_booking[kinds.pop()] += booked.get(key, 0.0)
        elif rec["role"] == "solid_storage":
            solid_booking += booked.get(key, 0.0)
    ratio = {}
    for kind in ("fossil",):
        if capture_out[kind] > 0:
            ratio[kind] = -store_booking[kind] / capture_out[kind]
            if not 0 < ratio[kind] <= 1 + TOL:
                raise ValueError(
                    f"scenario {scenario}, year {year}: fossil storage credit per Mt C captured is "  # noqa: E501
                    f"{ratio[kind]}, expected in (0, 1]"
                )
        elif store_booking[kind] != 0:
            raise ValueError(
                f"scenario {scenario}, year {year}: fossil CO2 stored without capture"
            )
    solid_ratio = -solid_booking / solid_out if solid_out > 0 else 0.0
    if solid_out == 0 and solid_booking != 0:
        raise ValueError(
            f"scenario {scenario}, year {year}: solid carbon stored without pyrolysis output"  # noqa: E501
        )
    yb.lines["stored biogenic"] += store_booking["biogenic"] * MTC
    yb.lines["stored air-captured"] += store_booking["air"] * MTC

    # Pass 1: carrier supply and use for the surplus of each carrier.
    split = {}
    for key, rows in by_tech.items():
        rec = resolved.get(key)
        if rec is None:
            if rows["flow"].abs().max() > ACTIVE:
                raise ValueError(
                    f"scenario {scenario}, year {year}: {key[0]}|{key[1]} has flows but no mapping"  # noqa: E501
                )
            continue
        split[key] = _split_flows(rows, cmap)
        cin, cout, _, _ = split[key]
        for c, v in cout.items():
            yb.supply[c] += v
        for c, v in cin.items():
            yb.use[c] += v
        if rec["role"] in ("convert", "power", "import", "extract"):
            for c, v in cout.items():
                yb.production[c] += v
    surplus = {}
    for c in set(yb.supply) | set(yb.use):
        s = (
            yb.supply[c] - yb.use[c]
        )  # transport losses are inside: what a transfer loses it took and did not give
        scale = max(yb.supply[c], yb.use[c], ABS)
        if s < -TOL * scale - ABS:
            raise ValueError(
                f"scenario {scenario}, year {year}: carrier {c} is used more than supplied by {-s}"  # noqa: E501
            )
        surplus[c] = max(s, 0.0) if s > TOL * scale else 0.0
    kept = {
        c: (1 - surplus[c] / yb.production[c])
        if c in absorb and yb.production[c] > 0
        else 1.0
        for c in surplus
    }

    # Pass 2: book every technology, including those with a CO2_Emission row and no flows.  # noqa: E501
    empty = ({}, {}, {}, {})
    for key in sorted(set(by_tech) | set(booked)):
        rec = resolved.get(key)
        if rec is None:
            raise ValueError(
                f"scenario {scenario}, year {year}: CO2_Emission row of {key[0]}|{key[1]} "  # noqa: E501
                f"({booked[key]} Mt C) on an inactive or unmapped technology"
            )
        cin, cout, raw_in, raw_out = split.get(key, empty)
        _book(
            yb,
            rec,
            key,
            cin,
            cout,
            raw_in,
            raw_out,
            booked.get(key, 0.0),
            ratio,
            solid_ratio,
            services,
            gwa,
            kept,
            scenario,
            year,
        )

    yb.total_mtc = sum(b.loc[b["technology"] != "CO2_TCE", "mtc"])
    tce = -sum(b.loc[b["technology"] == "CO2_TCE", "mtc"])
    if (
        abs(tce - yb.total_mtc) > TOL * max(1.0, abs(tce))
        and (b["technology"] == "CO2_TCE").any()
    ):
        raise ValueError(
            f"scenario {scenario}, year {year}: CO2_TCE {tce} differs from the sum of "
            f"CO2_Emission rows {yb.total_mtc}"
        )
    yb.land_mtc = float(land.loc[land["year"] == year, "mtc"].sum())
    yb.lines["land use"] += yb.land_mtc * MTC

    _apply_blend(yb, notes, scenario, year)
    _materials(yb, services, scenario, year)
    _split_hybrids(yb, gwa)
    for c, s in surplus.items():
        if s > 0 and c not in absorb:
            notes.append(
                {
                    "scenario": scenario,
                    "year": year,
                    "item": f"unused output: {c}",
                    "amount": s,
                }
            )
    tables = _tables(yb, carriers, services, surplus, absorb, scenario, year, notes)
    tables["contents"] = [
        {
            "scenario": scenario,
            "year": year,
            **r,
            "content": r["co2"] / r["amount"] if r["amount"] else np.nan,
        }
        for r in yb.contents
    ]
    return tables, notes


def _book(  # noqa: C901
    yb: YearBook,
    rec: dict,
    key,
    cin,
    cout,
    raw_in,
    raw_out,
    booking: float,
    ratio: dict,
    solid_ratio: float,
    services: dict,
    gwa: dict,
    kept: dict,
    scenario,
    year,
) -> None:
    tech, mode = key
    role = rec["role"]
    where = f"scenario {scenario}, year {year}: {tech}|{mode}"
    fossil = (
        sum(v for k, v in raw_out.items() if CAPTURE.get(k) == "fossil")
        * ratio.get("fossil", 0.0)
        * MTC
    )
    solid = raw_out.get(SOLID, 0.0) * solid_ratio * MTC

    # CO2_Emission rows consumed by columns, whatever the role.
    if rec["process"]:
        if booking < -ABS:
            raise ValueError(f"{where}: negative process CO2 {booking}")
        p = yb.process[rec["process"]]
        p["serves"] = rec["serves"]
        p["gross_co2"] += booking * MTC
        p["captured_co2"] += fossil
        booking, fossil = 0.0, 0.0
    if rec["line"]:
        yb.lines[rec["line"]] += booking * MTC
        booking = 0.0

    if role == "extract":
        (c,) = _one(cout, where, "output carrier")
        yb.direct[c] += booking * MTC
        yb.contents.append(
            {
                "carrier": c,
                "source": "domestic",
                "technology": tech,
                "mode": mode,
                "amount": cout[c],
                "co2": booking * MTC,
            }
        )
        booking = 0.0
    elif role == "import":
        (c,) = _one(cout, where, "output carrier")
        yb.imports[c] += cout[c]
        yb.contents.append(
            {
                "carrier": c,
                "source": "import",
                "technology": tech,
                "mode": mode,
                "amount": cout[c],
                "co2": booking * MTC,
            }
        )
        yb.import_co2[c] += booking * MTC
        booking = 0.0
    elif role == "transfer":
        cs = set(cout) | set(cin)
        main = rec["carrier"] or (_one(cout, where, "output carrier")[0])
        loss = cin.get(main, 0.0) - cout.get(main, 0.0)
        scale = max(cin.get(main, 0.0), cout.get(main, 0.0))
        if loss < -TOL * scale - ABS:
            raise ValueError(
                f"{where}: transfer of {main} gives out more than it takes ({loss}); "
                f"unit factor of a level wrong?"
            )
        others = cs - {main}
        if others and yb_kind(main) == "direct":
            raise ValueError(
                f"{where}: transfer of direct fuel {main} takes other carriers {sorted(others)}"  # noqa: E501
            )
        if set(cout) - {main}:
            raise ValueError(
                f"{where}: transfer of {main} outputs {sorted(set(cout) - {main})}"
            )
        if yb_kind(main) == "produced":
            yb.z[main][main] += max(loss, 0.0)
            for j in others:
                yb.z[main][j] += cin[j]
    elif role == "own_use":
        c = rec["carrier"]
        if set(cin) - {c}:
            raise ValueError(f"{where}: own use of {c} takes {sorted(set(cin) - {c})}")
        yb.z[c][c] += cin.get(c, 0.0)
    elif role == "blend":
        if set(cin) != {"hydrogen"} or set(cout) != {"gas"}:
            raise ValueError(
                f"{where}: blend expects hydrogen in and gas out, got {dict(cin)} -> {dict(cout)}"  # noqa: E501
            )
        yb.blend += cin["hydrogen"]
    elif role == "convert":
        _convert(yb, rec, cin, cout, fossil, solid, gwa, kept, where)
        fossil = solid = 0.0
    elif role == "power":
        _power(yb, rec["source"], rec["category"], cin, cout, fossil, where)
        fossil = 0.0
    elif role in ("end_use", "export"):
        service = rec["service"]
        if service == "@furnace":
            suffix = tech.rsplit("_", 1)[-1]
            if suffix not in FURNACE_SERVICE:
                raise ValueError(
                    f"{where}: furnace suffix {suffix!r} not one of {sorted(FURNACE_SERVICE)}"  # noqa: E501
                )
            service = FURNACE_SERVICE[suffix]
        meta = services.get(service)
        if meta is None:
            raise ValueError(
                f"{where}: service {service!r} not in the mapping file services.csv"
            )
        if cout:
            raise ValueError(f"{where}: an end use outputs carriers {dict(cout)}")
        group = rec["group"]
        if group == "@carrier":
            (group,) = _one(cin, where, "input carrier")
        delivered = (
            sum(cin.values())
            if meta["outputs"] == "@input"
            else _sum_matching(raw_out, meta["outputs"])
        )
        if meta.get("usage"):
            if service not in yb.service_scale:
                raise ValueError(
                    f"{where}: service {service!r} has no active usage technology"
                )
            delivered *= yb.service_scale[service]
        g = (service, group)
        yb.group_delivered[g] += delivered
        for c, v in cin.items():
            yb.group_inputs[g][c] += v
        yb.group_capture[g] += fossil
        fossil = 0.0
        yb.group_label[g] = rec["label"] or DEFAULT_LABEL.get(
            group, "fuel shift: other"
        )
    elif role in ("material", "material_flow", "material_import", "material_export"):
        _material_tech(yb, rec, tech, cin, cout, raw_in, raw_out, fossil, where)
        fossil = 0.0
    elif role == "land":
        if cin or cout:
            raise ValueError(f"{where}: a land technology with carrier flows")
    elif role in (
        "co2_transport",
        "co2_storage",
        "solid_storage",
        "exclude",
        "total",
        "process",
    ):
        if cin or cout:
            raise ValueError(
                f"{where}: role {role} with carrier flows {dict(cin)} -> {dict(cout)}"
            )
        if role in ("co2_storage", "solid_storage", "total"):
            booking = (
                0.0  # lines and credits computed above; the total is read on its own
            )
    else:
        raise ValueError(f"{where}: unknown role {role!r}")
    if abs(booking) > ACTIVE:
        raise ValueError(
            f"{where}: CO2_Emission row ({booking} Mt C) consumed by no rule of role {role}"  # noqa: E501
        )
    if abs(fossil) > ACTIVE:
        raise ValueError(
            f"{where}: fossil CO2 captured ({fossil} Mt CO2) by a technology of role {role}"  # noqa: E501
        )
    if abs(solid) > ACTIVE:
        raise ValueError(f"{where}: solid carbon stored by a technology of role {role}")


_KIND: dict[str, str] = {}


def yb_kind(carrier: str) -> str:
    return _KIND[carrier]


def _one(d: dict, where: str, what: str) -> tuple:
    keys = [k for k, v in d.items() if v]
    if len(keys) != 1:
        raise ValueError(f"{where}: expected exactly one {what}, got {sorted(keys)}")
    return (keys[0],)


def _convert(
    yb: YearBook,
    rec: dict,
    cin: dict,
    cout: dict,
    fossil: float,
    solid: float,
    gwa: dict,
    kept: dict,
    where: str,
) -> None:
    energy = {k: v * kept.get(k, 1.0) * gwa[k] for k, v in cout.items() if v > 0}
    total = sum(energy.values())
    if total <= 0:
        if any(v > ACTIVE for v in cin.values()) or fossil or solid:
            raise ValueError(f"{where}: a converter with inputs and no output")
        return
    for k, e in energy.items():
        share = e / total
        if yb_kind(k) == "direct":
            raise ValueError(f"{where}: a converter outputs direct fuel {k}")
        for j, v in cin.items():
            if j == k:
                loss = share * v - cout[k]
                if loss > 0:
                    yb.z[k][k] += loss
                continue
            yb.z[k][j] += share * v
            if k == "electricity":
                _source_input(yb, rec, j, share * v, where)
        yb.direct[k] -= share * (fossil + solid)
        yb.captured[k] += share * fossil
        yb.solid[k] += share * solid
        if k == "electricity":
            if not rec["source"]:
                raise ValueError(
                    f"{where}: co-product electricity without a source in the mapping"
                )
            yb.gen[rec["source"]] += cout[k]
            yb.category[rec["source"]] = rec["category"]
            yb.source_co2[rec["source"]] -= share * (fossil + solid)
            yb.source_captured[rec["source"]] += share * fossil


def _source_input(
    yb: YearBook, rec: dict, carrier: str, amount: float, where: str
) -> None:
    if not rec["source"]:
        raise ValueError(f"{where}: electricity output without a source in the mapping")
    yb.source_inputs[rec["source"]][carrier] += amount


def _power(
    yb: YearBook,
    source: str,
    category: str,
    cin: dict,
    cout: dict,
    fossil: float,
    where: str,
) -> None:
    if set(cout) - {"electricity"}:
        raise ValueError(
            f"{where}: a power source outputs {sorted(set(cout) - {'electricity'})}"
        )
    yb.gen[source] += cout.get("electricity", 0.0)
    yb.category[source] = category
    for j, v in cin.items():
        if j == "electricity":
            yb.z["electricity"][j] += v
        else:
            yb.z["electricity"][j] += v
            yb.source_inputs[source][j] += v
    yb.source_co2[source] -= fossil
    yb.source_captured[source] += fossil
    yb.direct["electricity"] -= fossil
    yb.captured["electricity"] += fossil


def _material_tech(  # noqa: C901
    yb: YearBook,
    rec: dict,
    tech: str,
    cin,
    cout,
    raw_in,
    raw_out,
    fossil: float,
    where: str,
) -> None:
    service, role = rec["service"], rec["role"]
    if role in ("material_export", "material_import", "material_flow") and (
        cin or cout
    ):
        raise ValueError(
            f"{where}: role {role} with carrier flows {dict(cin)} -> {dict(cout)}"
        )
    if role == "material_export":
        material = next(
            (m for m, d in MATERIALS.items() if d.get("export") == service), None
        )
        if material is None:
            raise ValueError(
                f"{where}: export service {service!r} serves no material in MATERIALS"
            )
        yb.material[material]["exports"] += sum(raw_out.values())
        return
    if service not in MATERIALS:
        raise ValueError(f"{where}: material service {service!r} not in MATERIALS")
    m = yb.material[service]
    spec = MATERIALS[service]
    stage_out = _sum_matching(raw_out, spec["stage"])
    if role == "material_import":
        if set(raw_out) and abs(stage_out - sum(raw_out.values())) > ABS:
            raise ValueError(
                f"{where}: import outputs outside the stage {spec['stage']}: {dict(raw_out)}"  # noqa: E501
            )
        m["imports"] += stage_out
        m["labels"]["imports"] = "trade"
        return
    m["stage"] += stage_out
    if role == "material_flow":
        return
    route = rec["group"]
    made = _sum_matching(raw_out, spec["made"])
    if route == "@pro_rata":
        for c, v in cin.items():
            m["pro_rata"][c] += v
        if fossil:
            raise ValueError(f"{where}: capture on a pro-rata material technology")
        return
    if route == "@sponge":
        for c, v in cin.items():
            m["sponge_inputs"][c] += v
        m["sponge_made"] += made
        if fossil:
            raise ValueError(f"{where}: capture on a sponge-split material technology")
        return
    for c, v in cin.items():
        m["routes"][route][c] += v
    m["routes"][route]  # register routes without carrier inputs
    m["capture"][route] += fossil
    m["made"][route] += made
    m["sponge"][route] += _sum_matching(raw_out, SPONGE)
    m["labels"][route] = rec["label"]


def _apply_blend(yb: YearBook, notes: list, scenario, year) -> None:  # noqa: C901
    """Hydrogen blended into gas is counted at the gas users as hydrogen (section 3)."""
    if yb.blend <= 0:
        return
    gas_total = sum(v.get("gas", 0.0) for v in yb.group_inputs.values()) + sum(
        v.get("gas", 0.0) for v in yb.z.values()
    )
    for m in yb.material.values():
        gas_total += (
            sum(r.get("gas", 0.0) for r in m["routes"].values())
            + m["pro_rata"].get("gas", 0.0)
            + m["sponge_inputs"].get("gas", 0.0)
        )
    if gas_total <= 0:
        raise ValueError(
            f"scenario {scenario}, year {year}: hydrogen blended into gas with no gas users"  # noqa: E501
        )
    phi = yb.blend / gas_total
    if phi >= 1:
        raise ValueError(
            f"scenario {scenario}, year {year}: blended hydrogen {yb.blend} not below gas use {gas_total}"  # noqa: E501
        )

    def move(d: dict) -> None:
        if d.get("gas", 0.0):
            h = d["gas"] * phi
            d["gas"] -= h
            d["hydrogen"] += h

    for d in yb.group_inputs.values():
        move(d)
    for d in yb.z.values():
        move(d)
    for d in yb.source_inputs.values():
        move(d)
    for m in yb.material.values():
        for d in m["routes"].values():
            move(d)
        move(m["pro_rata"])
        move(m["sponge_inputs"])
    notes.append(
        {
            "scenario": scenario,
            "year": year,
            "item": "hydrogen blended into gas, share of gas use",
            "amount": phi,
        }
    )


def _materials(yb: YearBook, services: dict, scenario, year) -> None:  # noqa: C901
    """Route groups, imports group and export service of each material (section 3)."""
    for material, m in yb.material.items():
        where = f"scenario {scenario}, year {year}: material {material}"
        routes = dict(m["routes"])
        made = dict(m["made"])
        if m["sponge_made"] or m["sponge_inputs"]:
            sponge_total = sum(m["sponge"].values())
            if sponge_total <= 0:
                raise ValueError(
                    f"{where}: EAF on sponge iron without sponge iron made"
                )
            for r, s in m["sponge"].items():
                share = s / sponge_total
                made[r] = made.get(r, 0.0) + share * m["sponge_made"]
                for c, v in m["sponge_inputs"].items():
                    routes.setdefault(r, defaultdict(float))[c] += share * v
        made_total = sum(made.values())
        if m["pro_rata"]:
            if made_total <= 0:
                raise ValueError(f"{where}: pro-rata inputs without route production")
            for r, v in made.items():
                for c, a in m["pro_rata"].items():
                    routes.setdefault(r, defaultdict(float))[c] += a * v / made_total
        produced, imports = m["stage"], m["imports"]
        exports = m["exports"]
        if exports > produced * (1 + TOL) + ABS:
            raise ValueError(
                f"{where}: exports {exports} above domestic production {produced}"
            )
        has_inputs = any(v > ACTIVE for r in routes.values() for v in r.values())
        if made_total <= 0 and has_inputs:
            raise ValueError(f"{where}: route inputs without production")
        dom_share = (produced - exports) / produced if produced > 0 else 0.0
        export_service = MATERIALS[material].get("export")
        for r in routes:
            share = made.get(r, 0.0) / made_total if made_total > 0 else 0.0
            g = (material, r)
            yb.group_delivered[g] += (produced - exports) * share
            yb.group_label[g] = m["labels"].get(r, "none")
            for c, v in routes[r].items():
                yb.group_inputs[g][c] += v * dom_share
            yb.group_capture[g] += m["capture"].get(r, 0.0) * dom_share
            if export_service and exports > 0:
                ge = (export_service, r)
                yb.group_delivered[ge] += exports * share
                yb.group_label[ge] = m["labels"].get(r, "none")
                for c, v in routes[r].items():
                    yb.group_inputs[ge][c] += v * (1 - dom_share)
                yb.group_capture[ge] += m["capture"].get(r, 0.0) * (1 - dom_share)
        if imports > 0:
            yb.group_delivered[(material, "imports")] += imports
            yb.group_label[(material, "imports")] = "trade"


def _split_hybrids(yb: YearBook, gwa: dict) -> None:
    """A group of a vehicle that runs on two carriers is divided by energy input (section 3)."""  # noqa: E501
    for g in [g for g in yb.group_inputs if g[1] == "@split"] + [
        g for g in yb.group_delivered if g[1] == "@split"
    ]:
        if g not in yb.group_delivered and g not in yb.group_inputs:
            continue
        inputs = yb.group_inputs.pop(g, {})
        delivered = yb.group_delivered.pop(g, 0.0)
        yb.group_label.pop(g, None)
        capture = yb.group_capture.pop(g, 0.0)
        energy = {c: v * gwa[c] for c, v in inputs.items() if v > 0}
        total = sum(energy.values())
        if capture:
            raise ValueError(f"group {g}: capture on a split group")
        if total <= 0:
            if delivered > ACTIVE:
                raise ValueError(
                    f"group {g}: service delivered without inputs to split by"
                )
            continue
        for c, e in energy.items():
            target = (g[0], c)
            yb.group_delivered[target] += delivered * e / total
            yb.group_inputs[target][c] += inputs[c]
            yb.group_label.setdefault(target, DEFAULT_LABEL.get(c, "fuel shift: other"))


# --- tables ---------------------------------------------------------------------


def _tables(  # noqa: C901
    yb: YearBook,
    carriers: dict,
    services: dict,
    surplus: dict,
    absorb: set,
    scenario,
    year,
    notes: list,
) -> dict[str, list[dict]]:
    names = sorted(
        c
        for c in carriers
        if yb.use.get(c, 0) > 0
        or yb.supply.get(c, 0) > 0
        or yb.imports.get(c, 0) > 0
        or yb.direct.get(c, 0) != 0
    )
    index = {c: i for i, c in enumerate(names)}
    n = len(names)
    group_use = np.zeros(n)
    for inputs in yb.group_inputs.values():
        for c, v in inputs.items():
            group_use[index[c]] += v
    z = np.zeros((n, n))
    for k, row in yb.z.items():
        for j, v in row.items():
            z[index[k], index[j]] += v
    sink = np.array([surplus.get(c, 0.0) if c not in absorb else 0.0 for c in names])
    delivered = group_use + z.sum(axis=0) + sink
    direct = np.array([yb.direct.get(c, 0.0) for c in names])
    imports = np.array([yb.imports.get(c, 0.0) for c in names])
    import_co2 = np.array([yb.import_co2.get(c, 0.0) for c in names])
    for c in names:
        if carriers[c]["kind"] == "direct" and z[index[c]].any():
            raise ValueError(
                f"scenario {scenario}, year {year}: direct fuel {c} has carrier inputs"
            )

    # Unused output: removed with everything upstream of it, booked on its own line.
    # Unused output of a produced carrier is domestic production: imports of that
    # carrier are bought, not wasted, and stay whole. A direct fuel is one pool of
    # domestic and imported supply, so less use of it removes both in proportion.
    produced = np.array([carriers[c]["kind"] == "produced" for c in names])
    made = np.where(produced, delivered - imports, delivered)
    made = np.where(made > 1e-12 * np.maximum(1.0, delivered), made, delivered)
    safe = np.where(made > 0, made, 1.0)
    a = z / safe[:, None]
    carbon = (direct + np.where(produced, 0.0, import_co2)) / safe

    def removal(s: np.ndarray) -> np.ndarray:
        return np.linalg.solve((np.eye(n) - a).T, s)

    removed = removal(sink)
    yb.lines["unused output"] += float(removed @ carbon)
    keep = np.where(made > 0, 1 - removed / safe, 0.0)
    keep[np.abs(keep) < 1e-12] = 0.0
    if (keep < -1e-9).any():
        raise RuntimeError(
            f"scenario {scenario}, year {year}: removal of unused output exceeds supply"
        )
    keep = np.clip(keep, 0.0, 1.0)
    for c in names:
        i = index[c]
        if sink[i] > 0:
            one = np.zeros(n)
            one[i] = sink[i]
            notes.append(
                {
                    "scenario": scenario,
                    "year": year,
                    "item": f"unused output Mt CO2: {c}",
                    "amount": float(removal(one) @ carbon),
                }
            )
    # Transport losses of a direct fuel fall on domestic and imported supply alike:
    # imports are counted as what arrives, with the same carbon.
    domestic = defaultdict(float)
    for r in yb.contents:
        if r["source"] == "domestic":
            domestic[r["carrier"]] += r["amount"]
    arrive = np.ones(n)
    for c in names:
        i = index[c]
        supplied = domestic[c] + imports[i]
        if not produced[i] and imports[i] > 0 and 0 < delivered[i] < supplied:
            arrive[i] = delivered[i] / supplied
    el = index.get("electricity")
    s_el = keep[el] if el is not None else 1.0

    rows: dict[str, list[dict]] = {t: [] for t in TABLE_COLUMNS}
    tag = {"scenario": scenario, "year": year}
    for c in names:
        i = index[c]
        k = keep[i]
        new_delivered = delivered[i] - removed[i] if delivered[i] > 0 else 0.0
        if new_delivered <= 1e-12 * max(1.0, delivered[i]):
            continue
        imp = imports[i] * arrive[i] * (1.0 if produced[i] else k)
        rows["carriers"].append(
            {
                **tag,
                "carrier": c,
                "kind": carriers[c]["kind"],
                "label": carriers[c]["label"],
                "delivered": new_delivered,
                "direct_co2": direct[i] * k,
                "imports": imp,
                "import_content": import_co2[i] / (imports[i] * arrive[i])
                if imports[i] > 0
                else np.nan,
                "captured_co2": yb.captured.get(c, 0.0) * k,
                "solid_carbon": yb.solid.get(c, 0.0) * k,
            }
        )
        for j, v in yb.z.get(c, {}).items():
            if v * k > 0:
                rows["carrier_inputs"].append(
                    {**tag, "carrier": c, "input_carrier": j, "amount": v * k}
                )
    for s, gen in sorted(yb.gen.items()):
        rows["power_mix"].append(
            {
                **tag,
                "source": s,
                "category": yb.category[s],
                "generation": gen * s_el,
                "co2": yb.source_co2.get(s, 0.0) * s_el,
                "captured_co2": yb.source_captured.get(s, 0.0) * s_el,
            }
        )
        for j, v in yb.source_inputs.get(s, {}).items():
            if v * s_el > 0:
                rows["power_inputs"].append(
                    {**tag, "source": s, "input_carrier": j, "amount": v * s_el}
                )
    for s in set(yb.source_co2) | set(yb.source_inputs):
        if s not in yb.gen:
            raise ValueError(
                f"scenario {scenario}, year {year}: power source {s} with CO2 or inputs and no generation"  # noqa: E501
            )

    for (service, group), delivered_g in sorted(yb.group_delivered.items()):
        meta = services[service]
        rows["end_use"].append(
            {
                **tag,
                "sector": meta["sector"],
                "service": service,
                "kind": meta["kind"],
                "factor": meta["factor"],
                "serves": meta["serves"],
                "group": group,
                "label": yb.group_label[(service, group)],
                "service_delivered": delivered_g,
            }
        )
        for c, v in sorted(yb.group_inputs.get((service, group), {}).items()):
            if v > 0:
                rows["group_inputs"].append(
                    {
                        **tag,
                        "service": service,
                        "group": group,
                        "carrier": c,
                        "amount": v,
                    }
                )
        cap = yb.group_capture.get((service, group), 0.0)
        if cap:
            rows["group_capture"].append(
                {**tag, "service": service, "group": group, "captured_co2": cap}
            )
    for g in set(yb.group_inputs) - set(yb.group_delivered):
        if any(v > ACTIVE for v in yb.group_inputs[g].values()):
            raise ValueError(
                f"scenario {scenario}, year {year}: group {g} has inputs and delivers nothing"  # noqa: E501
            )
    for p, r in sorted(yb.process.items()):
        rows["process"].append(
            {
                **tag,
                "process": p,
                "serves": r["serves"],
                "gross_co2": r["gross_co2"],
                "captured_co2": r["captured_co2"],
            }
        )
    unknown = set(yb.lines) - set(LINES)
    if unknown:
        raise ValueError(
            f"scenario {scenario}, year {year}: lines {sorted(unknown)} not in the calculator's list"  # noqa: E501
        )
    for line in LINES:  # every line in every scenario-year, zeros included
        rows["lines"].append({**tag, "line": line, "co2": yb.lines.get(line, 0.0)})
    rows["totals"].append({**tag, "co2": (yb.total_mtc + yb.land_mtc) * MTC})
    return rows


# --- driver ---------------------------------------------------------------------


def build(
    dumps: dict[str, Path],
    maps: dict | None = None,
    absorb: set[str] | None = None,
    years=YEARS,
    region: str = REGION,
) -> tuple[dict[str, pd.DataFrame], pd.DataFrame, pd.DataFrame]:
    """Input tables; the build notes; the resolved technology mapping; the carbon contents of supply.

    The contents table gives, per direct-fuel supply and per import technology, the amount
    (carrier units), the CO2 of its CO2_Emission row (Mt CO2) and their ratio.
    """  # noqa: E501
    maps = maps or read_mapping()
    absorb = set(absorb or ()) | {
        r["carrier"]
        for r in maps["carriers"].to_dict("records")
        if r["surplus"] == "absorb"
    }
    _KIND.clear()
    _KIND.update({r["carrier"]: r["kind"] for r in maps["carriers"].to_dict("records")})
    unknown = absorb - set(_KIND)
    if unknown:
        raise ValueError(f"absorb names unknown carriers: {sorted(unknown)}")
    cmap = CommodityMap(maps["commodities"])
    loaded = {s: load_dump(p) for s, p in dumps.items()}
    active = set().union(
        *(active_technologies(d, years, region) for d in loaded.values())
    )
    resolved = resolve_technologies(maps["technologies"], active)
    for c in maps["commodities"]["carrier"]:
        if c and c not in _KIND:
            raise ValueError(
                f"commodities.csv names carrier {c!r} absent from carriers.csv"
            )
    rows: dict[str, list[dict]] = {t: [] for t in TABLE_COLUMNS}
    contents: list[dict] = []
    notes: list[dict] = []
    for scenario, dump in loaded.items():
        flows = tech_flows(dump, years, region)
        flows = flows.loc[
            pd.Series(
                [(t, m) in active for t, m in zip(flows["technology"], flows["mode"])],
                index=flows.index,
                dtype=bool,
            )
        ]
        for c, lvl in set(zip(flows["commodity"], flows["level"])):
            cmap(c, lvl)
        book = relation_bookings(dump, "CO2_Emission", years, region)
        land_techs = {k for k, r in resolved.items() if r["role"] == "land"}
        glob = relation_bookings(
            dump, "CO2_Emission_Global_Total", years, region, node_rel=GLOBAL_NODE
        )
        land = glob.loc[
            pd.Series(
                [
                    (t, m) in land_techs
                    for t, m in zip(glob["technology"], glob["mode"])
                ],
                index=glob.index,
                dtype=bool,
            )
        ]
        for year in years:
            t, n = build_year(
                flows, book, land, resolved, maps, cmap, absorb, scenario, year
            )
            for k in rows:
                rows[k] += t[k]
            contents += t["contents"]
            notes += n
    tables = {
        k: pd.DataFrame(v, columns=["scenario", "year", *TABLE_COLUMNS[k]])
        for k, v in rows.items()
    }
    baseline, policy = list(dumps)
    notes += relabel_gaining_none(tables["end_use"], baseline, policy)
    resolved_df = pd.DataFrame(
        [
            {
                "technology": t,
                "mode": m,
                **{k: v for k, v in r.items() if k not in ("technology", "mode")},
            }
            for (t, m), r in sorted(resolved.items())
        ]
    )
    notes_df = pd.DataFrame(notes, columns=["scenario", "year", "item", "amount"])
    contents_df = pd.DataFrame(
        contents,
        columns=[
            "scenario",
            "year",
            "carrier",
            "source",
            "technology",
            "mode",
            "amount",
            "co2",
            "content",
        ],
    )
    return tables, notes_df, resolved_df, contents_df


def relabel_gaining_none(
    end_use: pd.DataFrame, baseline: str, policy: str, tol: float = 1e-9
) -> list[dict]:
    """Relabel, in place, a group labelled none that gains share in some year as 'fuel shift: other'.

    The calculator refuses a none group that gains share. A group on coal or oil that gains
    share in the policy scenario (usually by a fraction of a percent, when another group
    shrinks) is then a fuel shift to another fuel. Each relabelled group is logged with
    its largest gain so the decision is visible.
    """  # noqa: E501
    notes = []
    eu = end_use
    share = eu["service_delivered"] / eu.groupby(["scenario", "year", "service"])[
        "service_delivered"
    ].transform("sum")
    s = (
        eu.assign(share=share.fillna(0.0))
        .pivot_table(
            index=["year", "service", "group"],
            columns="scenario",
            values="share",
            aggfunc="sum",
        )
        .fillna(0.0)
    )
    if baseline not in s.columns or policy not in s.columns:
        return notes
    demand = (
        eu.pivot_table(
            index=["year", "service"],
            columns="scenario",
            values="service_delivered",
            aggfunc="sum",
        )
        .reindex(columns=[baseline, policy])
        .fillna(0.0)
    )
    both = demand[
        (demand[baseline] > 0) & (demand[policy] > 0)
    ].index  # else the calculator copies the shares
    s = s[[(y, svc) in both for y, svc, _ in s.index]]
    gain = (s[policy] - s[baseline]).groupby(level=["service", "group"]).max()
    labels = eu.groupby(["service", "group"])["label"].first()
    for (service, group), g in gain.items():
        if (
            labels[(service, group)] == "none"
            and g > tol
            and len(gain.xs(service, level="service")) > 1
        ):
            eu.loc[(eu["service"] == service) & (eu["group"] == group), "label"] = (
                "fuel shift: other"
            )
            notes.append(
                {
                    "scenario": "",
                    "year": int(
                        s.xs((service, group), level=["service", "group"]).index[
                            (s[policy] - s[baseline])
                            .xs((service, group), level=["service", "group"])
                            .argmax()
                        ]
                    ),
                    "item": f"relabelled none -> fuel shift: other: {service} / {group}, largest share gain",  # noqa: E501
                    "amount": float(g),
                }
            )
    return notes


def write_tables(tables: dict[str, pd.DataFrame], out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    for name, df in tables.items():
        df.to_csv(out / f"{name}.csv", index=False)


def read_tables(folder: Path) -> dict[str, pd.DataFrame]:
    out = {}
    for name in TABLE_COLUMNS:
        f = Path(folder) / f"{name}.csv"
        if f.is_file():
            df = pd.read_csv(f, keep_default_na=False, na_values=[""])
            for col in ("factor", "serves", "label"):
                if col in df.columns:
                    df[col] = df[col].fillna("")
            out[name] = df
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--baseline",
        type=Path,
        required=True,
        help="dump folder of the baseline scenario",
    )
    p.add_argument(
        "--policy", type=Path, required=True, help="dump folder of the policy scenario"
    )
    p.add_argument("--out", type=Path, required=True)
    p.add_argument(
        "--absorb",
        action="append",
        default=[],
        help="carrier whose unused output is charged to its used output instead of the line",  # noqa: E501
    )
    args = p.parse_args(argv)
    dumps = {args.baseline.name: args.baseline, args.policy.name: args.policy}
    if len(dumps) != 2:
        p.error("baseline and policy dumps have the same folder name")
    tables, notes, resolved, contents = build(dumps, absorb=set(args.absorb))
    write_tables(tables, args.out)
    contents.to_csv(args.out / "carbon_contents.csv", index=False)
    notes.to_csv(args.out / "build_notes.csv", index=False)
    resolved.to_csv(args.out / "resolved_mapping.csv", index=False)
    print(f"wrote {', '.join(tables)} to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
