"""Attribute the CO2 difference between a baseline and a policy scenario to strategies.

Implements method.md (in this folder): the identity and carrier intensities of
section 3, the ordered bars of section 4, the carrier and power splits of
section 5, the switch pairs of section 6, the edge rules of section 7, the lines
and trade parts of section 8 and the factor mapping of section 9. Input and
output tables are those of section 14. Pure functions on tables; nothing here
reads the model.

    from attribution import attribute
    out = attribute(tables, baseline="chn_baseline_sf", policy="chn_nz2060_sf")

`tables` maps each input table name to a long-format DataFrame with `scenario`
and `year` columns. Bars are baseline minus policy: a positive bar is a
reduction.

A switch pair in which a group labelled `none` gains no more than the share
tolerance (numerical noise) is credited under efficiency; the document is
silent on where such a pair goes.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np
import pandas as pd

# Tolerances of the consistency checks on input (section 14): relative, absolute,
# and the share a group labelled none may gain before it is refused.
TOL = 1e-6
ABS_TOL = 1e-9
SHARE_TOL = 1e-9

SCHEMA: dict[str, list[str]] = {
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
KEYS: dict[str, list[str]] = {
    "end_use": ["service", "group"],
    "group_inputs": ["service", "group", "carrier"],
    "group_capture": ["service", "group"],
    "carriers": ["carrier"],
    "carrier_inputs": ["carrier", "input_carrier"],
    "power_mix": ["source"],
    "power_inputs": ["source", "input_carrier"],
    "process": ["process"],
    "lines": ["line"],
    "totals": [],
}
# Columns that may be blank. carriers.label is required for produced carriers and
# carriers.import_content where imports are positive; both are checked apart.
OPTIONAL = {
    "end_use": {"factor", "serves"},
    "process": {"serves"},
    "carriers": {"label", "import_content"},
}
REQUIRED_TABLES = ("end_use", "group_inputs", "carriers", "totals")
NON_NEGATIVE = (
    "service_delivered",
    "amount",
    "delivered",
    "imports",
    "generation",
    "gross_co2",
    "captured_co2",
    "solid_carbon",
)
SERVICE_KINDS = {"domestic", "export"}
FACTORS = {"removed by technology"}
GROUP_LABELS = {
    "electrification",
    "fuel shift: hydrogen",
    "fuel shift: ammonia",
    "fuel shift: methanol",
    "fuel shift: other",
    "trade",
    "none",
}
CARRIER_KINDS = {"produced", "direct"}
CARRIER_LABELS = {"power", "hydrogen", "ammonia", "methanol", "other"}
CATEGORIES = {"renewables", "nuclear", "fossil with capture", "unabated fossil"}
LINES = {
    "stored biogenic",
    "stored air-captured",
    "land use",
    "exported fuels",
    "products",
    "unused output",
}
BAR_NAMES = (
    "demand",
    "efficiency",
    "cleaner carriers",
    "switch",
    "fuel supply",
    "capture",
)
LOSSES = "losses and storage"


# --- input checks -------------------------------------------------------------


def _blank(value) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    return isinstance(value, str) and not value.strip()


def _row(table: str, rec: dict) -> str:
    keys = KEYS[table]
    return ", ".join(f"{k}={rec.get(k)}" for k in keys) if keys else "the row"


def _fail(table: str, scenario, year, row: str, problem: str) -> ValueError:
    return ValueError(
        f"{table}: scenario {scenario}, year {year}, row {row}: {problem}"
    )


def _differs(a: float, b: float) -> bool:
    return abs(a - b) > max(TOL * max(abs(a), abs(b)), ABS_TOL)


def _check_table(name: str, df: pd.DataFrame, scenarios: tuple[str, str]) -> list[dict]:  # noqa: C901
    """Row-level checks; returns the records of the two scenarios."""
    missing = [c for c in ["scenario", "year", *SCHEMA[name]] if c not in df.columns]
    if missing:
        raise ValueError(f"{name}: columns missing: {', '.join(missing)}")
    required = ["scenario", "year"] + [
        c for c in SCHEMA[name] if c not in OPTIONAL.get(name, set())
    ]
    records = []
    for idx, rec in enumerate(df.to_dict("records")):
        for col in ("scenario", "year"):
            if _blank(rec[col]):
                raise _fail(
                    name,
                    rec.get("scenario"),
                    rec.get("year"),
                    f"#{idx} ({_row(name, rec)})",
                    f"missing value in {col}",
                )
        if rec["scenario"] not in scenarios:
            continue
        rec["year"] = int(rec["year"])
        records.append(rec)
    seen: set = set()
    for rec in records:
        s, y, row = rec["scenario"], rec["year"], _row(name, rec)
        for col in required:
            if _blank(rec[col]):
                raise _fail(name, s, y, row, f"missing value in {col}")
        for col in OPTIONAL.get(name, set()):
            if _blank(rec[col]):
                rec[col] = "" if col != "import_content" else math.nan
        if name == "carriers":
            if rec["kind"] == "produced" and _blank(rec["label"]):
                raise _fail(
                    name, s, y, row, "missing value in label of a produced carrier"
                )
            if rec["imports"] > 0 and _blank(rec["import_content"]):
                raise _fail(
                    name, s, y, row, "missing value in import_content with imports"
                )
        _check_vocabulary(name, rec, s, y, row)
        for col in NON_NEGATIVE:
            if col in rec and rec[col] < 0:
                raise _fail(name, s, y, row, f"negative {col} {rec[col]}")
        key = (s, y, *(rec[k] for k in KEYS[name]))
        if key in seen:
            raise _fail(name, s, y, row, "duplicate key")
        seen.add(key)
    return records


def _check_vocabulary(name: str, rec: dict, s, y, row: str) -> None:
    allowed: list[tuple[str, set[str]]] = []
    if name == "end_use":
        allowed = [("kind", SERVICE_KINDS), ("label", GROUP_LABELS)]
        if rec["factor"] and rec["factor"] not in FACTORS:
            raise _fail(
                name,
                s,
                y,
                row,
                f"factor {rec['factor']!r} not one of {sorted(FACTORS)}",
            )
    elif name == "carriers":
        allowed = [("kind", CARRIER_KINDS)]
        if rec["kind"] == "produced":
            allowed.append(("label", CARRIER_LABELS))
    elif name == "power_mix":
        allowed = [("category", CATEGORIES)]
    elif name == "lines":
        allowed = [("line", LINES)]
    for col, values in allowed:
        if rec[col] not in values:
            raise _fail(
                name, s, y, row, f"{col} {rec[col]!r} not one of {sorted(values)}"
            )


def validate(  # noqa: C901
    tables: dict[str, pd.DataFrame], baseline: str, policy: str
) -> dict[str, list[dict]]:
    """Apply the checks of section 14; return the records of both scenarios by table.

    Raises ValueError naming table, scenario, year and row for every defect.
    """
    scenarios = (baseline, policy)
    if baseline == policy:
        raise ValueError(
            f"scenario {baseline}, year -, row -: baseline and policy are the same scenario"  # noqa: E501
        )
    records: dict[str, list[dict]] = {}
    for name in SCHEMA:
        df = tables.get(name)
        if df is None:
            if name in REQUIRED_TABLES:
                raise ValueError(f"table {name} is missing")
            df = pd.DataFrame(columns=["scenario", "year", *SCHEMA[name]])
        records[name] = _check_table(name, df, scenarios)

    years = {s: {} for s in scenarios}
    for name, recs in records.items():
        for rec in recs:
            years[rec["scenario"]].setdefault(rec["year"], (name, rec))
    for s in scenarios:
        if not years[s]:
            raise ValueError(
                f"scenario {s}, year -, row -: no rows for this scenario in any table"
            )
    for s, other in ((baseline, policy), (policy, baseline)):
        for y, (name, rec) in sorted(years[s].items()):
            if y not in years[other]:
                raise _fail(
                    name,
                    s,
                    y,
                    _row(name, rec),
                    f"year {y} is in {s} and not in {other}",
                )
    for y in sorted(years[baseline]):
        for s in scenarios:
            _check_scenario_year(records, s, y)
        _check_constants(records, y)
    return records


def _select(records: dict[str, list[dict]], scenario, year) -> dict[str, list[dict]]:
    return {
        n: [r for r in recs if r["scenario"] == scenario and r["year"] == year]
        for n, recs in records.items()
    }


def _check_scenario_year(records: dict[str, list[dict]], s, y) -> None:  # noqa: C901
    t = _select(records, s, y)
    if not t["totals"]:
        raise _fail("totals", s, y, "the row", "no totals row")
    activity = (
        [r["service_delivered"] for r in t["end_use"]]
        + [r["amount"] for r in t["group_inputs"]]
        + [r["delivered"] for r in t["carriers"]]
        + [r["amount"] for r in t["carrier_inputs"]]
        + [r["generation"] for r in t["power_mix"]]
    )
    if not any(activity):
        raise _fail("end_use", s, y, "all rows", "no activity: all amounts are zero")

    power = [
        r for r in t["carriers"] if r["kind"] == "produced" and r["label"] == "power"
    ]
    if len(power) != 1:
        raise _fail(
            "carriers",
            s,
            y,
            ", ".join(_row("carriers", r) for r in power) or "none",
            f"{len(power)} carriers labelled power, need exactly one",
        )
    el = power[0]["carrier"]

    end_use = {(r["service"], r["group"]): r for r in t["end_use"]}
    for table, col in (("group_inputs", "amount"), ("group_capture", "captured_co2")):
        for r in t[table]:
            group = end_use.get((r["service"], r["group"]))
            if group is None:
                raise _fail(table, s, y, _row(table, r), "group absent from end_use")
            if r[col] > 0 and group["service_delivered"] == 0:
                raise _fail(
                    table, s, y, _row(table, r), f"{col} with zero service delivered"
                )
    services = {r["service"]: r for r in records["end_use"] if r["year"] == y}
    for table in ("end_use", "process"):
        for r in t[table]:
            target = services.get(r["serves"]) if r["serves"] else None
            if r["serves"] and (
                target is None
                or target["kind"] != "domestic"
                or target["serves"]
                or target["factor"]
            ):
                raise _fail(
                    table,
                    s,
                    y,
                    _row(table, r),
                    f"serves {r['serves']!r}, which is not a domestic service without serves and factor",  # noqa: E501
                )
    for r in t["group_inputs"]:
        if r["amount"] > 0 and end_use[(r["service"], r["group"])]["label"] == "trade":
            raise _fail(
                "group_inputs",
                s,
                y,
                _row("group_inputs", r),
                "an imports group has inputs",
            )

    carriers = {r["carrier"]: r for r in t["carriers"]}
    for table, col in (
        ("group_inputs", "carrier"),
        ("carrier_inputs", "carrier"),
        ("carrier_inputs", "input_carrier"),
        ("power_inputs", "input_carrier"),
    ):
        for r in t[table]:
            if r[col] not in carriers:
                raise _fail(
                    table,
                    s,
                    y,
                    _row(table, r),
                    f"carrier {r[col]!r} absent from carriers",
                )
    for r in t["carrier_inputs"]:
        if carriers[r["carrier"]]["kind"] == "direct":
            raise _fail(
                "carrier_inputs",
                s,
                y,
                _row("carrier_inputs", r),
                "a direct fuel has carrier inputs",
            )

    uses = {c: 0.0 for c in carriers}
    made_from = {c: 0.0 for c in carriers}
    for r in t["group_inputs"]:
        uses[r["carrier"]] += r["amount"]
    for r in t["carrier_inputs"]:
        uses[r["input_carrier"]] += r["amount"]
        made_from[r["carrier"]] += r["amount"]
    for c, r in carriers.items():
        row = _row("carriers", r)
        if r["imports"] > r["delivered"]:
            raise _fail(
                "carriers",
                s,
                y,
                row,
                f"imports {r['imports']} larger than delivered {r['delivered']}",
            )
        if _differs(r["delivered"], uses[c]):
            raise _fail(
                "carriers",
                s,
                y,
                row,
                f"delivered {r['delivered']} differs from the sum of its uses {uses[c]}",  # noqa: E501
            )
        if r["delivered"] - r["imports"] == 0 and (
            r["direct_co2"] != 0 or made_from[c] > 0
        ):
            raise _fail(
                "carriers",
                s,
                y,
                row,
                "direct CO2 or inputs with no domestic production",
            )

    _check_power(t, s, y, carriers[el])


def _check_power(t: dict[str, list[dict]], s, y, el: dict) -> None:
    sources = {r["source"]: r for r in t["power_mix"]}
    inputs_by_source: dict[str, float] = {k: 0.0 for k in sources}
    by_carrier: dict[str, float] = {}
    for r in t["power_inputs"]:
        row = _row("power_inputs", r)
        if r["source"] not in sources:
            raise _fail("power_inputs", s, y, row, "source absent from power_mix")
        if r["input_carrier"] == el["carrier"]:
            raise _fail(
                "power_inputs",
                s,
                y,
                row,
                "electricity taken by electricity belongs in carrier_inputs only",
            )
        inputs_by_source[r["source"]] += r["amount"]
        by_carrier[r["input_carrier"]] = (
            by_carrier.get(r["input_carrier"], 0.0) + r["amount"]
        )
    for k, r in sources.items():
        if r["generation"] == 0 and (r["co2"] != 0 or inputs_by_source[k] > 0):
            raise _fail(
                "power_mix",
                s,
                y,
                _row("power_mix", r),
                "CO2 or inputs with zero generation",
            )
    row = _row("carriers", el)
    co2 = sum(r["co2"] for r in sources.values())
    if _differs(co2, el["direct_co2"]):
        raise _fail(
            "power_mix",
            s,
            y,
            row,
            f"co2 of sources {co2} differs from direct_co2 of electricity {el['direct_co2']}",  # noqa: E501
        )
    carrier_rows = {
        r["input_carrier"]: r["amount"]
        for r in t["carrier_inputs"]
        if r["carrier"] == el["carrier"] and r["input_carrier"] != el["carrier"]
    }
    for c in sorted(set(carrier_rows) | set(by_carrier)):
        if _differs(by_carrier.get(c, 0.0), carrier_rows.get(c, 0.0)):
            raise _fail(
                "power_inputs",
                s,
                y,
                f"input_carrier={c}",
                f"sources take {by_carrier.get(c, 0.0)}, carrier_inputs of electricity {carrier_rows.get(c, 0.0)}",  # noqa: E501
            )
    generation = sum(r["generation"] for r in sources.values())
    if (generation > 0) != (el["delivered"] - el["imports"] > 0):
        raise _fail(
            "power_mix",
            s,
            y,
            row,
            f"generation {generation} against domestic electricity {el['delivered'] - el['imports']}",  # noqa: E501
        )


def _check_constants(records: dict[str, list[dict]], y) -> None:
    """Attributes that must agree within a service, carrier or source in one year."""
    plan = (
        ("end_use", ("service",), ("kind", "factor", "serves")),
        ("end_use", ("service", "group"), ("label",)),
        ("carriers", ("carrier",), ("kind", "label")),
        ("power_mix", ("source",), ("category",)),
        ("process", ("process",), ("serves",)),
    )
    for table, key, cols in plan:
        first: dict = {}
        for r in records[table]:
            if r["year"] != y:
                continue
            k = tuple(r[c] for c in key)
            values = tuple(r[c] for c in cols)
            if k not in first:
                first[k] = values
            elif first[k] != values:
                raise _fail(
                    table,
                    r["scenario"],
                    y,
                    _row(table, r),
                    f"{', '.join(cols)} {values} differ from {first[k]} elsewhere in the same {key[-1]}",  # noqa: E501
                )
    scenarios_of: dict[str, dict] = {}
    for r in records["lines"]:
        if r["year"] == y:
            scenarios_of.setdefault(r["line"], {})[r["scenario"]] = r
    for by_scenario in scenarios_of.values():
        if len(by_scenario) == 1:
            ((s, r),) = by_scenario.items()
            raise _fail(
                "lines", s, y, _row("lines", r), "line given in this scenario only"
            )


# --- one scenario-year as a state ---------------------------------------------


@dataclass(frozen=True)
class State:
    scenario: str
    year: int
    services: dict  # service -> {"kind", "factor", "serves", "groups": {group: (label, delivered)}}  # noqa: E501
    group_inputs: dict  # (service, group) -> {carrier: amount}
    group_capture: dict  # (service, group) -> captured CO2
    carriers: dict  # carrier -> record
    carrier_inputs: dict  # carrier -> {input carrier: amount}
    power_mix: dict  # source -> record
    power_inputs: dict  # source -> {input carrier: amount}
    process: dict  # process -> record
    lines: dict  # line -> CO2
    total: float


def build_state(records: dict[str, list[dict]], scenario: str, year: int) -> State:
    t = _select(records, scenario, year)
    services: dict = {}
    for r in t["end_use"]:
        svc = services.setdefault(
            r["service"],
            {
                "kind": r["kind"],
                "factor": r["factor"],
                "serves": r["serves"],
                "groups": {},
            },
        )
        svc["groups"][r["group"]] = (r["label"], float(r["service_delivered"]))

    def nested(rows, outer, inner):
        out: dict = {}
        for r in rows:
            out.setdefault(outer(r), {})[r[inner]] = float(r["amount"])
        return out

    return State(
        scenario=scenario,
        year=year,
        services=services,
        group_inputs=nested(
            t["group_inputs"], lambda r: (r["service"], r["group"]), "carrier"
        ),
        group_capture={
            (r["service"], r["group"]): float(r["captured_co2"])
            for r in t["group_capture"]
        },
        carriers={r["carrier"]: r for r in t["carriers"]},
        carrier_inputs=nested(
            t["carrier_inputs"], lambda r: r["carrier"], "input_carrier"
        ),
        power_mix={r["source"]: r for r in t["power_mix"]},
        power_inputs=nested(t["power_inputs"], lambda r: r["source"], "input_carrier"),
        process={r["process"]: r for r in t["process"]},
        lines={r["line"]: float(r["co2"]) for r in t["lines"]},
        total=float(t["totals"][0]["co2"]),
    )


# --- carriers (sections 3 and 5) ----------------------------------------------


@dataclass(frozen=True)
class Carriers:
    """Per-unit rows of one scenario after the edge rules of section 7."""

    names: list[str]
    direct: np.ndarray  # direct_co2 per unit delivered
    a: np.ndarray  # A': carrier j taken per unit of carrier k delivered
    q: np.ndarray  # imported share
    content: np.ndarray  # import content
    ci: np.ndarray  # CO2 per unit delivered


def _delivered(st: State, carrier: str) -> float:
    row = st.carriers.get(carrier)
    return float(row["delivered"]) if row else 0.0


def carrier_names(st: State, other: State) -> list[str]:
    """Carriers delivered in at least one of the two scenarios."""
    return sorted(
        c
        for c in set(st.carriers) | set(other.carriers)
        if _delivered(st, c) > 0 or _delivered(other, c) > 0
    )


def _unit_rows(st: State, other: State, names: list[str]):
    n = len(names)
    direct, q, content, a = np.zeros(n), np.zeros(n), np.zeros(n), np.zeros((n, n))
    index = {c: i for i, c in enumerate(names)}
    for i, c in enumerate(names):
        src = st if _delivered(st, c) > 0 else other
        row = src.carriers[c]
        delivered = float(row["delivered"])
        direct[i] = row["direct_co2"] / delivered
        q[i] = row["imports"] / delivered
        content[i] = row["import_content"] if row["imports"] > 0 else math.nan
        for j, amount in src.carrier_inputs.get(c, {}).items():
            if amount:
                a[i, index[j]] = amount / delivered
    return direct, a, q, content


def carrier_intensities(
    st: State, other: State, names: list[str] | None = None
) -> Carriers:
    """Solve CI = d' + A' CI for all carriers of `st`, borrowing rows from `other`."""
    names = carrier_names(st, other) if names is None else names
    direct, a, q, content = _unit_rows(st, other, names)
    _, _, q_other, content_other = _unit_rows(other, st, names)
    content = np.where(q > 0, content, np.where(q_other > 0, content_other, 0.0))
    try:
        ci = np.linalg.solve(np.eye(len(names)) - a, direct + q * content)
    except np.linalg.LinAlgError as err:
        raise _fail(
            "carrier_inputs",
            st.scenario,
            st.year,
            "all carriers",
            "carriers feed each other in a loop with no net output",
        ) from err
    scale = max(1.0, float(np.max(np.abs(ci)))) if len(ci) else 1.0
    for c, value in zip(names, ci):
        if value < -1e-9 * scale or not math.isfinite(value):
            row = (
                f"carrier={c}"
                if _delivered(st, c) > 0
                else f"carrier={c}, rows taken from scenario {other.scenario}"
            )
            raise _fail(
                "carriers",
                st.scenario,
                st.year,
                row,
                f"intensity {value} is negative or not finite",
            )
    return Carriers(names, direct, a, q, content, ci)


def identity_emissions(st: State, car: Carriers) -> float:
    """Emissions of the identity of section 3 with the actual amounts of `st`."""
    ci = dict(zip(car.names, car.ci))
    used = sum(
        amount * ci[c]
        for inputs in st.group_inputs.values()
        for c, amount in inputs.items()
        if amount
    )
    return used - sum(st.group_capture.values())


def table_emissions(st: State) -> float:
    """CO2 the tables book: direct CO2 and import content of every carrier, less capture at users."""  # noqa: E501
    booked = sum(
        r["direct_co2"]
        + (r["imports"] * r["import_content"] if r["imports"] > 0 else 0.0)
        for r in st.carriers.values()
    )
    return booked - sum(st.group_capture.values())


def _domestic_unit(car: Carriers, other: Carriers, ci2: np.ndarray) -> np.ndarray:
    """m: CO2 of one unit made in China, inputs at policy intensities (section 5)."""
    own = (car.direct + car.a @ ci2) / np.where(car.q < 1, 1 - car.q, 1.0)
    borrowed = (other.direct + other.a @ ci2) / np.where(other.q < 1, 1 - other.q, 1.0)
    return np.where(car.q < 1, own, np.where(other.q < 1, borrowed, 0.0))


# --- services (sections 4 and 6) ----------------------------------------------


@dataclass(frozen=True)
class ServicePair:
    name: str
    kind: str
    factor: str
    serves: str
    labels: dict
    d1: float
    d2: float
    u1: dict
    u2: dict
    e1: dict
    e2: dict
    k1: dict
    k2: dict


def _service_side(st: State, name: str):
    svc = st.services.get(name)
    groups = svc["groups"] if svc else {}
    total = sum(d for _, d in groups.values())
    u, e, k = {}, {}, {}
    for g, (_, delivered) in groups.items():
        if delivered > 0:
            u[g] = delivered / total
            e[g] = {
                c: amt / delivered
                for c, amt in st.group_inputs.get((name, g), {}).items()
                if amt
            }
            k[g] = st.group_capture.get((name, g), 0.0) / delivered
    return total, u, e, k


def service_pair(name: str, b: State, p: State) -> ServicePair:
    """Shares, inputs and capture per unit of both scenarios after the edge rules of section 7."""  # noqa: E501
    meta = p.services.get(name) or b.services[name]
    labels = {
        g: lab
        for st in (b, p)
        for g, (lab, _) in st.services.get(name, {"groups": {}})["groups"].items()
    }
    d1, u1, e1, k1 = _service_side(b, name)
    d2, u2, e2, k2 = _service_side(p, name)
    if d1 == 0 and d2 > 0:
        u1, e1, k1 = dict(u2), dict(e2), {g: 0.0 for g in u2}
    elif d2 == 0 and d1 > 0:
        u2, e2, k2 = dict(u1), dict(e1), dict(k1)
    else:
        for g in set(e1) | set(e2):
            if g not in e1:
                e1[g], k1[g] = e2[g], 0.0
            if g not in e2:
                e2[g], k2[g] = e1[g], 0.0
    groups = sorted(set(e1) | set(e2))
    return ServicePair(
        name,
        meta["kind"],
        meta["factor"],
        meta["serves"],
        labels,
        d1,
        d2,
        {g: u1.get(g, 0.0) for g in groups},
        {g: u2.get(g, 0.0) for g in groups},
        e1,
        e2,
        {g: k1.get(g, 0.0) for g in groups},
        {g: k2.get(g, 0.0) for g in groups},
    )


def _dot(e: dict, ci: dict) -> float:
    return sum(v * ci[c] for c, v in e.items())


def service_bars(sp: ServicePair, ci1: dict, ci2: dict, produced: set) -> dict:
    """The six bars of section 4 for one service, with J* and the baseline unit emission."""  # noqa: E501
    groups = sorted(sp.u1)
    j1 = {g: _dot(sp.e1[g], ci1) - sp.k1[g] for g in groups}
    jstar = {
        g: sum(v * (ci2[c] if c in produced else ci1[c]) for c, v in sp.e2[g].items())
        - sp.k1[g]
        for g in groups
    }

    def by_carrier(e: dict, which: set, weight: dict) -> float:
        return sum(
            weight[g]
            * sum(v * (ci1[c] - ci2[c]) for c, v in e[g].items() if c in which)
            for g in groups
        )

    direct = set(ci1) - produced
    efficiency = sum(
        sp.u1[g]
        * sum(
            (sp.e1[g].get(c, 0.0) - sp.e2[g].get(c, 0.0)) * ci1[c]
            for c in set(sp.e1[g]) | set(sp.e2[g])
        )
        for g in groups
    )
    bars = {
        "demand": (sp.d1 - sp.d2) * sum(sp.u1[g] * j1[g] for g in groups),
        "efficiency": sp.d2 * efficiency,
        "cleaner carriers": sp.d2 * by_carrier(sp.e2, produced, sp.u1),
        "switch": sp.d2 * sum((sp.u1[g] - sp.u2[g]) * jstar[g] for g in groups),
        "fuel supply": sp.d2 * by_carrier(sp.e2, direct, sp.u2),
        "capture": sp.d2 * sum(sp.u2[g] * (sp.k2[g] - sp.k1[g]) for g in groups),
    }
    return {
        "bars": bars,
        "jstar": jstar,
        "unit_emission": sum(sp.u1[g] * j1[g] for g in groups),
    }


def _pairs(d2: float, s1: dict, s2: dict, value: dict) -> list[tuple[str, str, float]]:
    """Proportional pairing of section 6: (losing, gaining, value of the pair)."""
    lost = {g: s1[g] - s2[g] for g in s1 if s1[g] > s2[g]}
    gained = {g: s2[g] - s1[g] for g in s1 if s2[g] > s1[g]}
    total_lost = sum(lost.values())
    if total_lost == 0:
        return []
    return [
        (lo, g, d2 * dg * dl / total_lost * (value[lo] - value[g]))
        for g, dg in sorted(gained.items())
        for lo, dl in sorted(lost.items())
    ]


# --- one year -----------------------------------------------------------------


def _carrier_label(kind: str, label: str, cause: str) -> str:
    if cause == "import share":
        return "trade"
    if kind == "direct":
        return "fuel supply"
    if cause == "content of imports":
        return "trade"
    return {"power": "power decarbonisation", "other": "cleaner other"}.get(
        label, f"cleaner {label}"
    )


def _power_side(st: State, el: str, ci2: dict):
    """Generation per unit produced, shares, per-source f and own use per unit produced."""  # noqa: E501
    gen = {
        k: float(r["generation"])
        for k, r in st.power_mix.items()
        if r["generation"] > 0
    }
    total = sum(gen.values())
    if total == 0:
        return None
    row = st.carriers[el]
    produced = row["delivered"] - row["imports"]
    f = {
        k: (
            st.power_mix[k]["co2"]
            + sum(v * ci2[c] for c, v in st.power_inputs.get(k, {}).items() if v)
        )
        / g
        for k, g in gen.items()
    }
    own_use = st.carrier_inputs.get(el, {}).get(el, 0.0) * ci2[el] / produced
    return total / produced, {k: g / total for k, g in gen.items()}, f, own_use


def power_split(b: State, p: State, el: str, ci2: dict, scale: float) -> list[dict]:
    """Own-production term of the electricity row by category (section 5), times `scale`."""  # noqa: E501
    side1, side2 = _power_side(b, el, ci2), _power_side(p, el, ci2)
    if side1 is None and side2 is None:
        return []
    side1, side2 = side1 or side2, side2 or side1
    (g1, sh1, f1, o1), (g2, sh2, f2, o2) = side1, side2
    sources = sorted(set(sh1) | set(sh2))
    f1 = {k: f1.get(k, f2.get(k)) for k in sources}
    f2 = {k: f2.get(k, f1.get(k)) for k in sources}
    sh1 = {k: sh1.get(k, 0.0) for k in sources}
    sh2 = {k: sh2.get(k, 0.0) for k in sources}
    category = {k: r["category"] for st in (b, p) for k, r in st.power_mix.items()}
    out: dict[tuple[str, str], float] = {}

    def add(cat, part, value):
        out[(cat, part)] = out.get((cat, part), 0.0) + scale * value

    for k in sources:
        add(category[k], "within", g2 * sh2[k] * (f1[k] - f2[k]))
    for _, gaining, value in _pairs(g2, sh1, sh2, f1):
        add(category[gaining], "mix", value)
    add(LOSSES, LOSSES, (g1 - g2) * sum(sh1[k] * f1[k] for k in sources) + (o1 - o2))
    return [
        {"year": b.year, "category": c, "part": part, "value": v}
        for (c, part), v in sorted(out.items())
    ]


def attribute_year(b: State, p: State) -> dict[str, list[dict]]:  # noqa: C901
    year = b.year
    names = carrier_names(b, p)
    car2 = carrier_intensities(p, b, names)
    car1 = carrier_intensities(b, p, names)
    meta = {c: (p.carriers.get(c) or b.carriers[c]) for c in names}
    kind = {c: meta[c]["kind"] for c in names}
    label = {c: meta[c]["label"] for c in names}
    produced = {c for c in names if kind[c] == "produced"}
    el = next((c for c in names if kind[c] == "produced" and label[c] == "power"), None)
    ci1, ci2 = dict(zip(names, car1.ci)), dict(zip(names, car2.ci))
    index = {c: i for i, c in enumerate(names)}

    out: dict[str, list[dict]] = {
        k: []
        for k in (
            "bars",
            "switch_pairs",
            "carrier_split",
            "power_split",
            "trade_parts",
            "lines",
            "memo",
            "factors",
        )
    }
    factors: dict[tuple[str, str], float] = {}

    def credit(factor, part, value):
        factors[(factor, part)] = factors.get((factor, part), 0.0) + value

    w3, w5 = np.zeros(len(names)), np.zeros(len(names))
    w3_export = np.zeros(len(names))  # the part of w3 that comes from export services
    pairs = {
        name: service_pair(name, b, p)
        for name in sorted(set(b.services) | set(p.services))
    }
    results = {name: service_bars(sp, ci1, ci2, produced) for name, sp in pairs.items()}

    for name, sp in pairs.items():
        res = results[name]
        for bar in BAR_NAMES:
            out["bars"].append(
                {"year": year, "service": name, "bar": bar, "value": res["bars"][bar]}
            )
        if sp.factor:
            credit("ccs/cdr", sp.factor, sum(res["bars"].values()))
            continue
        if sp.kind == "export" and sp.d1 == 0:
            credit("trade", "trade", sum(res["bars"].values()))
            continue
        for g in sp.u1:
            for c, v in sp.e2[g].items():
                if c in produced:
                    w3[index[c]] += sp.d2 * sp.u1[g] * v
                    if sp.kind == "export":
                        w3_export[index[c]] += sp.d2 * sp.u1[g] * v
                else:
                    w5[index[c]] += sp.d2 * sp.u2[g] * v
        for g in sp.u1:
            if sp.labels[g] == "none" and sp.u2[g] - sp.u1[g] > SHARE_TOL:
                raise _fail(
                    "end_use",
                    p.scenario,
                    year,
                    f"service={name}, group={g}",
                    f"a group labelled none gains share {sp.u2[g] - sp.u1[g]}",
                )
        for losing, gaining, value in _pairs(sp.d2, sp.u1, sp.u2, res["jstar"]):
            lab = sp.labels[gaining]
            if "trade" in (sp.labels[losing], lab):
                lab = "trade"
            out["switch_pairs"].append(
                {
                    "year": year,
                    "service": name,
                    "losing_group": losing,
                    "gaining_group": gaining,
                    "label": lab,
                    "value": value,
                }
            )
            if lab.startswith("fuel shift: "):
                credit("fuel shift", lab.removeprefix("fuel shift: "), value)
            elif lab == "none":
                credit("efficiency", "efficiency", value)
            else:
                credit(lab, lab, value)
        demand = res["bars"]["demand"]
        if sp.kind == "export":
            credit("trade", "trade", demand)
        else:
            trade = (
                _trade_part(sp.serves, pairs, sp.d1) * res["unit_emission"]
                if sp.serves
                else 0.0
            )
            if sp.serves:
                out["trade_parts"].append(
                    {
                        "year": year,
                        "service_or_process": name,
                        "bar": "demand",
                        "trade_part": trade,
                        "rest": demand - trade,
                    }
                )
            credit("trade", "trade", trade)
            credit("efficiency", "less demand", demand - trade)
        credit("efficiency", "efficiency", res["bars"]["efficiency"])
        credit("ccs/cdr", "captured", res["bars"]["capture"])

    # Section 5: rows of the change in intensity, by cause.
    m1, m2 = _domestic_unit(car1, car2, car2.ci), _domestic_unit(car2, car1, car2.ci)
    causes = {
        "import share": (car2.q - car1.q) * (m1 - car1.content),
        "own production": (1 - car2.q) * (m1 - m2),
        "content of imports": car2.q * (car1.content - car2.content),
    }
    w3_rows = np.linalg.solve((np.eye(len(names)) - car1.a).T, w3)
    w3_export_rows = np.linalg.solve((np.eye(len(names)) - car1.a).T, w3_export)
    for bar, weight in (("cleaner carriers", w3_rows), ("fuel supply", w5)):
        for i, c in enumerate(names):
            if bar == "fuel supply" and kind[c] != "direct":
                continue
            for cause, term in causes.items():
                lab = _carrier_label(kind[c], label[c], cause)
                value = weight[i] * term[i]
                out["carrier_split"].append(
                    {
                        "year": year,
                        "bar": bar,
                        "originating_carrier": c,
                        "cause": cause,
                        "label": lab,
                        "value": value,
                    }
                )
                if lab == "power decarbonisation":
                    continue  # credited by category from the power split
                if lab == "trade":
                    credit("trade", "trade", value)
                elif lab in ("fuel supply", "cleaner other"):
                    credit("fuel shift", "fuel supply", value)
                elif lab == "cleaner methanol" and bar == "cleaner carriers":
                    # methanol made more cleanly and then exported is shown apart from methanol used in China  # noqa: E501
                    exported = w3_export_rows[i] * term[i]
                    if exported:
                        credit("fuel shift", "methanol for export", exported)
                    credit("fuel shift", "methanol", value - exported)
                else:
                    credit("fuel shift", lab.removeprefix("cleaner "), value)

    if el is not None:
        i_el = index[el]
        split = power_split(b, p, el, ci2, (1 - car2.q[i_el]) * w3_rows[i_el])
        own_el = w3_rows[i_el] * causes["own production"][i_el]
        split_sum = sum(row["value"] for row in split)
        if abs(split_sum - own_el) > 1e-5 * max(
            1.0, abs(own_el), sum(abs(row["value"]) for row in split)
        ):
            raise RuntimeError(
                f"year {year}: power split {split_sum} does not sum to own production {own_el}"  # noqa: E501
            )
        out["power_split"] = split
        for row in split:
            credit("power", row["category"], row["value"])

    _process_and_lines(b, p, pairs, out, credit)
    _memo(b, p, el, out["memo"])
    out["factors"] = [
        {"year": year, "factor": f, "part": part, "value": v}
        for (f, part), v in factors.items()
    ]
    return out


def _trade_part(serves: str, pairs: dict, base: float) -> float:
    """h1 × X of section 8: `base` is the baseline heat or gross process CO2 for material `serves`."""  # noqa: E501
    material = pairs[serves]
    trade_groups = [g for g, lab in material.labels.items() if lab == "trade"]
    q1 = sum(material.u1.get(g, 0.0) for g in trade_groups)
    q2 = sum(material.u2.get(g, 0.0) for g in trade_groups)
    exports = [x for x in pairs.values() if x.kind == "export" and x.serves == serves]
    ex1, ex2 = sum(x.d1 for x in exports), sum(x.d2 for x in exports)
    made = material.d1 * (1 - q1) + ex1
    if made == 0:
        return 0.0
    moved = material.d2 * (q2 - q1) + (ex1 - ex2)
    return base / made * moved


def _process_and_lines(b: State, p: State, pairs: dict, out: dict, credit) -> None:
    year = b.year
    gross_bar = captured_bar = 0.0
    for name in sorted(set(b.process) | set(p.process)):
        r1, r2 = b.process.get(name), p.process.get(name)
        g1 = r1["gross_co2"] if r1 else 0.0
        g2 = r2["gross_co2"] if r2 else 0.0
        c1 = r1["captured_co2"] if r1 else 0.0
        c2 = r2["captured_co2"] if r2 else 0.0
        serves = (r2 or r1)["serves"]
        trade = 0.0
        if serves:
            trade = _trade_part(serves, pairs, g1)
            out["trade_parts"].append(
                {
                    "year": year,
                    "service_or_process": name,
                    "bar": "process CO2",
                    "trade_part": trade,
                    "rest": g1 - g2 - trade,
                }
            )
        credit("trade", "trade", trade)
        credit("efficiency", "less demand", g1 - g2 - trade)
        credit("ccs/cdr", "captured", c2 - c1)
        gross_bar += g1 - g2
        captured_bar += c2 - c1
    out["lines"] += [
        {"year": year, "line": "process CO2", "value": gross_bar},
        {"year": year, "line": "process CO2 captured", "value": captured_bar},
    ]
    placement = {
        "stored biogenic": ("ccs/cdr", "removed by technology"),
        "stored air-captured": ("ccs/cdr", "removed by technology"),
        "land use": ("ccs/cdr", "land use"),
        "exported fuels": ("trade", "trade"),
        "products": ("products", "products"),
        "unused output": ("unused output", "unused output"),
    }
    for line in sorted(LINES):
        value = b.lines.get(line, 0.0) - p.lines.get(line, 0.0)
        out["lines"].append({"year": year, "line": line, "value": value})
        credit(*placement[line], value)
    gap = gap_of(b, p) - gap_of(p, b)
    out["lines"].append({"year": year, "line": "gap", "value": gap})
    credit("gap", "gap", gap)


def gap_of(st: State, other: State) -> float:
    """Total CO2 of `st` minus the identity, the process rows and the lines."""
    process = sum(r["gross_co2"] - r["captured_co2"] for r in st.process.values())
    identity = identity_emissions(st, carrier_intensities(st, other))
    return st.total - identity - process - sum(st.lines.values())


def _memo(b: State, p: State, el: str, memo: list[dict]) -> None:
    for st in (b, p):
        generation = sum(float(r["generation"]) for r in st.power_mix.values())
        items = []
        for c in sorted(st.carrier_inputs):
            amount = st.carrier_inputs[c].get(el, 0.0)
            if c != el and amount:
                items.append((f"electricity to make {c}", amount))
                items.append(
                    (
                        f"electricity to make {c}, share of generation",
                        amount / generation if generation else math.nan,
                    )
                )
        items += [
            ("captured at users", sum(st.group_capture.values())),
            (
                "captured at carrier plants",
                sum(r["captured_co2"] for r in st.carriers.values()),
            ),
            ("captured at kilns", sum(r["captured_co2"] for r in st.process.values())),
            (
                "solid carbon stored",
                sum(r["solid_carbon"] for r in st.carriers.values()),
            ),
        ]
        items += [
            (f"captured at carrier plants: {c}", r["captured_co2"])
            for c, r in sorted(st.carriers.items())
            if r["captured_co2"]
        ]
        memo += [
            {"year": st.year, "scenario": st.scenario, "item": i, "value": v}
            for i, v in items
        ]


OUTPUT_COLUMNS = {
    "bars": ["year", "service", "bar", "value"],
    "switch_pairs": [
        "year",
        "service",
        "losing_group",
        "gaining_group",
        "label",
        "value",
    ],
    "carrier_split": ["year", "bar", "originating_carrier", "cause", "label", "value"],
    "power_split": ["year", "category", "part", "value"],
    "trade_parts": ["year", "service_or_process", "bar", "trade_part", "rest"],
    "lines": ["year", "line", "value"],
    "memo": ["year", "scenario", "item", "value"],
    "factors": ["year", "factor", "part", "value"],
}


def attribute(
    tables: dict[str, pd.DataFrame], baseline: str, policy: str
) -> dict[str, pd.DataFrame]:
    """All output tables of section 14 for every year the two scenarios share."""
    records = validate(tables, baseline, policy)
    years = sorted({r["year"] for recs in records.values() for r in recs})
    rows: dict[str, list[dict]] = {k: [] for k in OUTPUT_COLUMNS}
    for year in years:
        result = attribute_year(
            build_state(records, baseline, year), build_state(records, policy, year)
        )
        for k in rows:
            rows[k] += result[k]
    return {k: pd.DataFrame(v, columns=OUTPUT_COLUMNS[k]) for k, v in rows.items()}
