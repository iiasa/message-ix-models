"""Tests of the CO2 attribution calculator: section 14 of its method.md. No model, no platform.

Each case is built from a compact description of two states: services with
groups and inputs per unit of service, and carriers with recipes per unit made
in China. The builder solves the carrier balances so that `delivered` covers
every use, as the contract requires, and writes the input tables.
"""  # noqa: E501

from __future__ import annotations

import dataclasses
import math

import numpy as np
import pandas as pd

from message_ix_models.project.efc.co2_attribution.attribution import (
    attribute,
    build_state,
    carrier_intensities,
    identity_emissions,
    table_emissions,
    validate,
)

B, P = "base", "pol"


def check(name: str, ok: bool, detail: str = "") -> bool:
    assert ok, f"{name} ({detail})" if detail else name
    return ok


def close(a: float, b: float, rel: float = 1e-9) -> bool:
    return abs(a - b) <= rel * max(1.0, abs(a), abs(b))


# --- builder ------------------------------------------------------------------


def grp(label, delivered, inputs=None, capture=0.0):
    """A group: service delivered, carriers per unit of service, CO2 captured per unit."""  # noqa: E501
    return {
        "label": label,
        "delivered": delivered,
        "inputs": inputs or {},
        "capture": capture,
    }


def svc(groups, kind="domestic", factor="", serves="", sector="test"):
    return {
        "kind": kind,
        "factor": factor,
        "serves": serves,
        "sector": sector,
        "groups": groups,
    }


def fuel(content, q=0.0, ic=None):
    """A direct fuel: CO2 per unit of domestic supply, imported share and import content."""  # noqa: E501
    return {
        "kind": "direct",
        "label": "",
        "direct": content,
        "q": q,
        "ic": ic,
        "inputs": {},
    }


def made(label, inputs=None, direct=0.0, q=0.0, ic=None, captured=0.0, solid=0.0):
    """A produced carrier: inputs and direct CO2 per unit made in China."""
    return {
        "kind": "produced",
        "label": label,
        "direct": direct,
        "q": q,
        "ic": ic,
        "inputs": inputs or {},
        "captured": captured,
        "solid": solid,
    }


def src(category, share, inputs=None, co2=0.0, captured=0.0):
    """A power source: share of generation, inputs and CO2 per unit generated."""
    return {
        "category": category,
        "share": share,
        "inputs": inputs or {},
        "co2": co2,
        "captured": captured,
    }


def power(sources, gen=1.0, own_use=0.0, q=0.0, ic=None):
    """Electricity: generation per unit made in China and electricity taken per unit made."""  # noqa: E501
    return {
        "kind": "produced",
        "label": "power",
        "q": q,
        "ic": ic,
        "sources": sources,
        "gen": gen,
        "own_use": own_use,
    }


def grid(co2):
    """Electricity at a given intensity from a single source without inputs."""
    return power({"grid": src("unabated fossil", 1.0, co2=co2)})


def _recipe(name, c):
    if c["label"] != "power" or c["kind"] != "produced":
        return c["inputs"], c["direct"]
    inputs: dict[str, float] = {}
    for s in c["sources"].values():
        for k, v in s["inputs"].items():
            inputs[k] = inputs.get(k, 0.0) + c["gen"] * s["share"] * v
    if c["own_use"]:
        inputs[name] = c["own_use"]
    return inputs, c["gen"] * sum(s["share"] * s["co2"] for s in c["sources"].values())


def rows_for(scenario, year, spec):  # noqa: C901
    """Input rows of one scenario-year from a description."""
    rows = {
        k: []
        for k in (
            "end_use",
            "group_inputs",
            "group_capture",
            "carriers",
            "carrier_inputs",
            "power_mix",
            "power_inputs",
            "process",
            "lines",
            "totals",
        )
    }
    tag = {"scenario": scenario, "year": year}
    carriers = spec["carriers"]
    names = list(carriers)
    index = {c: i for i, c in enumerate(names)}
    recipe = {c: _recipe(c, carriers[c]) for c in names}
    y = np.zeros(len(names))
    for sname, s in spec["services"].items():
        for gname, g in s["groups"].items():
            rows["end_use"].append(
                {
                    **tag,
                    "sector": s["sector"],
                    "service": sname,
                    "kind": s["kind"],
                    "factor": s["factor"],
                    "serves": s["serves"],
                    "group": gname,
                    "label": g["label"],
                    "service_delivered": g["delivered"],
                }
            )
            if g["delivered"] > 0:
                for c, v in g["inputs"].items():
                    y[index[c]] += g["delivered"] * v
                    rows["group_inputs"].append(
                        {
                            **tag,
                            "service": sname,
                            "group": gname,
                            "carrier": c,
                            "amount": g["delivered"] * v,
                        }
                    )
                if g["capture"]:
                    rows["group_capture"].append(
                        {
                            **tag,
                            "service": sname,
                            "group": gname,
                            "captured_co2": g["delivered"] * g["capture"],
                        }
                    )
    bmat = np.zeros((len(names), len(names)))
    for m in names:
        for k, v in recipe[m][0].items():
            bmat[index[k], index[m]] += (1 - carriers[m]["q"]) * v
    x = np.linalg.solve(np.eye(len(names)) - bmat, y)
    booked = 0.0
    for c in names:
        spec_c = carriers[c]
        delivered = float(x[index[c]])
        domestic = (1 - spec_c["q"]) * delivered
        inputs, direct = recipe[c]
        imports = spec_c["q"] * delivered
        ic = spec_c["ic"]
        row = {
            **tag,
            "carrier": c,
            "kind": spec_c["kind"],
            "label": spec_c["label"],
            "delivered": delivered,
            "direct_co2": domestic * direct,
            "imports": imports,
            "import_content": math.nan if ic is None else ic,
            "captured_co2": domestic * spec_c.get("captured", 0.0),
            "solid_carbon": domestic * spec_c.get("solid", 0.0),
        }
        if spec_c["label"] == "power" and spec_c["kind"] == "produced":
            row["captured_co2"] = (
                domestic
                * spec_c["gen"]
                * sum(s["share"] * s["captured"] for s in spec_c["sources"].values())
            )
            for k, s in spec_c["sources"].items():
                generation = domestic * spec_c["gen"] * s["share"]
                if generation > 0:
                    rows["power_mix"].append(
                        {
                            **tag,
                            "source": k,
                            "category": s["category"],
                            "generation": generation,
                            "co2": generation * s["co2"],
                            "captured_co2": generation * s["captured"],
                        }
                    )
                    for j, v in s["inputs"].items():
                        rows["power_inputs"].append(
                            {
                                **tag,
                                "source": k,
                                "input_carrier": j,
                                "amount": generation * v,
                            }
                        )
        if c not in spec.get("absent", ()):
            rows["carriers"].append(row)
        booked += row["direct_co2"] + (imports * ic if imports > 0 else 0.0)
        for j, v in inputs.items():
            if domestic * v > 0:
                rows["carrier_inputs"].append(
                    {**tag, "carrier": c, "input_carrier": j, "amount": domestic * v}
                )
    booked -= sum(r["captured_co2"] for r in rows["group_capture"])
    for pname, (serves, gross, captured) in spec.get("process", {}).items():
        rows["process"].append(
            {
                **tag,
                "process": pname,
                "serves": serves,
                "gross_co2": gross,
                "captured_co2": captured,
            }
        )
        booked += gross - captured
    for line, value in spec.get("lines", {}).items():
        rows["lines"].append({**tag, "line": line, "co2": value})
        booked += value
    rows["totals"].append(
        {**tag, "co2": spec.get("total", booked + spec.get("gap", 0.0))}
    )
    return rows


def frames(*parts) -> dict[str, pd.DataFrame]:
    """Input tables from (scenario, year, description) triples."""
    out: dict[str, list] = {}
    for scenario, year, spec in parts:
        for k, v in rows_for(scenario, year, spec).items():
            out.setdefault(k, []).extend(v)
    from message_ix_models.project.efc.co2_attribution.attribution import SCHEMA

    return {
        k: pd.DataFrame(v, columns=["scenario", "year", *SCHEMA[k]])
        for k, v in out.items()
    }


def pair(base, pol, year=2030):
    return frames((B, year, base), (P, year, pol))


def total(df: pd.DataFrame, **match) -> float:
    sel = df
    for col, value in match.items():
        sel = sel[sel[col] == value]
    return float(sel["value"].sum())


def run(tables):
    return attribute(tables, B, P)


def emissions(tables, year=2030):
    records = validate(tables, B, P)
    b, p = build_state(records, B, year), build_state(records, P, year)
    return (
        identity_emissions(b, carrier_intensities(b, p)),
        identity_emissions(p, carrier_intensities(p, b)),
    )


def bar(out, name, service=None):
    return total(out["bars"], bar=name, **({"service": service} if service else {}))


# --- cases ----------------------------------------------------------------------


def worked_example():
    """Section 10."""
    base = {
        "services": {
            "heat": svc(
                {
                    "electric": grp("electrification", 20, {"electricity": 1.0}),
                    "gas": grp("fuel shift: other", 80, {"gas": 1.1}),
                    "hydrogen": grp("fuel shift: hydrogen", 0, {"hydrogen": 1.2}),
                }
            )
        },
        "carriers": {
            "electricity": grid(150),
            "gas": fuel(60),
            "hydrogen": made("hydrogen", {"electricity": 1.5}),
        },
    }
    pol = {
        "services": {
            "heat": svc(
                {
                    "electric": grp("electrification", 54, {"electricity": 0.5}),
                    "gas": grp("fuel shift: other", 27, {"gas": 1.0}),
                    "hydrogen": grp("fuel shift: hydrogen", 9, {"hydrogen": 1.2}),
                }
            )
        },
        "carriers": {
            "electricity": grid(10),
            "gas": fuel(60),
            "hydrogen": made("hydrogen", {"electricity": 1.5}),
        },
    }
    return base, pol


def test_1_worked_example():
    tables = pair(*worked_example())
    out = run(tables)
    cs = out["carrier_split"]
    got = {
        "demand": bar(out, "demand"),
        "efficiency": bar(out, "efficiency"),
        "power decarbonisation": total(cs, label="power decarbonisation"),
        "cleaner hydrogen": total(cs, label="cleaner hydrogen"),
        "electrification": total(out["switch_pairs"], label="electrification"),
        "fuel shift hydrogen": total(out["switch_pairs"], label="fuel shift: hydrogen"),
        "total": float(out["bars"]["value"].sum()),
    }
    want = {
        "demand": 828,
        "efficiency": 1782,
        "power decarbonisation": 1260,
        "cleaner hydrogen": 0,
        "electrification": 1980,
        "fuel shift hydrogen": 378,
        "total": 6228,
    }
    check(
        "1 worked example",
        all(close(got[k], want[k]) for k in want),
        str({k: round(v, 6) for k, v in got.items()}),
    )
    e1, e2 = emissions(tables)
    check(
        "1 worked example: emissions 8,280 and 2,052",
        close(e1, 8280) and close(e2, 2052),
        f"{e1:.6f}, {e2:.6f}",
    )
    memo = out["memo"]
    h2_el = total(memo, scenario=P, item="electricity to make hydrogen")
    check(
        "1 worked example: memo electricity to make hydrogen 16.2 (9 x 1.2 x 1.5)",
        close(h2_el, 16.2),
        f"{h2_el}",
    )


def test_2_order():
    def state(d, share_el, el, other):
        return {
            "services": {
                "s": svc(
                    {
                        "electric": grp(
                            "electrification", d * share_el, {"electricity": 1}
                        ),
                        "fuel": grp("none", d * (1 - share_el), {"oil": 1}),
                    }
                )
            },
            "carriers": {"electricity": grid(el), "oil": fuel(other)},
        }

    out = run(pair(state(100, 0.3, 150, 70), state(80, 0.6, 10, 40)))
    got = (
        bar(out, "demand"),
        total(out["power_split"]),
        total(out["switch_pairs"], label="electrification"),
        bar(out, "fuel supply"),
    )
    ok = all(close(a, b) for a, b in zip(got, (1880, 3360, 1440, 960)))
    reversed_order = not any(close(a, b) for a, b in zip(got, (440, 8400, -3300, 2100)))
    check(
        "2 order: 1,880 / 3,360 / 1,440 / 960, not 440 / 8,400 / -3,300 / 2,100",
        ok and reversed_order,
        ", ".join(f"{v:.6f}" for v in got),
    )


def random_state(rng, structure):
    """One random state of a fixed structure: services, groups with several carriers, a carrier cycle."""  # noqa: E501
    u = rng.uniform
    coal_dom = u(90, 100)
    shares = rng.dirichlet(np.ones(7))
    shares[3] = min(
        shares[3], 0.15
    )  # hydrogen turbines: keeps the electricity-hydrogen loop well inside 1
    if rng.random() < 0.3:
        shares[structure["absent_source"]] = 0.0
    shares /= shares.sum()
    names = ["coal", "coal_ccs", "gas", "h2_turbine", "wind", "nuclear", "bio"]
    cats = [
        "unabated fossil",
        "fossil with capture",
        "unabated fossil",
        "unabated fossil",
        "renewables",
        "nuclear",
        "renewables",
    ]
    ccs_in = u(2.8, 3.2)
    inputs = [
        {"coal": u(2.2, 2.8)},
        {"coal": ccs_in},
        {"gas": u(1.6, 2.2)},
        {"hydrogen": u(1.5, 1.9)},
        {},
        {},
        {"biomass": u(2.5, 3.0)},
    ]
    co2 = [u(0, 5), -0.85 * ccs_in * coal_dom, u(0, 3), 0, 0, 0, 0]
    sources = {
        n: src(c, s, i, e, max(0.0, -e))
        for n, c, s, i, e in zip(names, cats, shares, inputs, co2)
    }
    carriers = {
        "coal": fuel(coal_dom, q=u(0, 0.4), ic=coal_dom * u(0.9, 1.1)),
        "gas": fuel(u(50, 60), q=u(0, 0.6), ic=u(48, 62)),
        "biomass": fuel(0.0),
        "electricity": power(
            sources, gen=u(1.0, 1.15), own_use=u(0, 0.05), q=u(0, 0.1), ic=u(0, 50)
        ),
        "hydrogen": made(
            "hydrogen",
            {"electricity": u(0, 1.2), "gas": u(0, 1.4)},
            direct=u(0, 5),
            q=u(0, 0.2) if rng.random() < 0.5 else 0.0,
            ic=u(5, 30),
        ),
        "methanol": made(
            "methanol",
            {"hydrogen": u(0, 1.0), "coal": u(0, 1.5)},
            direct=u(0, 30),
            q=u(0, 0.5),
            ic=u(50, 80),
        ),
        "heat": made("other", {"gas": u(0.5, 1.3), "electricity": u(0, 0.3)}),
        "ammonia": made(
            "ammonia",
            {"hydrogen": u(0.8, 1.2), "electricity": u(0, 0.2)},
            direct=u(0, 10),
            q=u(0, 0.3),
            ic=u(10, 40),
        ),
    }

    def groups(spec, total_d):
        w = rng.dirichlet(np.ones(len(spec)))
        names_g = list(spec)
        if structure["drop"] is not None and structure["drop"][0] == id(spec):
            w[names_g.index(structure["drop"][1])] = 0.0
            w /= w.sum()
        return {
            g: grp(
                spec[g][0],
                total_d * wi,
                {c: u(*r) for c, r in spec[g][1].items()},
                capture=u(*spec[g][2]) if len(spec[g]) > 2 else 0.0,
            )
            for g, wi in zip(names_g, w)
        }

    out_services = {}
    for sname, (kind, factor, serves, d_range, spec) in structure["services"].items():
        d = u(*d_range) if not (factor and rng.random() < 0.3) else 0.0
        out_services[sname] = svc(
            groups(spec, d), kind=kind, factor=factor, serves=serves
        )
    clinker = u(100, 200)
    return {
        "services": out_services,
        "carriers": carriers,
        "process": {
            "clinker": ("", clinker, clinker * u(0, 0.9)),
            "limestone": ("steel", u(10, 30), 0.0),
        },
        "lines": {
            "stored biogenic": -u(0, 50),
            "stored air-captured": -u(0, 20),
            "land use": u(-100, 50),
            "exported fuels": -u(0, 30),
            "products": -u(0, 20),
            "unused output": u(0, 10),
        },
        "gap": u(-5, 5),
    }


SERVICES = {
    "heat": (
        "domestic",
        "",
        "",
        (200, 400),
        {
            "coal": ("fuel shift: other", {"coal": (1.0, 1.3)}),
            "gas": ("fuel shift: other", {"gas": (0.9, 1.2)}, (0, 10)),
            "electric": ("electrification", {"electricity": (0.3, 1.0)}),
            "hydrogen": (
                "fuel shift: hydrogen",
                {"hydrogen": (0.9, 1.2), "electricity": (0.0, 0.1)},
            ),
            "district": ("fuel shift: other", {"heat": (0.9, 1.1)}),
            "biomass": ("fuel shift: other", {"biomass": (1.0, 1.4)}),
        },
    ),
    "transport": (
        "domestic",
        "",
        "",
        (100, 300),
        {
            "ice": ("fuel shift: other", {"gas": (1.0, 1.5), "methanol": (0.0, 0.3)}),
            "methanol": ("fuel shift: methanol", {"methanol": (0.8, 1.2)}),
            "ammonia": ("fuel shift: ammonia", {"ammonia": (0.8, 1.2)}),
            "electric": ("electrification", {"electricity": (0.25, 0.4)}),
            "fuel cell": ("fuel shift: hydrogen", {"hydrogen": (0.4, 0.6)}),
        },
    ),
    "steel": (
        "domestic",
        "",
        "",
        (50, 150),
        {
            "blast furnace": (
                "fuel shift: other",
                {"coal": (1.8, 2.2), "electricity": (0.05, 0.15)},
                (0, 50),
            ),
            "hydrogen dri": (
                "fuel shift: hydrogen",
                {"hydrogen": (0.8, 1.0), "electricity": (0.2, 0.4)},
            ),
            "scrap eaf": ("electrification", {"electricity": (0.4, 0.6)}),
            "imports": ("trade", {}),
        },
    ),
    "steel heat": (
        "domestic",
        "",
        "steel",
        (40, 80),
        {
            "coal": ("fuel shift: other", {"coal": (1.0, 1.2)}),
            "electric": ("electrification", {"electricity": (0.9, 1.0)}),
        },
    ),
    "steel export": (
        "export",
        "",
        "steel",
        (0, 30),
        {
            "blast furnace": ("fuel shift: other", {"coal": (1.8, 2.2)}),
            "scrap eaf": ("electrification", {"electricity": (0.4, 0.6)}),
        },
    ),
    "fertiliser": (
        "domestic",
        "",
        "",
        (20, 60),
        {"ammonia": ("fuel shift: other", {"ammonia": (0.9, 1.1)})},
    ),
    "direct air capture": (
        "domestic",
        "removed by technology",
        "",
        (0, 10),
        {"dac": ("fuel shift: other", {"electricity": (1.0, 2.0), "heat": (2.0, 4.0)})},
    ),
}


def random_pair(seed):
    rng = np.random.default_rng(seed)
    which = ["heat", "transport", "steel"][seed % 3]
    group = list(SERVICES[which][4])[seed % len(SERVICES[which][4])]
    parts = []
    for year in (2030, 2040):
        for scen in (B, P):
            drop = (
                (id(SERVICES[which][4]), group)
                if (scen == B) == (year == 2030)
                else None
            )
            st = random_state(
                rng, {"services": SERVICES, "absent_source": seed % 7, "drop": drop}
            )
            parts.append((scen, year, st))
    return frames(*parts)


def split_sums(out, tables):
    """Test 5 identities; returns the largest relative error and its description."""
    eu = tables["end_use"]
    worst = (0.0, "")

    def excluded(year):
        """Services kept out of the splits: those with a factor, and exports new in the policy (section 7)."""  # noqa: E501
        rows = eu[eu["year"] == year]
        base_exports = rows[(rows["scenario"] == B) & (rows["kind"] == "export")]
        delivered = base_exports.groupby("service")["service_delivered"].sum()
        new_exports = {
            x
            for x in rows.loc[rows["kind"] == "export", "service"]
            if delivered.get(x, 0.0) == 0
        }
        return set(rows.loc[rows["factor"] != "", "service"]) | new_exports

    def note(a, b, what):
        nonlocal worst
        err = abs(a - b) / max(1.0, abs(a), abs(b))
        if err > worst[0]:
            worst = (err, what)

    for year in sorted(set(out["bars"]["year"])):
        yb = out["bars"][
            (out["bars"]["year"] == year) & ~out["bars"]["service"].isin(excluded(year))
        ]
        for service in sorted(set(yb["service"])):
            note(
                total(out["switch_pairs"], year=year, service=service),
                total(yb, service=service, bar="switch"),
                f"{year} switch pairs of {service}",
            )
        for name in ("cleaner carriers", "fuel supply"):
            note(
                total(out["carrier_split"], year=year, bar=name),
                total(yb, bar=name),
                f"{year} carrier split {name}",
            )
        own_el = total(out["carrier_split"], year=year, label="power decarbonisation")
        note(total(out["power_split"], year=year), own_el, f"{year} power split")
    return worst


def test_3_4_5_random():
    worst3 = worst4 = worst5 = worst_f = (0.0, "")
    for seed in range(200):
        tables = random_pair(seed)
        out = run(tables)
        records = validate(tables, B, P)
        for year in (2030, 2040):
            b, p = build_state(records, B, year), build_state(records, P, year)
            e1 = identity_emissions(b, carrier_intensities(b, p))
            e2 = identity_emissions(p, carrier_intensities(p, b))
            for st, e in ((b, e1), (p, e2)):
                err = abs(e - table_emissions(st)) / abs(table_emissions(st))
                if err > worst4[0]:
                    worst4 = (err, f"seed {seed} {st.scenario} {year}")
            s = total(out["bars"], year=year)
            err = abs(s - (e1 - e2)) / abs(e1 - e2)
            if err > worst3[0]:
                worst3 = (err, f"seed {seed} {year}: bars {s}, difference {e1 - e2}")
            f = total(out["factors"], year=year)
            err = abs(f - (b.total - p.total)) / max(1.0, abs(b.total - p.total))
            if err > worst_f[0]:
                worst_f = (err, f"seed {seed} {year}")
        w5 = split_sums(out, tables)
        if w5[0] > worst5[0]:
            worst5 = (w5[0], f"seed {seed} {w5[1]}")
    check(
        "3 closure: bars sum to E1 - E2 on 200 random pairs (2 years each), 1e-9 relative",  # noqa: E501
        worst3[0] <= 1e-9,
        f"worst {worst3[0]:.2e} {worst3[1]}",
    )
    check(
        "3 closure: factors sum to the difference in totals",
        worst_f[0] <= 1e-9,
        f"worst {worst_f[0]:.2e}",
    )
    check(
        "4 identity reproduces the tables on the random states, 1e-9 relative",
        worst4[0] <= 1e-9,
        f"worst {worst4[0]:.2e} {worst4[1]}",
    )
    check(
        "5 splits sum on the random states, 1e-9 relative",
        worst5[0] <= 1e-9,
        f"worst {worst5[0]:.2e} {worst5[1]}",
    )


def identity_case():
    """Losses, an imported share, a power plant with capture, a carrier made from another."""  # noqa: E501
    el = power(
        {
            "coal": src("unabated fossil", 0.6, {"coal": 2.5}),
            "coal ccs": src(
                "fossil with capture", 0.2, {"coal": 3.0}, co2=-270, captured=270
            ),
            "wind": src("renewables", 0.2),
        },
        gen=1.1,
        q=0.15,
        ic=20,
        own_use=0.03,
    )
    return {
        "services": {
            "heat": svc(
                {
                    "electric": grp("electrification", 60, {"electricity": 0.5}),
                    "hydrogen": grp(
                        "fuel shift: hydrogen", 40, {"hydrogen": 1.0}, capture=0.0
                    ),
                    "coal": grp("none", 30, {"coal": 1.2}, capture=20),
                }
            )
        },
        "carriers": {
            "electricity": el,
            "coal": fuel(100, q=0.25, ic=93),
            "hydrogen": made("hydrogen", {"electricity": 1.5, "coal": 0.2}, direct=4.0),
        },
    }


def test_4_identity_named_case():
    tables = pair(identity_case(), identity_case())
    records = validate(tables, B, P)
    b, p = build_state(records, B, 2030), build_state(records, P, 2030)
    e = identity_emissions(b, carrier_intensities(b, p))
    t = table_emissions(b)
    check(
        "4 identity: losses, imports, capture plant, carrier from carrier",
        close(e, t),
        f"identity {e:.9f}, tables {t:.9f}",
    )

    def variant(denominator):
        rows = {}
        for c, r in b.carriers.items():
            services_only = sum(v.get(c, 0.0) for v in b.group_inputs.values())
            rows[c] = {
                **r,
                "delivered": {
                    "services only": services_only,
                    "domestic only": r["delivered"] - r["imports"],
                }[denominator],
            }
        wrong = dataclasses.replace(b, carriers=rows)
        return identity_emissions(
            wrong, carrier_intensities(wrong, wrong)
        ), table_emissions(wrong)

    for denominator in ("services only", "domestic only"):
        e_wrong, t_wrong = variant(denominator)
        check(
            f"4 identity is able to fail: delivered = {denominator} breaks it",
            not close(e_wrong, t_wrong),
            f"identity {e_wrong:.3f}, tables {t_wrong:.3f}",
        )
    bad = pair(identity_case(), identity_case())
    carriers = bad["carriers"]
    uses = (
        bad["group_inputs"][bad["group_inputs"]["scenario"] == P]
        .groupby("carrier")["amount"]
        .sum()
    )
    mask = (carriers["scenario"] == P) & (carriers["carrier"] == "electricity")
    carriers.loc[mask, "delivered"] = uses["electricity"]
    carriers.loc[mask, "imports"] = 0.0
    expect_error(
        "4 the checks refuse a services-only denominator",
        bad,
        "differs from the sum of its uses",
        P,
        "carrier=electricity",
    )


def test_6_route_change():
    def state(h2_inputs, el_coal):
        return {
            "services": {
                "s": svc(
                    {
                        "hydrogen": grp("fuel shift: hydrogen", 50, {"hydrogen": 1}),
                        "electric": grp("electrification", 50, {"electricity": 1}),
                    }
                )
            },
            "carriers": {
                "coal": fuel(100),
                "hydrogen": made("hydrogen", h2_inputs),
                "electricity": power(
                    {"coal plant": src("unabated fossil", 1, {"coal": el_coal})}
                ),
            },
        }

    out = run(pair(state({"coal": 2}, 1.5), state({"electricity": 1.5}, 0.1)))
    cs = out["carrier_split"]
    got = (
        bar(out, "cleaner carriers"),
        total(cs, label="cleaner hydrogen"),
        total(cs, label="power decarbonisation"),
        total(out["power_split"]),
    )
    check(
        "6 carrier changes route: 16,250 = cleaner hydrogen 9,250 + power decarbonisation 7,000",  # noqa: E501
        all(close(a, b) for a, b in zip(got, (16250, 9250, 7000, 7000))),
        ", ".join(f"{v:.6f}" for v in got),
    )


def test_7_new_route_capture():
    def state(new):
        return {
            "services": {
                "steel": svc(
                    {
                        "blast furnace": grp("none", 100 - new, {"coal": 2}),
                        "new route": grp(
                            "fuel shift: other", new, {"gas": 1.5}, capture=80
                        ),
                    }
                )
            },
            "carriers": {"coal": fuel(100), "gas": fuel(60), "electricity": grid(0)},
        }

    out = run(pair(state(0), state(50)))
    got = (bar(out, "switch"), bar(out, "capture"))
    check(
        "7 new route with capture: switch 5,500, capture 4,000",
        close(got[0], 5500) and close(got[1], 4000),
        f"{got[0]:.6f}, {got[1]:.6f}",
    )


def _methanol(q, direct, ic=1.0, coal=1.0):
    return {
        "services": {
            "chemicals": svc(
                {"methanol": grp("fuel shift: methanol", 100, {"methanol": 1})}
            )
        },
        "carriers": {
            "methanol": made(
                "methanol",
                {"coal": coal} if coal else {},
                direct=direct,
                q=q,
                ic=ic if q else None,
            ),
            "coal": fuel(1.0),
            "electricity": grid(0),
        },
    }


def test_8_import_share():
    cs = run(pair(_methanol(0, 1.5), _methanol(1, 1.5)))["carrier_split"]
    got = (
        total(cs, label="trade"),
        total(cs, label="cleaner methanol"),
        total(cs, cause="import share"),
        total(cs, cause="content of imports"),
    )
    check(
        "8 methanol fully imported: trade 150, cleaner methanol 0; all of it the import-share cause",  # noqa: E501
        close(got[0], 150)
        and close(got[1], 0)
        and close(got[2], 150)
        and close(got[3], 0),
        ", ".join(f"{v:.6f}" for v in got),
    )
    cs = run(pair(_methanol(0, 1.5), _methanol(0.5, 1.0)))["carrier_split"]
    got = (total(cs, label="trade"), total(cs, label="cleaner methanol"))
    check(
        "8 methanol half imported, plants at 2.0: trade 75, cleaner methanol 25",
        close(got[0], 75) and close(got[1], 25),
        f"{got[0]:.6f}, {got[1]:.6f}",
    )
    cs = run(pair(_methanol(0, 1.5), _methanol(0.99, 0.0, coal=0.0)))["carrier_split"]
    got = (total(cs, label="trade"), total(cs, label="cleaner methanol"))
    check(
        "8 methanol 99% imported, the rest made with no emissions: trade 148.5, cleaner methanol 2.5",  # noqa: E501
        close(got[0], 148.5) and close(got[1], 2.5),
        f"{got[0]:.6f}, {got[1]:.6f}",
    )

    def gas(q):
        return {
            "services": {"heat": svc({"gas": grp("none", 100, {"gas": 1})})},
            "carriers": {"gas": fuel(60, q=q, ic=55), "electricity": grid(0)},
        }

    out = run(pair(gas(0.8), gas(0.2)))
    got = (
        bar(out, "fuel supply"),
        total(out["carrier_split"], bar="fuel supply", label="trade"),
    )
    check(
        "8 direct fuel import share 0.8 -> 0.2: fuel supply -300, all trade",
        close(got[0], -300) and close(got[1], -300),
        f"{got[0]:.6f}, {got[1]:.6f}",
    )


def power_case(own_use=0.0):
    def state(sources, gen, q, own=0.0):
        return {
            "services": {
                "use": svc(
                    {"electric": grp("electrification", 100, {"electricity": 1})}
                )
            },
            "carriers": {
                "coal": fuel(100),
                "electricity": power(
                    sources, gen=gen, q=q, ic=0.0 if q else None, own_use=own
                ),
            },
        }

    base = state(
        {
            "coal": src("unabated fossil", 0.8, {"coal": 2.5}),
            "wind": src("renewables", 0.2),
        },
        100 / 90,
        0.1,
    )
    pol = state(
        {
            "coal": src("unabated fossil", 10 / 120, {"coal": 2.4}),
            "coal ccs": src(
                "fossil with capture", 10 / 120, {"coal": 3.0}, co2=-270, captured=270
            ),
            "wind": src("renewables", 80 / 120),
            "nuclear": src("nuclear", 20 / 120),
        },
        1.2,
        0.0,
        own_use,
    )
    return base, pol


def test_9_power_split():
    tables = pair(*power_case())
    gen = tables["power_mix"].groupby("scenario")["generation"].sum()
    out = run(tables)
    ps, cs = out["power_split"], out["carrier_split"]
    got = {
        "cleaner carriers": bar(out, "cleaner carriers"),
        "import share": total(
            cs, originating_carrier="electricity", cause="import share"
        ),
        "own production": total(
            cs, originating_carrier="electricity", cause="own production"
        ),
        "renewables": total(ps, category="renewables"),
        "nuclear": total(ps, category="nuclear"),
        "fossil with capture": total(ps, category="fossil with capture"),
        "unabated fossil within": total(ps, category="unabated fossil", part="within"),
        "losses and storage": total(ps, category="losses and storage"),
    }
    # The document rounds to one decimal: -2,222.2 is -20000/9, 19,522.2 is 175700/9, -1,777.8 is -16000/9.  # noqa: E501
    want = {
        "cleaner carriers": 17300,
        "import share": -20000 / 9,
        "own production": 175700 / 9,
        "renewables": 14000,
        "nuclear": 5000,
        "fossil with capture": 2200,
        "unabated fossil within": 100,
        "losses and storage": -16000 / 9,
    }
    check(
        "9 power split: import share -2,222.2, own production 19,522.2 = 14,000 + 5,000 + 2,200 + 100 - 1,777.8",  # noqa: E501
        all(close(got[k], want[k]) for k in want)
        and close(gen[B], 100)
        and close(gen[P], 120),
        str({k: round(v, 6) for k, v in got.items()}),
    )
    label = cs.loc[
        (cs["originating_carrier"] == "electricity") & (cs["cause"] == "import share"),
        "label",
    ]
    check(
        "9 power split: import share labelled trade",
        set(label) == {"trade"},
        str(set(label)),
    )

    # Storage taking 0.05 electricity per unit made, policy only (q2 = 0, so per unit delivered too).  # noqa: E501
    # Sources unchanged: G2 sum(sh2 f2) = 1.2 x 22.5 = 27. CI2[el] = 27 + 0.05 CI2[el] = 27 / 0.95, o2 = 0.05 CI2[el].  # noqa: E501
    # m2 = CI2[el] = 28.4211; m1 = 222.222 (f at CI2 of coal). Weight 100 (baseline L has no own use).  # noqa: E501
    # Own production = 100 (m1 - m2) = 19,380.12; losses and storage = 100 ((G1 - G2) x 200 + (0 - o2))  # noqa: E501
    # = 100 (-160/9 - 27/19) = -1,919.88; the other categories as above; import share -2,222.2.  # noqa: E501
    tables = pair(*power_case(own_use=0.05))
    out = run(tables)
    ps, cs = out["power_split"], out["carrier_split"]
    ci2 = 27 / 0.95
    own = total(cs, originating_carrier="electricity", cause="own production")
    losses = total(ps, category="losses and storage")
    e1, e2 = emissions(tables)
    check(
        "9 power split with storage: sums to own production, own use under losses and storage",  # noqa: E501
        close(total(ps), own)
        and close(own, 100 * (2000 / 9 - ci2))
        and close(losses, 100 * (-160 / 9 - 27 / 19))
        and close(total(ps, category="renewables"), 14000)
        and close(bar(out, "cleaner carriers"), e1 - e2),
        f"own {own:.6f}, split {total(ps):.6f}, losses {losses:.6f}, cleaner {bar(out, 'cleaner carriers'):.6f}",  # noqa: E501
    )


def test_10_zero_baseline():
    def state(dac, factor="removed by technology"):
        services = {
            "heat": svc({"electric": grp("electrification", 100, {"electricity": 1})})
        }
        services["dac"] = svc(
            {"dac": grp("none", dac, {"electricity": 1})}, factor=factor
        )
        return services

    for factor, want_power in (("removed by technology", 14000), ("", 14420)):
        base = {"services": state(0, factor), "carriers": {"electricity": grid(150)}}
        pol = {"services": state(3, factor), "carriers": {"electricity": grid(10)}}
        out = run(pair(base, pol))
        power_total = total(out["factors"], factor="power")
        if factor:
            got = (
                bar(out, "demand", "dac"),
                bar(out, "cleaner carriers", "dac"),
                total(out["factors"], factor="ccs/cdr", part="removed by technology"),
            )
            check(
                "10 zero-baseline service with factor: demand -450, cleaner +420, under the factor; power 14,000",  # noqa: E501
                close(got[0], -450)
                and close(got[1], 420)
                and close(got[2], -30)
                and close(power_total, 14000),
                f"{got[0]:.6f}, {got[1]:.6f}, factor {got[2]:.6f}, power {power_total:.6f}",  # noqa: E501
            )
        else:
            check(
                "10 same case without factor: power 14,420",
                close(power_total, want_power),
                f"{power_total:.6f}",
            )
    base = {
        "services": {
            "heat": svc({"electric": grp("electrification", 100, {"electricity": 1})}),
            "new": svc({"gas": grp("none", 0, {"gas": 1}, capture=30)}),
        },
        "carriers": {"electricity": grid(150), "gas": fuel(60)},
    }
    pol = {
        "services": {
            "heat": svc({"electric": grp("electrification", 100, {"electricity": 1})}),
            "new": svc({"gas": grp("none", 10, {"gas": 1}, capture=30)}),
        },
        "carriers": {"electricity": grid(150), "gas": fuel(60)},
    }
    out = run(pair(base, pol))
    got = (bar(out, "demand", "new"), bar(out, "capture", "new"))
    check(
        "10 zero-baseline service with capture: demand -600, capture +300",
        close(got[0], -600) and close(got[1], 300),
        f"{got[0]:.6f}, {got[1]:.6f}",
    )

    def export(d):
        return {
            "services": {
                "heat": svc(
                    {"electric": grp("electrification", 100, {"electricity": 1})}
                ),
                "export": svc(
                    {"electric": grp("electrification", d, {"electricity": 1})},
                    kind="export",
                ),
            }
        }

    out = run(
        pair(
            {**export(0), "carriers": {"electricity": grid(150)}},
            {**export(50), "carriers": {"electricity": grid(10)}},
        )
    )
    got = (
        total(out["factors"], factor="trade"),
        total(out["factors"], factor="power"),
        total(out["carrier_split"], label="power decarbonisation"),
    )
    check(
        "10 new export: trade -500, power decarbonisation 14,000, export left out of the splits",  # noqa: E501
        close(got[0], -500) and close(got[1], 14000) and close(got[2], 14000),
        ", ".join(f"{v:.6f}" for v in got),
    )


def aluminium(d, q, ex, heat, heat_ci, serves="aluminium"):
    return {
        "services": {
            "aluminium": svc(
                {
                    "smelter": grp("electrification", d * (1 - q)),
                    "imports": grp("trade", d * q),
                }
            ),
            "aluminium export": svc(
                {"smelter": grp("none", ex, {"coal": 3})}, kind="export", serves=serves
            ),
            "aluminium heat": svc(
                {"furnace": grp("none", heat, {"furnace fuel": 1})}, serves=serves
            ),
        },
        "carriers": {
            "coal": fuel(100),
            "furnace fuel": fuel(heat_ci),
            "electricity": grid(0),
        },
    }


def test_11_moved_abroad():
    out = run(pair(aluminium(100, 0.1, 20, 220, 50), aluminium(90, 0.4, 5, 106.2, 20)))
    tp = out["trade_parts"]
    heat = tp[tp["service_or_process"] == "aluminium heat"].iloc[0]
    got = (
        bar(out, "demand", "aluminium heat"),
        heat["trade_part"],
        heat["rest"],
        bar(out, "demand", "aluminium export"),
    )
    check(
        "11 production moved abroad: demand 5,690 = trade 4,200 + efficiency 1,490; export demand 4,500",  # noqa: E501
        all(close(a, b) for a, b in zip(got, (5690, 4200, 1490, 4500))),
        ", ".join(f"{v:.6f}" for v in got),
    )
    trade = total(out["factors"], factor="trade")
    less = total(out["factors"], factor="efficiency", part="less demand")
    check(
        "11 factors: export demand and trade part under trade, the rest under less demand",  # noqa: E501
        close(trade, 4200 + 4500) and close(less, 1490),
        f"trade {trade:.6f}, less demand {less:.6f}",
    )


def test_12_factors():
    base, pol = worked_example()
    base = {
        **base,
        "process": {"kiln": ("", 500, 0)},
        "total": 8560,
        "lines": {
            "stored biogenic": 0,
            "stored air-captured": 0,
            "land use": -200,
            "exported fuels": -10,
            "products": -30,
            "unused output": 20,
        },
    }
    pol = {
        **pol,
        "process": {"kiln": ("", 450, 300)},
        "total": 1705,
        "lines": {
            "stored biogenic": -120,
            "stored air-captured": -40,
            "land use": -260,
            "exported fuels": -60,
            "products": -35,
            "unused output": 25,
        },
    }
    f = run(pair(base, pol))["factors"]
    got = {
        "efficiency": total(f, factor="efficiency"),
        "less demand": total(f, factor="efficiency", part="less demand"),
        "efficiency part": total(f, factor="efficiency", part="efficiency"),
        "power": total(f, factor="power"),
        "electrification": total(f, factor="electrification"),
        "fuel shift": total(f, factor="fuel shift"),
        "captured": total(f, factor="ccs/cdr", part="captured"),
        "removed": total(f, factor="ccs/cdr", part="removed by technology"),
        "land use": total(f, factor="ccs/cdr", part="land use"),
        "trade": total(f, factor="trade"),
        "products": total(f, factor="products"),
        "unused output": total(f, factor="unused output"),
        "gap": total(f, factor="gap"),
        "sum": float(f["value"].sum()),
    }
    want = {
        "efficiency": 2660,
        "less demand": 878,
        "efficiency part": 1782,
        "power": 1260,
        "electrification": 1980,
        "fuel shift": 378,
        "captured": 300,
        "removed": 160,
        "land use": 60,
        "trade": 50,
        "products": 5,
        "unused output": -5,
        "gap": 7,
        "sum": 6855,
    }
    check(
        "12 factors",
        all(close(got[k], want[k]) for k in want),
        str({k: round(v, 6) for k, v in got.items()}),
    )


def test_13_group_disappears():
    base = {
        "services": {
            "heat": svc(
                {
                    "coal": grp("none", 50, {"coal": 1.1}),
                    "electric": grp("electrification", 50, {"electricity": 0.4}),
                }
            )
        },
        "carriers": {"coal": fuel(100), "electricity": grid(10)},
    }
    pol = {
        "services": {
            "heat": svc(
                {
                    "coal": grp("none", 0, {"coal": 1.1}),
                    "electric": grp("electrification", 100, {"electricity": 0.4}),
                }
            )
        },
        "carriers": {"coal": fuel(100), "electricity": grid(10)},
    }
    out = run(pair(base, pol))
    got = (total(out["switch_pairs"], label="electrification"), bar(out, "efficiency"))
    check(
        "13 group disappears: electrification 5,300, efficiency 0",
        close(got[0], 5300) and close(got[1], 0),
        f"{got[0]:.6f}, {got[1]:.6f}",
    )


def test_14_pairing():
    def state(shares):
        groups = {
            "coal": ("fuel shift: other", "coal"),
            "gas": ("fuel shift: other", "gas"),
            "electric": ("electrification", "electricity"),
            "hydrogen": ("fuel shift: hydrogen", "hydrogen"),
        }
        return {
            "services": {
                "s": svc(
                    {
                        g: grp(lab, 100 * shares[g], {c: 1})
                        for g, (lab, c) in groups.items()
                    }
                )
            },
            "carriers": {
                "coal": fuel(100),
                "gas": fuel(60),
                "electricity": grid(10),
                "hydrogen": made("hydrogen", direct=20),
            },
        }

    out = run(
        pair(
            state({"coal": 0.5, "gas": 0.3, "electric": 0.2, "hydrogen": 0}),
            state({"coal": 0.1, "gas": 0.2, "electric": 0.5, "hydrogen": 0.2}),
        )
    )
    sp = out["switch_pairs"]
    want = {
        ("coal", "electric"): 2160,
        ("gas", "electric"): 300,
        ("coal", "hydrogen"): 1280,
        ("gas", "hydrogen"): 160,
    }
    got = {k: total(sp, losing_group=k[0], gaining_group=k[1]) for k in want}
    check(
        "14 pairing: 2,160 / 300 / 1,280 / 160, total 3,900",
        all(close(got[k], want[k]) for k in want)
        and close(float(sp["value"].sum()), 3900)
        and len(sp) == 4,
        str({f"{a}->{b}": round(v, 6) for (a, b), v in got.items()}),
    )

    def steel(imported):
        return {
            "services": {
                "steel": svc(
                    {
                        "imports": grp("trade", 100 * imported),
                        "eaf": grp(
                            "electrification", 100 * (1 - imported), {"electricity": 2}
                        ),
                    }
                )
            },
            "carriers": {"electricity": grid(10)},
        }

    out = run(pair(steel(0.5), steel(0.0)))
    sp = out["switch_pairs"]
    got = (
        float(sp["value"].sum()),
        set(sp["label"]),
        total(out["factors"], factor="trade"),
        total(out["factors"], factor="electrification"),
    )
    check(
        "14 production coming back: pair -1,000 labelled trade, nothing under electrification",  # noqa: E501
        len(sp) == 1
        and close(got[0], -1000)
        and got[1] == {"trade"}
        and close(got[2], -1000)
        and got[3] == 0,
        str(got),
    )


def test_19_methanol_for_export():
    """Methanol 2.5 -> 1.5 per unit (plants 1.5 -> 0.5 direct, 1 coal). China uses 100 and exports 50
    in both scenarios, so cleaner methanol is 150 x 1.0 = 150: 100 used in China, 50 exported."""  # noqa: E501

    def case(direct, export=50.0):
        c = _methanol(0, direct)
        if export:
            c["services"]["methanol export"] = svc(
                {"methanol": grp("none", export, {"methanol": 1})}, kind="export"
            )
        return c

    out = run(pair(case(1.5), case(0.5)))
    f = out["factors"]
    got = (
        total(f, factor="fuel shift", part="methanol"),
        total(f, factor="fuel shift", part="methanol for export"),
        total(out["carrier_split"], label="cleaner methanol"),
        total(f, factor="trade"),
    )
    check(
        "19 methanol for export: 100 used in China, 50 exported, cleaner methanol 150, trade 0",  # noqa: E501
        all(close(a, b) for a, b in zip(got[:3], (100, 50, 150)))
        and abs(got[3]) < 1e-9,
        ", ".join(f"{v:.6f}" for v in got),
    )
    f = run(pair(case(1.5, export=0), case(0.5, export=0)))["factors"]
    check(
        "19 no export service: no part 'methanol for export', methanol 100",
        "methanol for export" not in set(f["part"])
        and close(total(f, factor="fuel shift", part="methanol"), 100),
        str(sorted(set(f["part"]))),
    )
    f = run(pair(case(1.5, export=0), case(0.5)))["factors"]
    got = (
        total(f, factor="fuel shift", part="methanol"),
        total(f, factor="fuel shift", part="methanol for export"),
        total(f, factor="trade"),
    )
    check(
        "19 export new in the policy: all its bars are trade (-75), no part 'methanol for export'",  # noqa: E501
        close(got[0], 100) and got[1] == 0 and close(got[2], -75),
        ", ".join(f"{v:.6f}" for v in got),
    )


def test_15_content_of_imports():
    def state(gas_ic, meoh_ic, coal_q, coal_ic):
        return {
            "services": {
                "heat": svc({"gas": grp("none", 100, {"gas": 1})}),
                "chemicals": svc({"methanol": grp("none", 100, {"methanol": 1})}),
                "industry": svc({"coal": grp("none", 100, {"coal": 1})}),
            },
            "carriers": {
                "gas": fuel(60, q=0.5, ic=gas_ic),
                "methanol": made("methanol", direct=2.5, q=0.5, ic=meoh_ic),
                "coal": fuel(100, q=coal_q, ic=coal_ic),
                "electricity": grid(0),
            },
        }

    cs = run(pair(state(55, 1.0, 0.3, 95), state(50, 0.8, 0.0, None)))["carrier_split"]

    def row(carrier, bar_name):
        sel = cs[(cs["originating_carrier"] == carrier) & (cs["bar"] == bar_name)]
        return {
            (r.cause, r.label): r.value
            for r in sel.itertuples()
            if abs(r.value) > 1e-12
        }

    gas, meoh, coal = (
        row("gas", "fuel supply"),
        row("methanol", "cleaner carriers"),
        row("coal", "fuel supply"),
    )
    check(
        "15 gas import content 55 -> 50: fuel supply 250, labelled fuel supply",
        gas.keys() == {("content of imports", "fuel supply")}
        and close(sum(gas.values()), 250),
        str(gas),
    )
    check(
        "15 methanol import content 1.0 -> 0.8: cleaner carriers 10, labelled trade",
        meoh.keys() == {("content of imports", "trade")}
        and close(sum(meoh.values()), 10),
        str(meoh),
    )
    check(
        "15 coal import share 0.3 -> 0, no policy content: fuel supply -150, trade",
        coal.keys() == {("import share", "trade")} and close(sum(coal.values()), -150),
        str(coal),
    )

    # Not in the document: under the sixth-version order the case above multiplies the policy content by  # noqa: E501
    # q2 = 0, so it no longer tests the borrowing rule of section 7. The mirror does: share 0 -> 0.3, no  # noqa: E501
    # baseline content, i1 = i2 = 95; import share 0.3 x (100 - 95) x 100 = 150, content of imports 0.  # noqa: E501
    cs = run(pair(state(55, 1.0, 0.0, None), state(55, 1.0, 0.3, 95)))["carrier_split"]
    coal = row("coal", "fuel supply")
    check(
        "15 (added) coal import share 0 -> 0.3, no baseline content: fuel supply 150, all trade",  # noqa: E501
        coal.keys() == {("import share", "trade")} and close(sum(coal.values()), 150),
        str(coal),
    )


def _finite(out) -> bool:
    return all(
        np.isfinite(df[c].astype(float)).all()
        for k, df in out.items()
        if k != "memo"
        for c in df.columns
        if c in ("value", "trade_part", "rest")
    )


def _closes(tables, out, year=2030) -> bool:
    e1, e2 = emissions(tables, year)
    return (
        close(total(out["bars"], year=year), e1 - e2)
        and split_sums(out, tables)[0] <= 1e-9
    )


def test_16_edges():
    base, _ = worked_example()
    tables = pair(base, base)
    out = run(tables)
    nonzero = [
        k
        for k in ("bars", "switch_pairs", "carrier_split", "power_split", "factors")
        if (out[k]["value"].abs() > 1e-9).any()
    ]
    check(
        "16 identical scenarios: all bars, splits and factors zero",
        not nonzero,
        f"nonzero in {nonzero}",
    )

    tables = pair(*worked_example())
    out = run(tables)
    check(
        "16 group absent in the baseline (hydrogen): finite, closes",
        _finite(out) and _closes(tables, out),
    )

    def two(d_second, d_second_pol):
        def st(d):
            return {
                "services": {
                    "heat": svc(
                        {"electric": grp("electrification", 100, {"electricity": 1})}
                    ),
                    "other": svc(
                        {
                            "gas": grp("none", d * 0.4, {"gas": 1.1}, capture=5),
                            "electric": grp(
                                "electrification", d * 0.6, {"electricity": 0.7}
                            ),
                        }
                    ),
                },
                "carriers": {"electricity": grid(100), "gas": fuel(60)},
            }

        b, p = st(d_second), st(d_second_pol)
        p["carriers"] = {"electricity": grid(20), "gas": fuel(55)}
        return pair(b, p)

    tables = two(50, 0)
    out = run(tables)
    other = out["bars"][out["bars"]["service"] == "other"].set_index("bar")["value"]
    e_other = 50 * (0.4 * (1.1 * 60 - 5) + 0.6 * 0.7 * 100)
    check(
        "16 zero policy demand: whole difference in the demand bar",
        close(other["demand"], e_other)
        and (other.drop("demand").abs() < 1e-9).all()
        and _closes(tables, out),
        str(other.to_dict()),
    )
    tables = two(0, 0)
    out = run(tables)
    other = out["bars"][out["bars"]["service"] == "other"]["value"]
    check(
        "16 zero demand in both: all bars zero",
        (other.abs() < 1e-12).all() and _closes(tables, out),
    )

    base, pol = worked_example()
    base = {**base, "absent": ("hydrogen",)}
    tables = pair(base, pol)
    out = run(tables)
    check(
        "16 carrier delivered in one scenario only and absent from the other's table: finite, closes, same bars",  # noqa: E501
        _finite(out) and _closes(tables, out) and close(total(out["bars"]), 6228),
    )

    tables = pair(_methanol(0, 1.5), _methanol(1, 1.5))
    out = run(tables)
    check(
        "16 carrier entirely imported in one scenario: finite, closes",
        _finite(out) and _closes(tables, out),
    )
    tables = pair(_methanol(1, 1.5), _methanol(1, 1.2))
    out = run(tables)
    own = total(
        out["carrier_split"], originating_carrier="methanol", cause="own production"
    )
    check(
        "16 carrier entirely imported in both: own production zero, finite, closes",
        _finite(out) and _closes(tables, out) and abs(own) < 1e-12,
        f"own {own}",
    )

    tables = pair(*power_case())
    out = run(tables)
    within_nuclear = total(out["power_split"], category="nuclear", part="within")
    check(
        "16 power source absent in one scenario: finite, closes, no within-source term for it",  # noqa: E501
        _finite(out) and _closes(tables, out) and abs(within_nuclear) < 1e-12,
    )

    def imported_el(q):
        return {
            "services": {
                "use": svc(
                    {"electric": grp("electrification", 100, {"electricity": 1})}
                )
            },
            "carriers": {
                "coal": fuel(100),
                "electricity": power(
                    {"coal": src("unabated fossil", 1.0, {"coal": 2.0})},
                    gen=1.05,
                    q=q,
                    ic=30,
                ),
            },
        }

    tables = pair(imported_el(0.2), imported_el(1.0))
    out = run(tables)
    split = out["power_split"]
    own = total(
        out["carrier_split"], originating_carrier="electricity", cause="own production"
    )
    check(
        "16 electricity with no generation in the policy: split borrows G, sh, f; own production zero",  # noqa: E501
        _finite(out)
        and _closes(tables, out)
        and (split["value"].abs() < 1e-12).all()
        and abs(own) < 1e-12,
        f"own {own}, power split {split['value'].tolist()}",
    )
    tables = pair(imported_el(1.0), imported_el(0.3))
    out = run(tables)
    check(
        "16 electricity with no generation in the baseline: finite, closes",
        _finite(out) and _closes(tables, out),
    )

    tables = pair(aluminium(100, 1.0, 0, 50, 50), aluminium(100, 0.5, 0, 80, 50))
    out = run(tables)
    tp = out["trade_parts"]
    part = float(
        tp.loc[tp["service_or_process"] == "aluminium heat", "trade_part"].iloc[0]
    )
    check(
        "16 served material with no baseline production: trade part zero",
        _finite(out) and part == 0.0,
        f"trade part {part}",
    )

    def same_shares(el):
        return {
            "services": {
                "s": svc(
                    {
                        "electric": grp("electrification", 40, {"electricity": 1}),
                        "gas": grp("none", 60, {"gas": 1}),
                    }
                )
            },
            "carriers": {"electricity": grid(el), "gas": fuel(60)},
        }

    tables = pair(same_shares(100), same_shares(50))
    out = run(tables)
    check(
        "16 no group losing share: no switch pairs, switch bar zero",
        out["switch_pairs"].empty
        and abs(bar(out, "switch")) < 1e-12
        and _closes(tables, out),
    )


def factor_case():
    """Test 17: one case in which every part of every factor of section 9 is nonzero.

    Derivation by hand. Subscript 1 is the baseline, 2 the policy; intensities per unit.

    Carriers. Coal 100 in both. Gas 60 -> 55 (domestic, no imports).
    Electricity, no imports. Per unit generated, inputs at CI2: baseline coal 0.5 of
    generation taking 2 coal (f = 200), coal with capture 0.25 taking 2.5 coal and storing
    150 (f = 250 - 150 = 100), wind 0.25 (f = 0), G1 = 1, so CI1 = m1 = 0.5x200 + 0.25x100
    = 125. Policy: coal 0.1 taking 1.9 (f = 190), capture 0.25 taking 2.5 and storing 225
    (f = 25), wind 0.4, nuclear 0.25, G2 = 1.25, so CI2 = m2 = 1.25 x (19 + 6.25) = 31.5625.
    Hydrogen: 1.5 gas -> 1.0 gas, CI 90 -> 55; policy stores 2 solid carbon per unit.
    Ammonia: 3 coal -> 2 hydrogen, CI 300 -> 110. Methanol: baseline made in China, 150
    direct + 1 coal = 250; policy half imported at 100, domestic 100 direct + 1 coal = 200,
    CI2 = 150. District heat (label other): 1.2 gas -> 1.0 gas, CI 72 -> 55.
    No baseline recipe uses electricity, so the electricity row weight is the baseline-share
    electricity use of non-factor services.

    Services (bars: demand, efficiency, cleaner, switch, fuel supply, capture).
    - kiln heat, serves cement, 100 -> 80. Baseline coal 0.6 (1 coal), gas 0.4 (1 gas).
      Policy 0.25 each: coal (1 coal, captures 40), gas (0.9 gas), electric (1 el),
      hydrogen (1 h2). J1 = 100, 60; mean 84. Demand 20x84 = 1,680. Efficiency
      80x0.4x0.1x60 = 192. J*: coal 100, gas 54, electric 31.5625, hydrogen 55. Lost coal
      0.35, gas 0.15; gained electric 0.25, hydrogen 0.25. Pairs: coal->electric
      14x68.4375 = 958.125; gas->electric 6x22.4375 = 134.625; coal->hydrogen 14x45 = 630;
      gas->hydrogen 6x(-1) = -6. Fuel supply 80x0.25x0.9x5 = 90. Capture 80x0.25x40 = 800.
    - cement, 100 in both. Kilns (1 gas) 1.0 -> 0.8, imports 0 -> 0.2. Pair kilns->imports
      100x0.2x60 = 1,200, trade. Fuel supply 100x0.8x5 = 400.
    - cement export, serves cement, 20 -> 10, 1 gas. Demand 10x60 = 600, trade. Fuel
      supply 10x5 = 50.
    - fertiliser, 50 in both. Coal (1 coal) 0.5 -> 0.2, ammonia (1 NH3) 0.5 -> 0.8.
      Cleaner 50x0.5x190 = 4,750. Pair coal->ammonia 50x0.3x(100 - 110) = -150.
    - transport, 100 in both. ICE (1 gas) 0.8 -> 0.4, methanol 0.2 -> 0.3, electric
      (0.3 el) 0 -> 0.3. Cleaner 100x0.2x100 = 2,000. Pairs ice->methanol
      100x0.1x(60 - 150) = -900; ice->electric 30x(60 - 9.46875) = 1,515.9375. Fuel supply
      100x0.4x5 = 200.
    - chemicals, 10 hydrogen in both. Cleaner 10x35 = 350.
    - buildings, 100 -> 90. Gas boiler (1 gas) 0.5 -> 0.2, district heat (1 heat)
      0.5 -> 0.6, heat pump (0.4 el) 0 -> 0.2. Demand 10x66 = 660. Cleaner 90x0.5x17 = 765.
      Pairs boiler->district 90x0.1x5 = 45; boiler->heat pump 18x(60 - 12.625) = 852.75.
      Fuel supply 90x0.2x5 = 90.
    - direct air capture (factor), 0 -> 5, 2 el per unit. Demand -5x2x125 = -1,250;
      cleaner 5x2x93.4375 = 934.375; all -315.625 under removed by technology.
    - appliances, 100 electricity in both. Cleaner 100x93.4375 = 9,343.75.

    Rows of the cleaner-carriers bar (weights: el 100, H2 10, NH3 25, MeOH 20, heat 45,
    gas 10x1.5 + 45x1.2 = 69): power decarbonisation 100x93.4375 = 9,343.75, split as
    wind mix 1.25x0.15x200x100 = 3,750, nuclear mix 1.25x0.25x200x100 = 6,250, capture
    within 1.25x0.25x75x100 = 2,343.75, unabated within 1.25x0.1x10x100 = 125, losses
    (1 - 1.25)x125x100 = -3,125; cleaner hydrogen 10x27.5 = 275; cleaner ammonia
    25x190 = 4,750; methanol import share 0.5x(250 - 100) = 75 and own production
    0.5x(250 - 200) = 25, times 20: trade 1,500, cleaner methanol 500; cleaner other
    45x11 = 495; gas row 69x5 = 345. Fuel-supply bar: gas 166x5 = 830.

    Process clinker, serves cement: gross 1,000 -> 700, captured 0 -> 200. Cement:
    P1 = 100 + 20 = 120, X = 100x0.2 + (20 - 10) = 30. Clinker trade part 1000/120x30 =
    250, rest 50. Kiln heat trade part 100/120x30x84 = 2,100, rest 1,680 - 2,100 = -420.
    Lines (baseline, policy): stored biogenic 0, -100; stored air-captured 0, -25; land use
    -300, -400; exported fuels -40, -60; products -30, -50; unused output 10, 15. Gap 3, -4.

    Factors. Less demand -420 + 660 + 50 = 290. Efficiency 192. Power as above.
    Electrification 958.125 + 134.625 + 1,515.9375 + 852.75 = 3,461.4375. Hydrogen
    630 - 6 + 275 = 899. Ammonia -150 + 4,750 = 4,600. Methanol -900 + 500 = -400. Other
    45. Fuel supply 495 + 345 + 830 = 1,670. Captured 800 + 200 = 1,000. Removed by
    technology -315.625 + 100 + 25 = -190.625. Land use 100. Trade 1,200 + 600 + 2,100 +
    250 + 1,500 + 20 = 5,670. Products 20. Unused output -5. Gap 7. Sum 26,702.5625.
    Memo: captured at carrier plants 25x150 = 3,750 and 0.25x1.25x146.2x225 = 10,279.6875
    (policy electricity 100 + 20 + 9 + 7.2 + 10 = 146.2); at users 0, 800; at kilns 0, 200;
    solid carbon 0, 2x110 = 220.
    """  # noqa: E501

    def services(pol):
        def g(label, base_d, pol_d, inputs, capture=0.0, pol_inputs=None):
            return grp(
                label,
                pol_d if pol else base_d,
                (pol_inputs or inputs) if pol else inputs,
                capture if pol else 0.0,
            )

        return {
            "kiln heat": svc(
                {
                    "coal": g("none", 60, 20, {"coal": 1}, capture=40),
                    "gas": g(
                        "fuel shift: other", 40, 20, {"gas": 1}, pol_inputs={"gas": 0.9}
                    ),
                    "electric": g("electrification", 0, 20, {"electricity": 1}),
                    "hydrogen": g("fuel shift: hydrogen", 0, 20, {"hydrogen": 1}),
                },
                serves="cement",
            ),
            "cement": svc(
                {
                    "kilns": g("none", 100, 80, {"gas": 1}),
                    "imports": g("trade", 0, 20, {}),
                }
            ),
            "cement export": svc(
                {"kilns": g("none", 20, 10, {"gas": 1})}, kind="export", serves="cement"
            ),
            "fertiliser": svc(
                {
                    "coal": g("none", 25, 10, {"coal": 1}),
                    "ammonia": g("fuel shift: ammonia", 25, 40, {"ammonia": 1}),
                }
            ),
            "transport": svc(
                {
                    "ice": g("none", 80, 40, {"gas": 1}),
                    "methanol": g("fuel shift: methanol", 20, 30, {"methanol": 1}),
                    "electric": g("electrification", 0, 30, {"electricity": 0.3}),
                }
            ),
            "chemicals": svc(
                {"hydrogen": g("fuel shift: hydrogen", 10, 10, {"hydrogen": 1})}
            ),
            "buildings": svc(
                {
                    "gas boiler": g("none", 50, 18, {"gas": 1}),
                    "district heat": g("fuel shift: other", 50, 54, {"heat": 1}),
                    "heat pump": g("electrification", 0, 18, {"electricity": 0.4}),
                }
            ),
            "direct air capture": svc(
                {"dac": g("none", 0, 5, {"electricity": 2})},
                factor="removed by technology",
            ),
            "appliances": svc(
                {"electric": g("electrification", 100, 100, {"electricity": 1})}
            ),
        }

    base = {
        "services": services(False),
        "carriers": {
            "coal": fuel(100),
            "gas": fuel(60),
            "electricity": power(
                {
                    "coal": src("unabated fossil", 0.5, {"coal": 2}),
                    "coal ccs": src(
                        "fossil with capture",
                        0.25,
                        {"coal": 2.5},
                        co2=-150,
                        captured=150,
                    ),
                    "wind": src("renewables", 0.25),
                },
                gen=1.0,
            ),
            "hydrogen": made("hydrogen", {"gas": 1.5}),
            "ammonia": made("ammonia", {"coal": 3}),
            "methanol": made("methanol", {"coal": 1}, direct=150),
            "heat": made("other", {"gas": 1.2}),
        },
        "process": {"clinker": ("cement", 1000, 0)},
        "gap": 3,
        "lines": {
            "stored biogenic": 0,
            "stored air-captured": 0,
            "land use": -300,
            "exported fuels": -40,
            "products": -30,
            "unused output": 10,
        },
    }
    pol = {
        "services": services(True),
        "carriers": {
            "coal": fuel(100),
            "gas": fuel(55),
            "electricity": power(
                {
                    "coal": src("unabated fossil", 0.1, {"coal": 1.9}),
                    "coal ccs": src(
                        "fossil with capture",
                        0.25,
                        {"coal": 2.5},
                        co2=-225,
                        captured=225,
                    ),
                    "wind": src("renewables", 0.4),
                    "nuclear": src("nuclear", 0.25),
                },
                gen=1.25,
            ),
            "hydrogen": made("hydrogen", {"gas": 1.0}, solid=2.0),
            "ammonia": made("ammonia", {"hydrogen": 2}),
            "methanol": made("methanol", {"coal": 1}, direct=100, q=0.5, ic=100),
            "heat": made("other", {"gas": 1.0}),
        },
        "process": {"clinker": ("cement", 700, 200)},
        "gap": -4,
        "lines": {
            "stored biogenic": -100,
            "stored air-captured": -25,
            "land use": -400,
            "exported fuels": -60,
            "products": -50,
            "unused output": 15,
        },
    }
    return base, pol


def test_17_every_factor_part():
    out = run(pair(*factor_case()))
    f = out["factors"]
    want = {
        ("efficiency", "less demand"): 290,
        ("efficiency", "efficiency"): 192,
        ("power", "renewables"): 3750,
        ("power", "nuclear"): 6250,
        ("power", "fossil with capture"): 2343.75,
        ("power", "unabated fossil"): 125,
        ("power", "losses and storage"): -3125,
        ("electrification", "electrification"): 3461.4375,
        ("fuel shift", "hydrogen"): 899,
        ("fuel shift", "ammonia"): 4600,
        ("fuel shift", "methanol"): -400,
        ("fuel shift", "other"): 45,
        ("fuel shift", "fuel supply"): 1670,
        ("ccs/cdr", "captured"): 1000,
        ("ccs/cdr", "removed by technology"): -190.625,
        ("ccs/cdr", "land use"): 100,
        ("trade", "trade"): 5670,
        ("products", "products"): 20,
        ("unused output", "unused output"): -5,
        ("gap", "gap"): 7,
    }
    for (factor, part), value in want.items():
        got = total(f, factor=factor, part=part)
        check(
            f"17 every factor part: {factor} / {part} {value:,}",
            close(got, value),
            f"{got:.6f}",
        )
    unexpected = set(zip(f["factor"], f["part"])) - set(want)
    check(
        "17 every factor part: no other factor or part, sum 26,702.5625",
        not unexpected and close(float(f["value"].sum()), 26702.5625),
        f"{unexpected}, {float(f['value'].sum()):.6f}",
    )
    tp = out["trade_parts"].set_index("service_or_process")
    got = (
        tp.loc["kiln heat", "trade_part"],
        tp.loc["kiln heat", "rest"],
        tp.loc["clinker", "trade_part"],
        tp.loc["clinker", "rest"],
    )
    check(
        "17 trade parts: kiln heat 2,100 / -420, clinker 250 / 50",
        all(close(a, b) for a, b in zip(got, (2100, -420, 250, 50))),
        str(got),
    )
    memo = out["memo"]
    want_memo = {
        (B, "captured at carrier plants"): 3750,
        (P, "captured at carrier plants"): 10279.6875,
        (B, "captured at users"): 0,
        (P, "captured at users"): 800,
        (B, "captured at kilns"): 0,
        (P, "captured at kilns"): 200,
        (B, "solid carbon stored"): 0,
        (P, "solid carbon stored"): 220,
    }
    got_memo = {k: total(memo, scenario=k[0], item=k[1]) for k in want_memo}
    present = {
        k: ((memo["scenario"] == k[0]) & (memo["item"] == k[1])).sum() == 1
        for k in want_memo
    }
    check(
        "17 memo: capture at carrier plants, users and kilns, solid carbon",
        all(present.values())
        and all(close(got_memo[k], v) for k, v in want_memo.items()),
        str(got_memo),
    )


def expect_error(name, tables, fragment, scenario, row, names=(B, P)):
    label = name if name[0].isdigit() else f"18 bad input: {name}"
    try:
        attribute(tables, *names)
    except ValueError as err:
        msg = str(err)
        ok = (
            fragment in msg
            and f"scenario {scenario}" in msg
            and "year " in msg
            and row in msg
        )
        return check(label, ok, msg)
    return check(label, False, "no ValueError")


def full_case():
    base, pol = worked_example()
    for st, (gross, cap) in ((base, (500, 0)), (pol, (450, 300))):
        st["process"] = {"kiln": ("", gross, cap)}
        st["lines"] = {"land use": -100}
        st["services"]["heat"]["groups"]["gas"]["capture"] = 2.0
        st["carriers"]["electricity"] = power(
            {
                "coal": src("unabated fossil", 0.5, {"coal": 1.0}),
                "wind": src("renewables", 0.5),
            }
        )
        st["carriers"]["coal"] = fuel(100, q=0.2, ic=90)
    return pair(base, pol)


def mutate(table, scenario, match, col, value):
    tables = full_case()
    df = tables[table]
    mask = df["scenario"] == scenario
    for k, v in match.items():
        mask &= df[k] == v
    assert mask.sum() == 1, (table, match, int(mask.sum()))
    df[col] = (
        df[col].astype(object) if isinstance(value, str) or value is None else df[col]
    )
    df.loc[mask, col] = value
    return tables


def add_row(table, scenario, **values):
    tables = full_case()
    df = tables[table]
    template = df[df["scenario"] == scenario].iloc[0].to_dict()
    tables[table] = pd.concat(
        [df, pd.DataFrame([{**template, **values}])], ignore_index=True
    )
    return tables


def test_18_bad_input():
    tables = full_case()
    out = attribute(tables, B, P)
    check("18 the base case of the bad-input tests is accepted", not out["bars"].empty)

    expect_error(
        "missing label",
        mutate("end_use", P, {"group": "gas"}, "label", None),
        "missing value in label",
        P,
        "group=gas",
    )
    expect_error(
        "missing amount",
        mutate("group_inputs", B, {"group": "gas"}, "amount", math.nan),
        "missing value in amount",
        B,
        "carrier=gas",
    )
    expect_error(
        "missing import content with imports",
        mutate("carriers", B, {"carrier": "coal"}, "import_content", math.nan),
        "import_content",
        B,
        "carrier=coal",
    )
    expect_error(
        "duplicate key", add_row("end_use", B), "duplicate key", B, "service=heat"
    )
    t = full_case()
    extra = {k: df[df["scenario"] == B].assign(year=2040) for k, df in t.items()}
    t = {k: pd.concat([t[k], extra[k]], ignore_index=True) for k in t}
    expect_error(
        "year in one scenario only", t, "year 2040 is in base and not in pol", B, "row"
    )
    t = full_case()
    for k, col in (
        ("end_use", "service_delivered"),
        ("group_inputs", "amount"),
        ("carriers", "delivered"),
        ("carrier_inputs", "amount"),
        ("power_mix", "generation"),
    ):
        t[k].loc[t[k]["scenario"] == P, col] = 0.0
    expect_error("scenario-year with all amounts zero", t, "no activity", P, "all rows")
    expect_error(
        "service kind",
        mutate("end_use", B, {"group": "gas"}, "kind", "import"),
        "kind 'import'",
        B,
        "group=gas",
    )
    expect_error(
        "factor",
        mutate("end_use", B, {"group": "gas"}, "factor", "removal"),
        "factor 'removal'",
        B,
        "group=gas",
    )
    expect_error(
        "group label",
        mutate("end_use", P, {"group": "gas"}, "label", "fuel shift"),
        "label 'fuel shift'",
        P,
        "group=gas",
    )
    expect_error(
        "carrier kind",
        mutate("carriers", B, {"carrier": "gas"}, "kind", "primary"),
        "kind 'primary'",
        B,
        "carrier=gas",
    )
    expect_error(
        "carrier label",
        mutate("carriers", P, {"carrier": "hydrogen"}, "label", "h2"),
        "label 'h2'",
        P,
        "carrier=hydrogen",
    )
    expect_error(
        "category",
        mutate("power_mix", B, {"source": "wind"}, "category", "wind"),
        "category 'wind'",
        B,
        "source=wind",
    )
    expect_error(
        "line",
        mutate("lines", P, {"line": "land use"}, "line", "forest"),
        "line 'forest'",
        P,
        "line=forest",
    )
    expect_error(
        "no carrier labelled power",
        mutate("carriers", P, {"carrier": "electricity"}, "label", "other"),
        "0 carriers labelled power",
        P,
        "none",
    )
    expect_error(
        "two carriers labelled power",
        mutate("carriers", P, {"carrier": "hydrogen"}, "label", "power"),
        "2 carriers labelled power",
        P,
        "carrier=hydrogen",
    )
    for table, match, col in (
        ("end_use", {"group": "gas"}, "service_delivered"),
        ("group_inputs", {"group": "gas"}, "amount"),
        ("carriers", {"carrier": "gas"}, "delivered"),
        ("carriers", {"carrier": "coal"}, "imports"),
        ("power_mix", {"source": "wind"}, "generation"),
        ("process", {"process": "kiln"}, "gross_co2"),
        ("process", {"process": "kiln"}, "captured_co2"),
        ("group_capture", {"group": "gas"}, "captured_co2"),
        ("carriers", {"carrier": "gas"}, "solid_carbon"),
    ):
        row = ", ".join(f"{k}={v}" for k, v in match.items())
        expect_error(
            f"negative {table}.{col}",
            mutate(table, P, match, col, -1.0),
            f"negative {col}",
            P,
            row,
        )
    expect_error(
        "imports larger than delivered",
        mutate("carriers", B, {"carrier": "coal"}, "imports", 1e6),
        "larger than delivered",
        B,
        "carrier=coal",
    )
    expect_error(
        "inputs with zero service delivered",
        mutate("end_use", B, {"group": "gas"}, "service_delivered", 0.0),
        "with zero service delivered",
        B,
        "group=gas",
    )
    expect_error(
        "capture with zero service delivered",
        _zero_group_keep_capture(),
        "captured_co2 with zero service delivered",
        B,
        "group=gas",
    )
    expect_error(
        "group absent from end_use",
        mutate("group_inputs", P, {"group": "gas"}, "group", "boiler"),
        "absent from end_use",
        P,
        "group=boiler",
    )
    expect_error(
        "carrier absent from carriers",
        mutate("group_inputs", P, {"group": "gas"}, "carrier", "lng"),
        "absent from carriers",
        P,
        "carrier=lng",
    )
    expect_error(
        "direct fuel with carrier inputs",
        add_row("carrier_inputs", B, carrier="gas", input_carrier="coal", amount=0.0),
        "direct fuel has carrier inputs",
        B,
        "carrier=gas",
    )
    t = full_case()
    mask = (t["carriers"]["scenario"] == B) & (t["carriers"]["carrier"] == "gas")
    t["carriers"].loc[mask, "delivered"] *= 1 + 2e-6
    expect_error(
        "delivered differs from uses",
        t,
        "differs from the sum of its uses",
        B,
        "carrier=gas",
    )
    t = full_case()
    mask = (t["carriers"]["scenario"] == B) & (t["carriers"]["carrier"] == "gas")
    t["carriers"].loc[mask, "delivered"] *= 1 + 5e-7
    check(
        "18 delivered within 1e-6 of its uses is accepted",
        not attribute(t, B, P)["bars"].empty,
    )
    expect_error(
        "power_mix co2 differs from electricity",
        mutate("power_mix", P, {"source": "wind"}, "co2", 5.0),
        "co2 of sources",
        P,
        "carrier=electricity",
    )
    t = full_case()
    m = (t["power_inputs"]["scenario"] == B) & (t["power_inputs"]["source"] == "coal")
    t["power_inputs"].loc[m, "amount"] *= 1.01
    expect_error(
        "power_inputs differ from carrier_inputs of electricity",
        t,
        "sources take",
        B,
        "input_carrier=coal",
    )
    expect_error(
        "negative intensity",
        mutate("carriers", P, {"carrier": "hydrogen"}, "direct_co2", -1e5),
        "negative",
        P,
        "carrier=hydrogen",
    )

    t = mutate("totals", P, {}, "co2", -500.0)
    check("18 negative totals accepted", not attribute(t, B, P)["bars"].empty)
    t = mutate("carriers", P, {"carrier": "hydrogen"}, "direct_co2", -50.0)
    hyd = attribute(t, B, P)
    check(
        "18 negative direct_co2 accepted while the intensity stays positive",
        not hyd["bars"].empty,
    )

    # Checks the document does not list, added where a defect would otherwise pass silently.  # noqa: E501
    expect_error(
        "a group labelled none gains share",
        _none_gains(),
        "labelled none gains share",
        P,
        "group=hydrogen",
    )
    expect_error(
        "direct CO2 with no domestic production",
        mutate("carriers", B, {"carrier": "hydrogen"}, "direct_co2", 3.0),
        "no domestic production",
        B,
        "carrier=hydrogen",
    )
    expect_error(
        "serves a service that does not exist",
        mutate("process", B, {"process": "kiln"}, "serves", "cement"),
        "not a domestic service without serves and factor",
        B,
        "process=kiln",
    )
    expect_error(
        "kind differs within a service",
        mutate("end_use", P, {"group": "gas"}, "kind", "export"),
        "differ from",
        P,
        "group=gas",
    )
    expect_error(
        "electricity in power_inputs",
        add_row(
            "power_inputs", B, source="coal", input_carrier="electricity", amount=1.0
        ),
        "electricity taken by electricity",
        B,
        "input_carrier=electricity",
    )
    expect_error(
        "source in power_inputs absent from power_mix",
        mutate("power_inputs", P, {"source": "coal"}, "source", "oil"),
        "absent from power_mix",
        P,
        "source=oil",
    )
    base, pol = worked_example()
    for st in (base, pol):
        st["carriers"]["electricity"] = power({"wind": src("renewables", 1.0)})
    t = pair(base, pol)
    t["power_mix"] = t["power_mix"][t["power_mix"]["scenario"] == B].reset_index(
        drop=True
    )
    expect_error(
        "domestic electricity without generation",
        t,
        "generation 0",
        P,
        "carrier=electricity",
    )

    _bad_input_sixth_version()


def _aluminium_tables(*changes):
    """Test 11's tables with (table, scenario or None for both, match, column, value) changes."""  # noqa: E501
    tables = pair(aluminium(100, 0.1, 20, 220, 50), aluminium(90, 0.4, 5, 106.2, 20))
    for table, scenario, match, col, value in changes:
        df = tables[table]
        mask = (
            pd.Series(True, index=df.index)
            if scenario is None
            else df["scenario"] == scenario
        )
        for k, v in match.items():
            mask &= df[k] == v
        assert mask.any(), (table, match)
        df.loc[mask, col] = value
    return tables


def _bad_input_sixth_version():
    """Checks added in the sixth version of the document."""
    expect_error(
        "a named scenario with no rows",
        full_case(),
        "no rows for this scenario",
        "nowhere",
        "row",
        names=(B, "nowhere"),
    )
    expect_error(
        "the same scenario named twice",
        full_case(),
        "the same scenario",
        B,
        "row",
        names=(B, B),
    )
    t = _aluminium_tables()
    t["group_inputs"] = pd.concat(
        [
            t["group_inputs"],
            pd.DataFrame(
                [
                    {
                        "scenario": P,
                        "year": 2030,
                        "service": "aluminium",
                        "group": "imports",
                        "carrier": "coal",
                        "amount": 1.0,
                    }
                ]
            ),
        ],
        ignore_index=True,
    )
    expect_error(
        "an imports group with inputs",
        t,
        "an imports group has inputs",
        P,
        "group=imports",
    )
    t = full_case()
    t["lines"] = t["lines"][t["lines"]["scenario"] == B].reset_index(drop=True)
    expect_error(
        "a line in one scenario only",
        t,
        "line given in this scenario only",
        B,
        "line=land use",
    )
    expect_error(
        "serves names an export service",
        _aluminium_tables(
            (
                "end_use",
                None,
                {"service": "aluminium heat"},
                "serves",
                "aluminium export",
            )
        ),
        "not a domestic service",
        B,
        "service=aluminium heat",
    )
    expect_error(
        "serves names a service that has serves",
        _aluminium_tables(
            (
                "end_use",
                None,
                {"service": "aluminium export"},
                "serves",
                "aluminium heat",
            )
        ),
        "not a domestic service",
        B,
        "service=aluminium export",
    )
    expect_error(
        "serves names a service with a factor",
        _aluminium_tables(
            (
                "end_use",
                None,
                {"service": "aluminium"},
                "factor",
                "removed by technology",
            )
        ),
        "not a domestic service",
        B,
        "service=aluminium",
    )
    t = _aluminium_tables()
    t["process"] = pd.DataFrame(
        [
            {
                "scenario": B,
                "year": 2030,
                "process": "anodes",
                "serves": "aluminium",
                "gross_co2": 50.0,
                "captured_co2": 0.0,
            },
            {
                "scenario": P,
                "year": 2030,
                "process": "anodes",
                "serves": "",
                "gross_co2": 40.0,
                "captured_co2": 0.0,
            },
        ]
    )
    t["totals"]["co2"] = t["totals"]["co2"] + np.where(
        t["totals"]["scenario"] == B, 50.0, 40.0
    )
    expect_error(
        "process serves differs between scenarios",
        t,
        "differ from",
        P,
        "process=anodes",
    )

    def noise(gain):
        def st(extra):
            return {
                "services": {
                    "s": svc(
                        {
                            "electric": grp(
                                "electrification", 40 - extra, {"electricity": 1}
                            ),
                            "gas": grp("none", 60 + extra, {"gas": 1}),
                        }
                    )
                },
                "carriers": {"electricity": grid(10), "gas": fuel(60)},
            }

        return pair(st(0.0), st(100 * gain))

    out = run(noise(5e-10))
    pair_value = total(out["switch_pairs"], gaining_group="gas")
    check(
        "18 a group labelled none gaining 5e-10 in share is accepted; its pair goes under efficiency",  # noqa: E501
        close(total(out["factors"], factor="efficiency", part="efficiency"), pair_value)
        and pair_value != 0,
        f"pair {pair_value:.3e}",
    )
    expect_error(
        "a group labelled none gaining 2e-9 in share",
        noise(2e-9),
        "labelled none gains share",
        P,
        "group=gas",
    )

    def tiny(delivered):
        t = full_case()
        t["carriers"] = pd.concat(
            [
                t["carriers"],
                pd.DataFrame(
                    [
                        {
                            "scenario": P,
                            "year": 2030,
                            "carrier": "lng",
                            "kind": "direct",
                            "label": "",
                            "delivered": delivered,
                            "direct_co2": 0.0,
                            "imports": 0.0,
                            "import_content": math.nan,
                            "captured_co2": 0.0,
                            "solid_carbon": 0.0,
                        }
                    ]
                ),
            ],
            ignore_index=True,
        )
        return t

    check(
        "18 delivered 5e-10 with no uses is accepted (absolute tolerance 1e-9)",
        not run(tiny(5e-10))["bars"].empty,
    )
    expect_error(
        "delivered 2e-9 with no uses",
        tiny(2e-9),
        "differs from the sum of its uses",
        P,
        "carrier=lng",
    )


def _zero_group_keep_capture():
    tables = full_case()
    for k, col in (("end_use", "service_delivered"), ("group_inputs", "amount")):
        df = tables[k]
        df.loc[(df["scenario"] == B) & (df["group"] == "gas"), col] = 0.0
    gi = tables["group_inputs"]
    uses = gi[gi["scenario"] == B].groupby("carrier")["amount"].sum()
    carriers = tables["carriers"]
    mask = (carriers["scenario"] == B) & (carriers["carrier"] == "gas")
    carriers.loc[mask, "delivered"] = uses.get("gas", 0.0)
    carriers.loc[mask, "direct_co2"] = 0.0
    return tables


def _none_gains():
    base, pol = worked_example()
    for st in (base, pol):
        st["services"]["heat"]["groups"]["hydrogen"]["label"] = "none"
    return pair(base, pol)
