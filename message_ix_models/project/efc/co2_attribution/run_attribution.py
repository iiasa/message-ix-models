"""Build the input tables from two dumps, run the attribution and write tables and figures.

    python -m message_ix_models.project.efc.co2_attribution.run_attribution \
        --baseline flows/chn_baseline_sf \
        --policy flows/chn_nz2060_sf \
        --out co2_attribution --vintage "scenario versions of 2026-11-25"

Writes under --out: tables/ (calculator inputs, build notes, resolved mapping),
results/ (calculator outputs, factors in Mt CO2 and as shares, the carbon
balance per year), and with --figures the 2060 waterfall, the 2030-2060
wedges and the cumulative bars. Stops if the factors do not sum to the difference of the totals.
"""  # noqa: E501

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

from . import attribution, build_inputs

FACTOR_ORDER = [
    "efficiency",
    "power",
    "electrification",
    "fuel shift",
    "ccs/cdr",
    "trade",
    "products",
    "unused output",
    "gap",
]
FACTOR_NAMES = {
    "efficiency": "Energy efficiency",
    "power": "Renewable power decarbonisation",
    "electrification": "Electrification",
    "fuel shift": "Non-electric fuel shift",
    "ccs/cdr": "CCS/CDR",
    "trade": "Trade",
    "products": "Carbon in products",
    "unused output": "Unused output",
    "gap": "Gap",
    "baseline change": "Change already in the baseline",
}
PART_ORDER = {
    "efficiency": ["less demand", "efficiency"],
    "power": [
        "renewables",
        "nuclear",
        "fossil with capture",
        "unabated fossil",
        "losses and storage",
    ],
    "fuel shift": [
        "hydrogen",
        "ammonia",
        "methanol",
        "methanol for export",
        "other",
        "district heat",
        "fuel supply",
    ],
    "ccs/cdr": ["captured", "removed by technology", "land use"],
}


UNUSED_NOTE = "unused output Mt CO2: "


def regroup(
    out: dict[str, pd.DataFrame], notes: pd.DataFrame, baseline: str, policy: str
) -> None:
    """Name two things inside the calculator's factors, in place; sums do not change.

    Cleaner district heat leaves the part "fuel supply" and becomes a part of its
    own: on these scenarios it is the larger share of it. Unused output is split
    by the carrier that is left over (coke, oil products), from the build notes.
    """
    f = out["factors"]
    extra = []
    split = out["carrier_split"]
    heat = split[
        (split["originating_carrier"] == "district heat")
        & (split["label"] == "cleaner other")
    ]
    for year, value in heat.groupby("year")["value"].sum().items():
        extra.append((year, "fuel shift", "district heat", value))
        extra.append((year, "fuel shift", "fuel supply", -value))
    n = notes[notes["item"].str.startswith(UNUSED_NOTE)]
    n = n.assign(carrier=n["item"].str[len(UNUSED_NOTE) :])
    by = n.pivot_table(
        index=["year", "carrier"], columns="scenario", values="amount", aggfunc="sum"
    ).reindex(columns=[baseline, policy])
    parts = (by[baseline].fillna(0.0) - by[policy].fillna(0.0)).rename("value")
    line = f[f["factor"] == "unused output"].groupby("year")["value"].sum()
    for year, total in line.items():
        mine = (
            parts.xs(year, level="year")
            if year in parts.index.get_level_values(0)
            else {}
        )
        if abs(sum(mine) - total) > 1e-6 * max(1.0, abs(total)):
            continue  # with --absorb the notes do not cover the line: leave it whole
        extra.append((year, "unused output", "unused output", -total))
        extra += [(year, "unused output", c, v) for c, v in dict(mine).items()]
    add = pd.DataFrame(extra, columns=["year", "factor", "part", "value"])
    g = (
        pd.concat([f, add], ignore_index=True)
        .groupby(["year", "factor", "part"], as_index=False)["value"]
        .sum()
    )
    whole = (g["factor"] == "unused output") & (g["part"] == "unused output")
    out["factors"] = g[~(whole & (g["value"].abs() < 1e-9))].reset_index(drop=True)


def factor_table(
    out: dict[str, pd.DataFrame], totals: pd.DataFrame, baseline: str, policy: str
) -> pd.DataFrame:
    """Factors and parts per year in Mt CO2 and as a share of the reduction; raises if they do not close."""  # noqa: E501
    f = (
        out["factors"]
        .groupby(["year", "factor", "part"], as_index=False)["value"]
        .sum()
    )
    tot = totals.pivot_table(index="year", columns="scenario", values="co2")
    reduction = tot[baseline] - tot[policy]
    closure = f.groupby("year")["value"].sum() - reduction
    bad = closure[closure.abs() > 1e-6 * reduction.abs().clip(lower=1.0)]
    if not bad.empty:
        raise RuntimeError(f"factors do not sum to the reduction: {bad.to_dict()}")
    f["share"] = f["value"] / f["year"].map(reduction)
    f["baseline_total"] = f["year"].map(tot[baseline])
    f["policy_total"] = f["year"].map(tot[policy])
    return f


def carbon_balance(
    tables: dict[str, pd.DataFrame], records: dict, contents: pd.DataFrame
) -> pd.DataFrame:
    """Per scenario-year: the model total against what the tables book, and test 4 of section 14.

    `CI/content` divides each direct fuel's intensity by the carbon content of its supply
    (extraction and imports, from their CO2_Emission rows). It is 1 plus the share lost in
    transport and must not fall below 1: a fuel use booked twice would push it below 1, a
    use left out above the loss share.
    """  # noqa: E501
    rows = []
    c = tables["carriers"]
    for (s, y), g in tables["totals"].groupby(["scenario", "year"]):
        other = next(x for x in tables["totals"]["scenario"].unique() if x != s)
        st = attribution.build_state(records, s, y)
        car = attribution.carrier_intensities(
            st, attribution.build_state(records, other, y)
        )
        cy = c[(c["scenario"] == s) & (c["year"] == y)]
        lines = tables["lines"]
        ly = lines[(lines["scenario"] == s) & (lines["year"] == y)].set_index("line")[
            "co2"
        ]
        pr = tables["process"]
        py = pr[(pr["scenario"] == s) & (pr["year"] == y)]
        gc = tables["group_capture"]
        gy = gc[(gc["scenario"] == s) & (gc["year"] == y)]
        direct = cy[cy["kind"] == "direct"]
        row = {
            "scenario": s,
            "year": y,
            "model_total": float(g["co2"].iloc[0]),
            "land_use": float(ly.get("land use", 0.0)),
            "domestic_fossil_supply": float(direct["direct_co2"].sum()),
            "import_content": float(
                (cy["imports"] * cy["import_content"].fillna(0.0)).sum()
            ),
            "stored_at_carrier_plants": float(
                -cy.loc[cy["kind"] == "produced", "direct_co2"].sum()
            ),
            "captured_at_users": float(gy["captured_co2"].sum()),
            "process_gross": float(py["gross_co2"].sum()),
            "process_captured": float(py["captured_co2"].sum()),
        }
        for line in build_inputs.LINES:
            if line != "land use":
                row[line] = float(ly.get(line, 0.0))
        row["identity"] = attribution.identity_emissions(st, car)
        row["tables_booked"] = attribution.table_emissions(st)
        row["identity_minus_tables"] = row["identity"] - row["tables_booked"]
        row["gap"] = attribution.gap_of(st, attribution.build_state(records, other, y))
        ci = dict(zip(car.names, car.ci))
        sup = (
            contents[(contents["scenario"] == s) & (contents["year"] == y)]
            .groupby("carrier")[["amount", "co2"]]
            .sum()
        )
        for fuel in direct["carrier"]:
            if fuel in sup.index and sup.loc[fuel, "co2"] > 0:
                row[f"CI/content {fuel}"] = ci[fuel] / (
                    sup.loc[fuel, "co2"] / sup.loc[fuel, "amount"]
                )
        rows.append(row)
    return pd.DataFrame(rows)


# --- figures --------------------------------------------------------------------


def _factor_parts(f: pd.DataFrame) -> list[tuple[str, list[tuple[str, float]]]]:
    """Factors in display order, each with its parts; `f` has one value per factor and part."""  # noqa: E501
    out = []
    for factor in FACTOR_ORDER:
        parts = f[f["factor"] == factor].set_index("part")["value"]
        order = PART_ORDER.get(factor, list(parts.index))
        rows = [
            (part, float(parts[part]))
            for part in order + [q for q in parts.index if q not in order]
            if part in parts.index and abs(parts[part]) > 1e-6
        ]
        if rows:
            out.append((factor, rows))
    return out


# Okabe-Ito colours, safe for colour-blind readers.
OKABE_ITO = [
    "#0072B2",
    "#E69F00",
    "#009E73",
    "#CC79A7",
    "#56B4E9",
    "#D55E00",
    "#F0E442",
    "#000000",
]


def _style() -> None:
    """Presentation style of the sciviz package where it is installed; plain matplotlib otherwise."""  # noqa: E501
    try:
        import sciviz
    except ImportError:
        import matplotlib.pyplot as plt

        plt.rcParams.update(
            {
                "axes.spines.top": False,
                "axes.spines.right": False,
                "axes.grid": True,
                "grid.alpha": 0.3,
                "axes.axisbelow": True,
                "axes.labelsize": 16,
                "xtick.labelsize": 14,
                "ytick.labelsize": 14,
            }
        )
        return
    sciviz.use_context("presentation")


def _wrap(text: str, width: int = 16) -> str:
    import textwrap

    return "\n".join(textwrap.wrap(text, width, break_long_words=False))


def _colours() -> dict[str, str]:
    return {
        fac: OKABE_ITO[i % len(OKABE_ITO)] for i, fac in enumerate(FACTOR_ORDER[:5])
    }


def _waterfall_figure(  # noqa: C901
    groups,
    start: float,
    end: float,
    fmt: str,
    ends: tuple[str, str],
    ylabel: str,
    title: str,
    path: Path,
    bands: bool = False,
    share_of: float | None = None,
) -> None:
    """From `start` to `end`, one step per factor with its parts stacked inside; `fmt` formats the numbers."""  # noqa: E501
    import matplotlib.pyplot as plt

    _style()
    colours, grey = _colours(), "#888888"
    pad = 0.009 * start
    reduction = share_of if share_of is not None else start - end
    fig, ax = plt.subplots(figsize=(13.33, 7.5))
    ax.bar(0, start, color="#333333", width=0.7)
    ax.text(0, start + pad, format(start, fmt), ha="center", va="bottom", fontsize=11)
    labels, level, inside = [ends[0]], start, []
    for x, (factor, rows) in enumerate(groups, start=1):
        total = sum(v for _, v in rows)
        colour = colours.get(factor, grey)
        if len(rows) > 1 and all(v > 0 for _, v in rows):
            top = level
            for k, (part, v) in enumerate(rows):
                ax.bar(
                    x,
                    -v,
                    bottom=top,
                    color=colour,
                    width=0.7,
                    alpha=1.0 - 0.6 * k / len(rows),
                    edgecolor="white",
                    linewidth=0.8,
                )
                # The parts of unused output are in the csv; beside a bar this low
                # their names would run into the next column.
                named = factor != "unused output"
                wide = (bands and total > 0.02 * start) or (
                    not bands and v > 0.03 * start
                )
                if named and wide:
                    inside.append((x, top - v / 2, part, v))
                top -= v
        else:
            ax.bar(x, -total, bottom=level, color=colour, width=0.7)
        share = f"\n{total / reduction:.0%}" if factor in FACTOR_ORDER else ""
        # A step outside the factors that goes up is an increase: show it with a plus.
        value = format(total, fmt)
        if factor not in FACTOR_ORDER and total < 0:
            value = "+" + format(-total, fmt)
        ax.text(
            x,
            max(level, level - total) + pad,
            f"{value}{share}",
            ha="center",
            va="bottom",
            fontsize=10,
        )
        level -= total
        labels.append(FACTOR_NAMES[factor])
    if abs(level - end) > 1e-6 * max(1.0, abs(level)):
        raise RuntimeError(
            f"waterfall does not reach the policy total: {level} vs {end}"
        )
    x = len(groups) + 1
    ax.bar(x, end, color="#333333", width=0.7)
    ax.text(
        x, max(end, 0) + pad, format(end, fmt), ha="center", va="bottom", fontsize=11
    )
    labels.append(ends[1])
    ax.axhline(0, color="black", lw=0.6)
    crowded = len(labels) > 10
    ax.set_xticks(
        range(len(labels)),
        [_wrap(lab, 13) for lab in labels],
        fontsize=9 if crowded else 10,
    )
    lo, hi = ax.get_ylim()
    ax.set_ylim(lo, hi + (0.14 if bands else 0.08) * (hi - lo))
    if bands:
        # Background bands as in the Maryland figure: the energy system, then carbon taken out of the air.  # noqa: E501
        position = {factor: x for x, (factor, _) in enumerate(groups, start=1)}
        for name, members, colour in (
            ("TRANSFORM THE ENERGY SYSTEM", FACTOR_ORDER[:4], "#2F5597"),
            ("SEQUESTER CARBON", FACTOR_ORDER[4:5], "#548235"),
        ):
            xs = [position[m] for m in members if m in position]
            if xs:
                ax.axvspan(
                    min(xs) - 0.5,
                    max(xs) + 0.5,
                    color=colour,
                    alpha=0.07,
                    lw=0,
                    zorder=0,
                )
                ax.text(
                    (min(xs) + max(xs)) / 2,
                    ax.get_ylim()[1],
                    _wrap(name, 28 if len(xs) > 1 else 10),
                    ha="center",
                    va="top",
                    fontsize=9,
                    color=colour,
                    fontweight="bold",
                )
    ax.set_ylabel(ylabel)
    ax.set_title(title, fontsize=12)
    fig.tight_layout()
    # A part label is wrapped only where its segment is tall enough; otherwise it goes on one line.  # noqa: E501
    lo, hi = ax.get_ylim()
    points_per_unit = ax.get_window_extent().height * 72 / fig.dpi / (hi - lo)
    if bands:
        # Parts are named beside the bar, as in the Maryland figure: to the left,
        # where a falling waterfall is empty, and moved down where two names would
        # touch. A bar too short for its names at full size gets smaller type, so
        # that the names stay beside their own bar.
        height = {}
        for x, _, _, v in inside:
            height[x] = height.get(x, 0.0) + v * points_per_unit
        count = {x: sum(1 for row in inside if row[0] == x) for x in height}
        floor = {}
        for x, y, part, v in inside:
            size = min(8.0, max(5.5, height[x] / count[x] / 1.3))
            y = min(y, floor.get(x, y))
            floor[x] = y - size * 1.3 / points_per_unit
            ax.text(
                x - 0.39,
                y,
                f"{part} {format(v, fmt)}",
                ha="right",
                va="center",
                fontsize=size,
            )
        inside = []
    for x, y, part, v in inside:
        value = format(v, fmt)
        options = (f"{_wrap(part, 12)}\n{value}", f"{part}\n{value}", f"{part} {value}")
        text = next(
            (
                o
                for o in options
                if (o.count("\n") + 1) * 8 * 1.3 <= v * points_per_unit
            ),
            options[-1],
        )
        ax.text(x, y, text, ha="center", va="center", fontsize=8)
    fig.savefig(path, dpi=300)
    plt.close(fig)


def waterfall(
    f: pd.DataFrame,
    totals: pd.DataFrame,
    baseline: str,
    policy: str,
    year: int,
    vintage: str,
    path: Path,
) -> None:
    """One year: from the baseline to the policy total, one step per factor, parts stacked inside."""  # noqa: E501
    tot = totals.pivot_table(index="year", columns="scenario", values="co2")
    _waterfall_figure(
        _factor_parts(f[f["year"] == year]),
        float(tot.loc[year, baseline]),
        float(tot.loc[year, policy]),
        ",.0f",
        (f"Baseline {year}", f"Net zero {year}"),
        "Mt CO2 per year",
        f"China CO2 in {year}: from the baseline to net zero, by EFC factor\n"
        f"{baseline} vs {policy}, {vintage}; first pass, mapping decisions open",
        path,
    )


def waterfall_from_start(
    f: pd.DataFrame,
    totals: pd.DataFrame,
    baseline: str,
    policy: str,
    first: int,
    last: int,
    vintage: str,
    path: Path,
) -> None:
    """From emissions in the first year to the policy total in the last, in the layout of the Maryland brief.

    The first step is what the baseline does by itself between the two years; the factors then compare
    the two scenarios in the last year, as in `waterfall`, and their shares are of that difference.
    """  # noqa: E501
    tot = totals.pivot_table(index="year", columns="scenario", values="co2")
    start, base_last, end = (
        float(tot.loc[first, baseline]),
        float(tot.loc[last, baseline]),
        float(tot.loc[last, policy]),
    )
    groups = [
        ("baseline change", [("baseline change", start - base_last)])
    ] + _factor_parts(f[f["year"] == last])
    _waterfall_figure(
        groups,
        start,
        end,
        ",.0f",
        (f"Baseline {first}", f"Net zero {last}"),
        "Mt CO2 per year",
        f"China CO2: from {first} to net zero in {last}, by EFC factor\n"
        f"{baseline} vs {policy}, {vintage}; first pass, mapping decisions open",
        path,
        bands=True,
        share_of=base_last - end,
    )


def cumulative(
    f: pd.DataFrame,
    totals: pd.DataFrame,
    baseline: str,
    policy: str,
    period_years: int,
    vintage: str,
    path: Path,
) -> pd.DataFrame:
    """CO2 avoided over all model periods: each period's bars times the length of the period, in Gt."""  # noqa: E501
    import matplotlib.pyplot as plt

    _style()
    c = f.groupby(["factor", "part"], as_index=False)["value"].sum()
    c["value"] *= period_years / 1000.0
    tot = totals.groupby("scenario")["co2"].sum() * period_years / 1000.0
    avoided = float(tot[baseline] - tot[policy])
    if abs(c["value"].sum() - avoided) > 1e-6 * max(1.0, abs(avoided)):
        raise RuntimeError(
            f"cumulative bars {c['value'].sum()} differ from the cumulative difference {avoided}"  # noqa: E501
        )
    c["share"] = c["value"] / avoided
    colours, grey = _colours(), "#888888"
    groups = _factor_parts(c)
    fig, ax = plt.subplots(figsize=(13.33, 7.5))
    for y, (factor, rows) in enumerate(groups):
        total = sum(v for _, v in rows)
        colour = colours.get(factor, grey)
        if len(rows) > 1 and all(v > 0 for _, v in rows):
            left = 0.0
            for k, (part, v) in enumerate(rows):
                ax.barh(
                    y,
                    v,
                    left=left,
                    color=colour,
                    height=0.7,
                    alpha=1.0 - 0.6 * k / len(rows),
                    edgecolor="white",
                    linewidth=0.8,
                )
                if v > 0.03 * avoided:
                    ax.text(
                        left + v / 2,
                        y,
                        f"{_wrap(part, 12)}\n{v:,.1f}",
                        ha="center",
                        va="center",
                        fontsize=8,
                    )
                left += v
        else:
            ax.barh(y, total, color=colour, height=0.7)
        ax.text(
            max(total, 0) + 0.005 * avoided,
            y,
            f"{total:,.1f} Gt  ({total / avoided:.0%})",
            va="center",
            fontsize=10,
        )
    ax.set_yticks(
        range(len(groups)), [FACTOR_NAMES[fac] for fac, _ in groups], fontsize=10
    )
    ax.invert_yaxis()
    ax.axvline(0, color="black", lw=0.6)
    ax.set_xlabel("Gt CO2 avoided, sum over the model periods")
    first, last = int(f["year"].min()), int(f["year"].max())
    ax.set_title(
        f"China cumulative CO2 avoided, periods {first} to {last} ({period_years} years each): "  # noqa: E501
        f"{avoided:,.1f} Gt\nbaseline {tot[baseline]:,.1f} Gt, net zero {tot[policy]:,.1f} Gt; "  # noqa: E501
        f"{vintage}; first pass, mapping decisions open",
        fontsize=12,
    )
    fig.tight_layout()
    fig.savefig(path, dpi=300)
    plt.close(fig)
    return c


def wedges(
    f: pd.DataFrame,
    totals: pd.DataFrame,
    baseline: str,
    policy: str,
    vintage: str,
    path: Path,
) -> None:
    import matplotlib.pyplot as plt

    _style()
    tot = totals.pivot_table(index="year", columns="scenario", values="co2")
    by = (
        f.groupby(["year", "factor"])["value"]
        .sum()
        .unstack("factor")
        .reindex(columns=FACTOR_ORDER)
        .fillna(0.0)
    )
    years = by.index.to_numpy()
    fig, ax = plt.subplots(figsize=(13.33, 7.5))
    lower = tot.loc[years, policy].to_numpy().copy()
    extra = ["#999999", "#BBBBBB", "#555555", "#DDDDDD"]
    for i, factor in enumerate(FACTOR_ORDER):
        v = by[factor].to_numpy()
        if np.abs(v).max() < 0.05:
            continue
        colour = OKABE_ITO[i] if i < 5 else extra[(i - 5) % len(extra)]
        ax.fill_between(
            years,
            lower,
            lower + v,
            color=colour,
            alpha=0.85,
            lw=0,
            label=FACTOR_NAMES[factor],
        )
        lower = lower + v
    ax.plot(
        years,
        tot.loc[years, baseline],
        color="black",
        lw=2,
        label=f"Baseline ({baseline})",
    )
    ax.plot(
        years,
        tot.loc[years, policy],
        color="black",
        lw=2,
        ls="--",
        label=f"Net zero ({policy})",
    )
    ax.axhline(0, color="black", lw=0.6)
    ax.set_xlim(years.min(), years.max())
    ax.set_ylabel("Mt CO2 per year")
    ax.set_title(
        f"China CO2 reduction by EFC factor, 2030-2060\n{vintage}; first pass, mapping decisions open",  # noqa: E501
        fontsize=12,
    )
    ax.legend(loc="upper left", bbox_to_anchor=(1.01, 1.0), fontsize=10)
    fig.tight_layout()
    fig.savefig(path, dpi=300)
    plt.close(fig)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--policy", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument(
        "--vintage",
        required=True,
        help="label of the scenario versions, printed on every figure",
    )
    p.add_argument("--absorb", action="append", default=[])
    p.add_argument("--figures", action="store_true")
    args = p.parse_args(argv)
    baseline, policy = args.baseline.name, args.policy.name
    if baseline == policy:
        p.error("baseline and policy dumps have the same folder name")
    tables, notes, resolved, contents = build_inputs.build(
        {baseline: args.baseline, policy: args.policy}, absorb=set(args.absorb)
    )
    tdir, rdir = args.out / "tables", args.out / "results"
    build_inputs.write_tables(tables, tdir)
    notes.to_csv(tdir / "build_notes.csv", index=False)
    resolved.to_csv(tdir / "resolved_mapping.csv", index=False)
    contents.to_csv(tdir / "carbon_contents.csv", index=False)
    tables = build_inputs.read_tables(
        tdir
    )  # run on what was written, as a reader would
    records = attribution.validate(tables, baseline, policy)
    out = attribution.attribute(tables, baseline, policy)
    regroup(out, notes, baseline, policy)
    rdir.mkdir(parents=True, exist_ok=True)
    for name, df in out.items():
        df.to_csv(rdir / f"{name}.csv", index=False)
    f = factor_table(out, tables["totals"], baseline, policy)
    f.to_csv(rdir / "factors_with_shares.csv", index=False)
    balance = carbon_balance(tables, records, contents)
    balance.to_csv(rdir / "carbon_balance.csv", index=False)
    (args.out / "README.txt").write_text(
        f"CO2 attribution, {baseline} vs {policy}, {args.vintage}.\n"
        f"Built from {args.baseline} and {args.policy} by message_ix_models.project.efc.co2_attribution.run_attribution"  # noqa: E501
        f"{' with --absorb ' + ', '.join(args.absorb) if args.absorb else ''}.\n"
        "First pass: grouping decisions are open (see README.md of the co2_attribution package).\n"  # noqa: E501
    )
    if args.figures:
        years = sorted(build_inputs.YEARS)
        steps = set(np.diff(years))
        if len(steps) != 1:
            raise RuntimeError(f"model periods are not equally long: {years}")
        waterfall(
            f,
            tables["totals"],
            baseline,
            policy,
            years[-1],
            args.vintage,
            args.out / f"waterfall_{years[-1]}.png",
        )
        wedges(
            f,
            tables["totals"],
            baseline,
            policy,
            args.vintage,
            args.out / "wedges_2030_2060.png",
        )
        step = int(steps.pop())
        cum = cumulative(
            f,
            tables["totals"],
            baseline,
            policy,
            step,
            args.vintage,
            args.out / "cumulative_2030_2060.png",
        )
        cum.to_csv(rdir / "factors_cumulative.csv", index=False)
        waterfall_from_start(
            f,
            tables["totals"],
            baseline,
            policy,
            years[0],
            years[-1],
            args.vintage,
            args.out / f"waterfall_{years[0]}_to_{years[-1]}.png",
        )
    pivot = f.pivot_table(
        index=["factor", "part"], columns="year", values="value", aggfunc="sum"
    )
    print(pivot.round(1).to_string())
    return 0


if __name__ == "__main__":
    sys.exit(main())
