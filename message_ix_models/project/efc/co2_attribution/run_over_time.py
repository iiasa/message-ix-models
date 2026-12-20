"""Attribute the change in CO2 between a start year and the policy scenario's end year.

    python -m message_ix_models.project.efc.co2_attribution.run_over_time \
        --start flows/chn_baseline_sf --start-year 2025 \
        --policy flows/chn_nz2060_sf --end-year 2060 \
        --out co2_attribution/over_time --vintage "scenario versions of ..."

The method of method.md (in this folder) compares two scenarios in one year.
Here the same calculator compares two years: the start scenario in the start year
takes the place of the baseline, and the policy scenario in the end year the place
of the policy. Every tonne between the two totals then lands on a factor, as in the
figure of the Maryland brief, and growth in demand shows as a bar that goes up.

Writes under --out: tables/, results/ and the waterfall. Stops if the factors do
not sum to the difference of the two totals.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

from . import attribution, build_inputs
from . import run_attribution as ra

GROWTH = "demand growth"


def build_pair(
    start_dump: Path,
    start_year: int,
    policy_dump: Path,
    end_year: int,
    start: str,
    policy: str,
    absorb: set[str],
) -> tuple[dict[str, pd.DataFrame], pd.DataFrame, pd.DataFrame]:
    """Tables, build notes and carbon contents of the pair.

    The start scenario's start year is written as the end year, so that it sits
    beside the policy scenario as a baseline would.
    """
    # `build` wants two scenarios; each side is built against a copy of itself and the copy dropped.  # noqa: E501
    first, notes_a, _, contents_a = build_inputs.build(
        {start: start_dump, f"{start} (copy)": start_dump},
        absorb=absorb,
        years=(start_year,),
    )
    last, notes_b, _, contents_b = build_inputs.build(
        {f"{policy} (copy)": policy_dump, policy: policy_dump},
        absorb=absorb,
        years=(end_year,),
    )
    tables = {}
    for name in first:
        a = first[name][first[name]["scenario"] == start].assign(year=end_year)
        b = last[name][last[name]["scenario"] == policy]
        tables[name] = pd.concat([a, b], ignore_index=True)

    def pair(a: pd.DataFrame, b: pd.DataFrame) -> pd.DataFrame:
        a = a[a["scenario"] == start].assign(year=end_year)
        return pd.concat([a, b[b["scenario"] == policy]], ignore_index=True)

    notes = pair(notes_a, notes_b)
    contents = pair(contents_a, contents_b)
    relabelled = build_inputs.relabel_gaining_none(tables["end_use"], start, policy)
    notes = pd.concat(
        [notes, pd.DataFrame(relabelled, columns=notes.columns)], ignore_index=True
    )
    return tables, notes, contents


def waterfall(
    f: pd.DataFrame,
    start_total: float,
    end_total: float,
    start_label: str,
    end_label: str,
    title: str,
    path: Path,
) -> None:
    """Start total, growth in demand, one step per factor, end total."""
    demand = f[(f["factor"] == "efficiency") & (f["part"] == "less demand")]
    rest = f.drop(demand.index)
    growth = float(demand["value"].sum())
    groups = [(GROWTH, [(GROWTH, growth)])] + ra._factor_parts(rest)
    ra.FACTOR_NAMES[GROWTH] = "Growth in demand" if growth < 0 else "Less demand"
    ra._waterfall_figure(
        groups,
        start_total,
        end_total,
        ",.0f",
        (start_label, end_label),
        "Mt CO2 per year",
        title,
        path,
        bands=True,
        share_of=start_total - growth - end_total,
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--start",
        type=Path,
        required=True,
        help="dump of the scenario that gives the start year",
    )
    p.add_argument("--start-year", type=int, required=True)
    p.add_argument("--policy", type=Path, required=True)
    p.add_argument("--end-year", type=int, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument(
        "--vintage",
        required=True,
        help="label of the scenario versions, printed on the figure",
    )
    p.add_argument("--absorb", action="append", default=[])
    args = p.parse_args(argv)
    start, policy = f"China {args.start_year}", args.policy.name
    tables, notes, contents = build_pair(
        args.start,
        args.start_year,
        args.policy,
        args.end_year,
        start,
        policy,
        set(args.absorb),
    )
    tdir, rdir = args.out / "tables", args.out / "results"
    build_inputs.write_tables(tables, tdir)
    notes.to_csv(tdir / "build_notes.csv", index=False)
    tables = build_inputs.read_tables(tdir)
    records = attribution.validate(tables, start, policy)
    out = attribution.attribute(tables, start, policy)
    ra.regroup(out, notes, start, policy)
    rdir.mkdir(parents=True, exist_ok=True)
    for name, df in out.items():
        df.to_csv(rdir / f"{name}.csv", index=False)
    f = ra.factor_table(out, tables["totals"], start, policy)
    f.to_csv(rdir / "factors_with_shares.csv", index=False)
    contents.to_csv(tdir / "carbon_contents.csv", index=False)
    ra.carbon_balance(tables, records, contents).to_csv(
        rdir / "carbon_balance.csv", index=False
    )
    (args.out / "README.txt").write_text(
        f"CO2 attribution over time: {args.start.name} in {args.start_year} against {policy} in {args.end_year}, "  # noqa: E501
        f"{args.vintage}.\nBuilt by message_ix_models.project.efc.co2_attribution.run_over_time. In the tables the start "  # noqa: E501
        f"year is written as {args.end_year} under the scenario name '{start}'.\n"
        "First pass: grouping decisions are open (see README.md of the co2_attribution package).\n"  # noqa: E501
    )
    tot = tables["totals"].set_index("scenario")["co2"]
    waterfall(
        f,
        float(tot[start]),
        float(tot[policy]),
        start,
        f"Net zero {args.end_year}",
        f"China CO2: from {args.start_year} to net zero in {args.end_year}, by EFC factor\n"  # noqa: E501
        f"{args.start.name} in {args.start_year} vs {policy} in {args.end_year}, {args.vintage}; "  # noqa: E501
        "first pass, mapping decisions open",
        args.out / f"waterfall_{args.start_year}_to_{args.end_year}_over_time.png",
    )
    print(
        f.pivot_table(index=["factor", "part"], values="value", aggfunc="sum")
        .round(1)
        .to_string()
    )
    print(
        f"start {tot[start]:,.1f}  end {tot[policy]:,.1f}  factors {f['value'].sum():,.1f}"  # noqa: E501
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
