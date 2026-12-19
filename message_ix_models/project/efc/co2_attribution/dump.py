"""Dump one region's activity, inputs, outputs and relation entries of solved scenarios.

The CO2 attribution works from these files and never opens the platform itself.

Read-only. Each scenario is opened without model initialisation, which on a JDBC
platform would check the scenario out and so lock it; it is released and the
platform closed before the next one is opened. Do not run two dumps of the same
scenario at once.

    python -m message_ix_models.project.efc.co2_attribution.dump \\
        --platform message-jdbc-pg --region R12_CHN --out flows \\
        --scenario chn_baseline_sf_growth_mid_cost_mid \\
        --scenario chn_nz2060_sf_growth_mid_cost_mid
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

log = logging.getLogger(__name__)

MODEL = "MESSAGEix-GLOBIOM-GAINS 2.1-MT-R12 EFC"

# Item kind, name and the dimension that holds the region.
ITEMS = [
    ("var", "ACT", "node_loc"),
    ("par", "input", "node_loc"),
    ("par", "output", "node_loc"),
    ("par", "relation_activity", "node_loc"),
    ("par", "demand", "node"),
    ("par", "bound_activity_lo", "node_loc"),
    ("par", "bound_activity_up", "node_loc"),
]


def _metadata(mp, model: str, scenario: str, version: int | None = None):
    """Metadata row of the default version, or of `version` when one is named."""
    meta = mp.scenario_list(model=model, default=False)
    meta = meta[(meta["model"] == model) & (meta["scenario"] == scenario)]
    if meta.empty:
        raise ValueError(f"no metadata for {model}/{scenario}")
    if version is None:
        chosen = meta[meta["is_default"].astype(bool)]
        what = "default version"
    else:
        chosen = meta[meta["version"].astype(int) == int(version)]
        what = f"version {version}"
    if len(chosen) != 1:
        raise ValueError(f"{scenario}: expected one {what}, found {len(chosen)}")
    row = chosen.iloc[0]
    if bool(row["is_locked"]):
        raise RuntimeError(
            f"{scenario}#{row['version']} is locked by {row['lock_user']} since "
            f"{row['lock_date']}; not opening, not unlocking"
        )
    return row


def _open_without_initialize(mp, model: str, scenario: str, version: int):
    import ixmp
    import message_ix

    scen = message_ix.Scenario.__new__(message_ix.Scenario)
    ixmp.TimeSeries.__init__(scen, mp, model, scenario, version=version)
    if int(scen.version) != int(version):
        raise ValueError(f"opened version {scen.version}, expected {version}")
    if scen.scheme not in ("MESSAGE", "MESSAGE-MACRO"):
        raise ValueError(f"unexpected scheme {scen.scheme!r}")
    return scen


def _read(scen, kind: str, name: str, filters: dict):
    """Read one item with every filter dimension checked; None if the item is absent."""
    exists = {"par": scen.has_par, "var": scen.has_var}[kind](name)
    if not exists:
        return None
    filters = {k: sorted(v) for k, v in filters.items()}
    dims = set(scen.idx_names(name))
    unknown = set(filters) - dims
    if unknown:
        raise KeyError(
            f"{kind} {name}: filter dims {sorted(unknown)} not in {sorted(dims)}"
        )
    if any(len(v) == 0 for v in filters.values()):
        raise ValueError(f"{kind} {name}: empty filter list would read everything")
    return getattr(scen, kind)(name, filters=filters)


def _release(scen) -> None:
    import jpype

    try:
        scen.discard_changes()
    except jpype.JException as exc:
        if "not checked out" not in str(exc.getMessage()):
            raise


def extract(
    platform: str,
    scenario: str,
    region: str,
    out: Path,
    version: int | None = None,
    model: str = MODEL,
) -> None:
    import ixmp

    out.mkdir(parents=True)
    mp = ixmp.Platform(platform)
    try:
        row = _metadata(mp, model, scenario, version)
        scen = _open_without_initialize(mp, model, scenario, int(row["version"]))
        try:
            if not scen.has_solution():
                raise RuntimeError(f"{scenario}#{scen.version} has no solution")
            for kind, name, node_dim in ITEMS:
                data = _read(scen, kind, name, {node_dim: [region]})
                if data is None:
                    raise RuntimeError(f"{kind} {name} missing in {scenario}")
                data.to_parquet(out / f"{kind}_{name}.parquet")
                print(
                    f"{scenario}#{scen.version} {kind} {name}: {len(data)} rows",
                    flush=True,
                )
        finally:
            _release(scen)
    finally:
        mp.close_db()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--platform", required=True)
    p.add_argument("--model", default=MODEL)
    p.add_argument("--region", required=True)
    p.add_argument("--scenario", action="append", required=True)
    p.add_argument("--out", type=Path, required=True, help="must not exist")
    p.add_argument("--version", type=int, help="only with a single --scenario")
    args = p.parse_args(argv)
    if args.version is not None and len(args.scenario) != 1:
        p.error("--version needs exactly one --scenario")
    if args.out.exists():
        p.error(f"{args.out} already exists")
    if len(set(args.scenario)) != len(args.scenario):
        p.error("duplicate scenario")
    for scenario in args.scenario:
        extract(
            args.platform,
            scenario,
            args.region,
            args.out / scenario,
            args.version,
            args.model,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
