"""Load SSP starting scenarios onto a local ixmp platform.

Edit :data:`.data.STARTING_SCENARIO_XLSX` to map each workflow scenario name to
an Excel dump. The workflow later loads these identifiers:

- platform: ``local``
- model: ``MESSAGEix-GLOBIOM 2.0-M-R12 Investment``
- scenarios: ``ssp1_1000f`` … ``ssp5_1000f``

Run from the message-ix-models environment::

    python -m message_ix_models.project.investment.load_starting_scenarios
    python -m message_ix_models.project.investment.load_starting_scenarios ssp2_1000f
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Iterable
from pathlib import Path

import ixmp
import message_ix

from message_ix_models.project.investment.data import (
    DEFAULT_MODEL,
    DEFAULT_PLATFORM,
    SCEN_NAMES,
    STARTING_SCENARIO_XLSX,
    candidate_data_dirs,
    find_input_file,
)

log = logging.getLogger(__name__)


def locate_scenario_xlsx(scenario_name: str, path: Path | str | None = None) -> Path:
    """Return the Excel dump for one starting scenario."""
    if path is not None:
        resolved = Path(path)
        if not resolved.exists():
            raise FileNotFoundError(resolved)
        return resolved

    xlsx_name = STARTING_SCENARIO_XLSX.get(scenario_name)
    if not xlsx_name:
        raise FileNotFoundError(
            f"No Excel file is mapped to scenario {scenario_name!r}. "
            "Set it in STARTING_SCENARIO_XLSX."
        )

    try:
        return find_input_file(xlsx_name)
    except FileNotFoundError:
        tried = [directory / xlsx_name for directory in candidate_data_dirs()]
        raise FileNotFoundError(
            f"{xlsx_name!r} for {scenario_name!r} was not found. Looked in:\n  - "
            + "\n  - ".join(str(p) for p in tried)
        )


def _scenario_exists(mp: ixmp.Platform, model_name: str, scenario_name: str) -> bool:
    try:
        listed = mp.scenario_list(model=model_name, scen=scenario_name, default=False)
    except ValueError:
        return False
    return len(listed) > 0


def load_scenario_to_local(
    scenario_name: str,
    xlsx_path: Path | str | None = None,
    platform_name: str = DEFAULT_PLATFORM,
    model_name: str = DEFAULT_MODEL,
    mp: ixmp.Platform | None = None,
) -> message_ix.Scenario:
    """Import one Excel dump as a workflow starting scenario."""
    xlsx_path = locate_scenario_xlsx(scenario_name, xlsx_path)
    log.info(
        "Import %s → ixmp://%s/%s/%s",
        xlsx_path,
        platform_name,
        model_name,
        scenario_name,
    )

    close_mp = mp is None
    if mp is None:
        mp = ixmp.Platform(name=platform_name)

    try:
        if _scenario_exists(mp, model_name, scenario_name):
            scen = message_ix.Scenario(mp, model_name, scenario_name)
            log.info("Already present: %s", scen.url)
            return scen

        scen = message_ix.Scenario(
            mp,
            model_name,
            scenario_name,
            version="new",
            annotation=f"Imported from {xlsx_path.name} for the CoC workflow",
        )
        # read_excel() already commits when commit_steps is False.
        scen.read_excel(xlsx_path, add_units=True, init_items=True)
        scen.set_as_default()
        log.info("Imported %s", scen.url)
        return scen
    finally:
        if close_mp:
            mp.close_db()


def load_starting_scenarios(
    scenario_names: Iterable[str] | None = None,
    platform_name: str = DEFAULT_PLATFORM,
    model_name: str = DEFAULT_MODEL,
) -> list[message_ix.Scenario]:
    """Import every mapped starting scenario that has an Excel dump."""
    names = list(scenario_names) if scenario_names is not None else list(SCEN_NAMES)
    unknown = [name for name in names if name not in STARTING_SCENARIO_XLSX]
    if unknown:
        raise KeyError(
            "Unknown starting scenario(s): "
            + ", ".join(unknown)
            + ". Known names: "
            + ", ".join(STARTING_SCENARIO_XLSX)
        )

    loaded: list[message_ix.Scenario] = []
    skipped: list[str] = []
    mp = ixmp.Platform(name=platform_name)
    try:
        for scenario_name in names:
            xlsx_name = STARTING_SCENARIO_XLSX.get(scenario_name)
            if not xlsx_name:
                skipped.append(scenario_name)
                log.warning(
                    "Skip %s: no Excel file mapped in STARTING_SCENARIO_XLSX",
                    scenario_name,
                )
                continue
            loaded.append(
                load_scenario_to_local(
                    scenario_name,
                    platform_name=platform_name,
                    model_name=model_name,
                    mp=mp,
                )
            )
    finally:
        mp.close_db()

    if skipped:
        log.warning("Unmapped scenarios: %s", ", ".join(skipped))
    if not loaded:
        raise FileNotFoundError(
            "No starting scenarios were imported. "
            "Map Excel files in STARTING_SCENARIO_XLSX."
        )
    return loaded


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(
        description="Load mapped SSP starting scenarios onto the local ixmp platform."
    )
    parser.add_argument(
        "scenarios",
        nargs="*",
        help="Scenario names to import. Default: every mapped scenario.",
    )
    parser.add_argument("--platform", default=DEFAULT_PLATFORM)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    args = parser.parse_args(argv)
    load_starting_scenarios(
        scenario_names=args.scenarios or None,
        platform_name=args.platform,
        model_name=args.model,
    )


if __name__ == "__main__":
    main()
