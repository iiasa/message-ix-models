"""Paths and constants for the investment / cost-of-capital workflow."""

from __future__ import annotations

import logging
from pathlib import Path

from message_ix_models.util import HAS_MESSAGE_DATA, local_data_path, package_data_path

log = logging.getLogger(__name__)

DEFAULT_PLATFORM = "local"
DEFAULT_MODEL = "MESSAGEix-GLOBIOM 2.0-M-R12 Investment"
SCEN_NAMES = [
    "ssp1_1000f",
    "ssp2_1000f",
    "ssp3_1000f",
    "ssp4_1000f",
    "ssp5_1000f",
]
# Excel dumps used to populate the starting scenarios on a local platform.
# Keys are the scenario names the workflow later loads.
# Values are Excel file names; set a value when the dump is available.
# Unspecified files can be added later without changing the loader.
STARTING_SCENARIO_XLSX = {
    "ssp1_1000f": None,
    "ssp2_1000f": "ssp2_v6_baseline_default.xlsx",
    "ssp3_1000f": None,
    "ssp4_1000f": None,
    "ssp5_1000f": None,
}
CF_NAMES = [
    "locf",
    "hicf_his",
    "hicf_fair",
]

# Input files required before the workflow can build CoC investment costs.
REQUIRED_INPUT_FILES = [
    "Reg_data.xlsx",
    "ICF_R12.xlsx",
    "CarbonEmission.xlsx",
    "Population_WB.xlsx",
]
SSP_INDICATOR_PREFIXES = [
    "Low_ICF_his",
    "High_ICF_his",
    "High_ICF_coc",
    "Baseline",
]
SSP_INDICATOR_DIRNAMES = ["SSP_scenario", "SSP_scenario_new"]


def candidate_data_dirs() -> list[Path]:
    """Return directories that may contain investment input files."""
    dirs = [
        package_data_path("investment"),
        local_data_path("investment"),
    ]
    if HAS_MESSAGE_DATA:
        from message_ix_models.util import private_data_path

        dirs.append(private_data_path("investment"))
    # Preserve order while dropping duplicates
    unique: list[Path] = []
    for path in dirs:
        if path not in unique:
            unique.append(path)
    return unique


def investment_data_dir() -> Path:
    """Return the preferred directory for investment inputs and generated CSVs.

    Search order:
    1. ``message_ix_models/data/investment`` if it already contains inputs
    2. the user's local data ``investment`` directory
    3. ``message_data/data/investment`` when that repository is installed
    4. otherwise ``message_ix_models/data/investment``
    """
    for path in candidate_data_dirs():
        if path.exists() and any((path / name).exists() for name in REQUIRED_INPUT_FILES):
            return path
    return package_data_path("investment")


def find_input_file(name: str) -> Path:
    """Locate one investment input file, or raise a clear error."""
    tried = []
    for directory in candidate_data_dirs():
        path = directory / name
        tried.append(path)
        if path.exists():
            return path
    raise FileNotFoundError(
        f"Investment input file {name!r} was not found. Looked in:\n  - "
        + "\n  - ".join(str(p) for p in tried)
        + "\nPlace the file in message_ix_models/data/investment/ "
        "or in the local data directory under investment/."
    )


def ssp_indicator_dir() -> Path:
    """Locate the directory with SSP indicator Excel files."""
    tried = []
    for directory in candidate_data_dirs():
        for dirname in SSP_INDICATOR_DIRNAMES:
            path = directory / dirname
            tried.append(path)
            if path.is_dir() and any(path.glob("*_Indicators_2020_2100.xlsx")):
                return path
    raise FileNotFoundError(
        "SSP indicator files were not found. Looked in:\n  - "
        + "\n  - ".join(str(p) for p in tried)
        + "\nExpected files named like "
        "'Low_ICF_his_SSP2_Indicators_2020_2100.xlsx'."
    )


def find_ssp_indicator_file(prefix: str, ssp: str) -> Path | None:
    """Return one SSP indicator file, matching names case-insensitively."""
    directory = ssp_indicator_dir()
    expected = f"{prefix}_{ssp}_Indicators_2020_2100.xlsx"
    direct = directory / expected
    if direct.exists():
        return direct
    expected_lower = expected.lower()
    for path in directory.glob("*.xlsx"):
        if path.name.lower() == expected_lower:
            return path
    return None


def missing_input_files() -> list[str]:
    """Return required input files that cannot be found."""
    missing = []
    for name in REQUIRED_INPUT_FILES:
        try:
            find_input_file(name)
        except FileNotFoundError:
            missing.append(name)

    try:
        indicator_dir = ssp_indicator_dir()
    except FileNotFoundError:
        missing.append("SSP_scenario/*_Indicators_2020_2100.xlsx")
        return missing

    for prefix in SSP_INDICATOR_PREFIXES:
        for ssp_n in range(1, 6):
            ssp = f"SSP{ssp_n}"
            if find_ssp_indicator_file(prefix, ssp) is None:
                missing.append(
                    f"{indicator_dir.name}/{prefix}_{ssp}_Indicators_2020_2100.xlsx"
                )
    return missing


def check_input_files() -> None:
    """Raise if any required investment input file is missing."""
    missing = missing_input_files()
    if missing:
        raise FileNotFoundError(
            "Missing investment input files:\n  - "
            + "\n  - ".join(missing)
            + f"\nPreferred data directory: {investment_data_dir()}"
        )
    log.info(f"Investment input files found under {investment_data_dir()}")


def platform_name_from_context(context) -> str:
    """Return the ixmp platform to use, defaulting to the local database."""
    name = None
    if getattr(context, "platform_info", None):
        name = context.platform_info.get("name")
    if not name and getattr(context, "core", None) is not None:
        name = context.core.platform_info.get("name")
    return name or DEFAULT_PLATFORM


def model_name_from_context(context) -> str:
    """Return the model name to use for starting scenarios."""
    name = None
    if getattr(context, "scenario_info", None):
        name = context.scenario_info.get("model")
    if not name and getattr(context, "core", None) is not None:
        name = context.core.scenario_info.get("model")
    return name or DEFAULT_MODEL
