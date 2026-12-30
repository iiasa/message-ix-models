#!/usr/bin/env python
"""Build a shareable static HTML dashboard for EFC vs MESSAGE comparison.

Tab 1 Indicators: hist / EFC / MESSAGE sensitivity cut-offs (filterable).
Tab 2 Sector and techs: SSP2 inv_cost line plots + plan placeholders.
Tab 3 By usage: sector stacks for H2 / methanol / ammonia (2030–2060).
Tab 4 Key sectors: five stacked-area sectors, Baseline vs selected nz2060.
Tab 5 Policy: text table from the policy workbook (blank stage highlighted).

One-click (conda activate message_env_x86)::

    python build_dashboard.py
"""

from __future__ import annotations

import base64
import html
import json
import re
from pathlib import Path

import pandas as pd
import yaml

SCRIPT_DIR = Path(__file__).resolve().parent
DATA_DIR = SCRIPT_DIR / "data"
OUTPUT_DIR = SCRIPT_DIR / "output"
YAML_PATH = SCRIPT_DIR.parent / "variable_ribbon_generic.yaml"
CHECK_DIR = SCRIPT_DIR.parent / "data" / "vet" / "check"

HIST_XLSX = "20261122.xlsx"
POLICY_XLSX = "20261126.xlsx"
EFC_GUESSED_CSV = "efc_estimate_guessed.csv"
EFC_FIGURE = "efc_estimate_figure.jpg"
EFC_SECTOR_FIGURE = "efc_sector_figure.jpg"
SCENARIO_POOL_YAML = "scenario_pool.yaml"
USAGE_EFC_IMAGES = {
    "hydrogen": "hydrogen.jpg",
    "methanol": "methanol.jpg",
    "ammonia": "ammonia.jpg",
}

REGION = "R12_CHN"
MSG_YEARS = (2020, 2025, 2040, 2060)
USAGE_YEARS = [2030, 2040, 2050, 2060]
INV_COST_YEARS = list(range(2020, 2101, 5))
DIFF_THRESHOLD = 0.20

# Short name: ...nz2060_sf_<SHORT>_generic_flows.xlsx
SHORT_NAME_RE = re.compile(
    r"nz2060_sf_(.+)_generic_flows\.xlsx$", re.IGNORECASE
)

TAB2_SSP_SLOTS = ["SSP2", "SSP1"]
# Short name of the run that fills the SSP1 slot: the workflow's cost level "ssp1"
# (mix-models efc run --cost ssp1), i.e. the file
# ...nz2060_sf_growth_mid_cost_ssp1_generic_flows.xlsx
TAB2_SSP1_SHORT = "growth_mid_cost_ssp1"
TAB2_COST_COLS = ["cost_hi", "cost_mid", "cost_lo"]
TAB2_GROWTH_ROWS = ["growth_hi", "growth_mid", "growth_lo"]
TAB2_SENS_SLOTS = [
    f"{g}_{c}" for g in TAB2_GROWTH_ROWS for c in TAB2_COST_COLS
]
# Planned Diffusion × Cost cases (text diagram; x = run to include).
TAB2_SENS_MARKS = {
    ("growth_hi", "cost_lo"),
    ("growth_mid", "cost_mid"),
    ("growth_lo", "cost_hi"),
}
# Prefer these sectors first on Tab 2; others keep relative order after.
TAB2_SECTOR_PRIORITY = ["hydrogen", "methanol", "ammonia"]

TAB2_INTRO = "Sensitivity analysis: Diffusion × Cost"
TAB3_PRIMARY_SLOT = "oct"  # short name for the filled MESSAGE usage panel
URL_RE = re.compile(r"(https?://[^\s<>\"']+)")

USAGE_GROUP_TITLES = {
    "hydrogen": "in|sector|hydrogen (Mt)",
    "methanol": "in|sector|methanol (Mt)",
    "ammonia": "in|sector|ammonia (Mt)",
}

# Tab 4: five deliverable key-sector stacked-area groups.
KEY_SECTOR_SPECS = [
    {
        "id": "shipping",
        "yaml_title": "in|shipping|by commodity (EJ)",
        "display": "Shipping",
        "note": (
            "International shipping only; domestic shipping not included. "
            "R12_CHN downscaled considering its import + export in the global total."
        ),
    },
    {
        "id": "aviation",
        "yaml_title": "in|aviation|by commodity (EJ)",
        "display": "Aviation",
        "note": "Both domestic and international aviation included.",
    },
    {
        "id": "olefins_btx",
        "yaml_title": "in|olefins & BTX|by commodity (Mt)",
        "display": "Olefins & BTX",
        "note": (
            "MTO routes competing with steam cracking and ethanol-to-ethylene."
        ),
    },
    {
        "id": "iron",
        "yaml_title": "in|iron|by commodity (EJ)",
        "display": "Iron",
        "note": "DRI-H2 sponge iron competing with pig iron.",
    },
    {
        "id": "industry_high_temp",
        "yaml_title": "in|industry high temp heat|by commodity (EJ)",
        "display": "Industry high temp heat",
        "note": "",
    },
]
KEY_COLORS_YAML = (
    SCRIPT_DIR.parent / "deliverables_key_plots" / "colors.yaml"
)
# Variable parts: dim_head | dim_t | dim_m | dim_c | dim_l
DIM_INDEX = {"dim_head": 0, "dim_t": 1, "dim_m": 2, "dim_c": 3, "dim_l": 4}

H2_TITLE = "in|sector|hydrogen (Mt)"
# Tab1 methanol total = consumption (same basis as hist yearbook), not domestic
# production. Production is lower because of meth_imp (see MEOH_GREEN_SCALE_TITLE).
MEOH_TITLE = "in|sector|methanol (Mt)"
H2_INDICATOR_TITLE = "in|sector|hydrogen (Mt)"  # hydrogen total for tab1
H2_GREEN_SCALE_TITLE = "out|hydrogen production|by technology (Mt)"
MEOH_GREEN_SCALE_TITLE = "out|methanol production|by technology (Mt)"
NH3_TITLE = "out|ammonia production|by technology (Mt)"

GREEN_H2_PATTERNS = [
    "out|h2_bio|*|hydrogen|*",
    "out|h2_bio_ccs|*|hydrogen|*",
    "out|h2_elec_alk|*|hydrogen|*",
    "out|h2_elec_pem|*|hydrogen|*",
    "out|h2_elec_soe|*|hydrogen|*",
    "out|h2_pyro_elec|*|hydrogen|*",
]
# Biomass routes (optional in green MeOH / NH3 definitions).
GREEN_MEOH_BIOMASS_PATTERNS = [
    "out|meth_bio|*|methanol|primary",
    "out|meth_bio_ccs|*|methanol|primary",
    "out|meth_bio|*|methanol|primary_material",
    "out|meth_bio_ccs|*|methanol|primary_material",
]
GREEN_MEOH_NONBIO_PATTERNS = [
    "out|meth_h2|*|methanol|primary",
    "out|meth_h2|*|methanol|primary_material",
]
GREEN_MEOH_PATTERNS = GREEN_MEOH_BIOMASS_PATTERNS + GREEN_MEOH_NONBIO_PATTERNS

GREEN_NH3_BIOMASS_PATTERNS = [
    "out|biomass_NH3|*|NH3|*",
    "out|biomass_NH3_ccs|*|NH3|*",
]
GREEN_NH3_NONBIO_PATTERNS = [
    "out|electr_NH3|*|NH3|*",
]
GREEN_NH3_PATTERNS = GREEN_NH3_BIOMASS_PATTERNS + GREEN_NH3_NONBIO_PATTERNS

INDICATOR_ORDER = [
    "hydrogen",
    "green_hydrogen",
    "green_share_hydrogen",
    "methanol",
    "green_methanol_bio_incl",
    "green_share_methanol_bio_incl",
    "green_methanol_bio_excl",
    "green_share_methanol_bio_excl",
    "ammonia",
    "green_ammonia_bio_incl",
    "green_share_ammonia_bio_incl",
    "green_ammonia_bio_excl",
    "green_share_ammonia_bio_excl",
]

INDICATOR_LABELS = {
    "hydrogen": "hydrogen",
    "green_hydrogen": "green hydrogen",
    "green_share_hydrogen": "share of green hydrogen",
    "methanol": "methanol",
    "green_methanol_bio_incl": "green methanol (w/ biomass)",
    "green_share_methanol_bio_incl": "share of green methanol (w/ biomass)",
    "green_methanol_bio_excl": "green methanol (w/o biomass)",
    "green_share_methanol_bio_excl": "share of green methanol (w/o biomass)",
    "ammonia": "ammonia",
    "green_ammonia_bio_incl": "green ammonia (w/ biomass)",
    "green_share_ammonia_bio_incl": "share of green ammonia (w/ biomass)",
    "green_ammonia_bio_excl": "green ammonia (w/o biomass)",
    "green_share_ammonia_bio_excl": "share of green ammonia (w/o biomass)",
}

ROW_GROUPS = {
    "hydrogen": "g-h2",
    "green_hydrogen": "g-h2",
    "green_share_hydrogen": "g-h2 g-end",
    "methanol": "g-meoh",
    "green_methanol_bio_incl": "g-meoh",
    "green_share_methanol_bio_incl": "g-meoh",
    "green_methanol_bio_excl": "g-meoh",
    "green_share_methanol_bio_excl": "g-meoh g-end",
    "ammonia": "g-nh3",
    "green_ammonia_bio_incl": "g-nh3",
    "green_share_ammonia_bio_incl": "g-nh3",
    "green_ammonia_bio_excl": "g-nh3",
    "green_share_ammonia_bio_excl": "g-nh3 g-end",
}

# Small note under hydrogen 2025_msg.
H2_MSG2025_NOTE = (
    "A good coverage of hydrogen in methanol and ammonia production (captive), "
    "refinery, and industrial byproduct, while lacking good representation of "
    "coal chemicals and other general chemical use (10% and 14%)."
)

# CHEDR green MeOH/NH3 hist (report does not define what “green” covers).
GREEN_FUEL_HIST_SOURCE = "China Hydrogen Energy Development Report 2026 P13"
GREEN_FUEL_HIST_SCOPE_NOTE = (
    "China Hydrogen Energy Development Report did not specify the scope of "
    "green methanol and ammonia."
)

# Tab 3 sub-tab display labels (data keys stay hydrogen/methanol/ammonia).
TAB3_FUEL_LABELS = {
    "hydrogen": "green hydrogen",
    "methanol": "green methanol",
    "ammonia": "green ammonia",
}

# Map legacy hist/EFC indicator names onto the biomass-included rows.
LEGACY_GREEN_ALIASES = {
    "green_methanol": "green_methanol_bio_incl",
    "green_share_methaol": "green_share_methanol_bio_incl",
    "green_ammonia": "green_ammonia_bio_incl",
    "green_share_ammonia": "green_share_ammonia_bio_incl",
}

ENERGY_LEVELS = {
    "final", "secondary", "useful", "primary", "intermediate", "desulfurized",
    "stocks", "refinery", "export", "import", "resource", "piped-gas", "LU",
    "land_use", "dummy", "dummy_emission", "water_supply", "wastewater",
}
MATERIAL_LEVELS = {
    "final_material", "secondary_material", "primary_material",
    "tertiary_material", "useful_material", "waste_material", "new_scrap",
    "old_scrap_1", "old_scrap_2", "old_scrap_3", "end_of_life", "demand",
    "product", "import_fs", "export_fs", "captive",
}

DASHBOARD_TITLE = (
    "Dashboard: how EFC results sit in additional MESSAGE sensitivity runs"
)
OBJECTIVE_TEXT = (
    "To interpret how the levels of fuel uptake in usage sectors that EFC "
    "presented at the COP event sit in sensitivity runs. Also to provide "
    "MESSAGE final results to the final report."
)
TAB1_SUPPORT_LINE = (
    "The tab is supporting this set of results in EFC event/final report."
)
TABLE_TITLE = (
    "Region: R12_CHN, Scenario: net zero scenarios with sensitivity on "
    "technology costs and diffusion"
)

LINE_COLORS = [
    "#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#9467bd",
    "#8c564b", "#e377c2", "#7f7f7f", "#bcbd22", "#17becf",
    "#393b79", "#637939", "#8c6d31", "#843c39",
]


def expand_var_pattern(pattern: str, available: set[str]) -> list[str]:
    if "*" not in pattern:
        return [pattern]
    segs = pattern.split("|")
    rx_segs = [r"[^|]+" if s == "*" else re.escape(s) for s in segs]
    rx = re.compile("^" + r"\|".join(rx_segs) + "$")
    hits = sorted(v for v in available if rx.match(v))
    return hits if hits else [pattern]


def infer_unit(dim_l: str) -> str:
    if dim_l in MATERIAL_LEVELS:
        return "Mt"
    if dim_l in ENERGY_LEVELS or str(dim_l).startswith("useful_"):
        return "GWa"
    return ""


def short_name_from_filename(fname: str) -> str | None:
    m = SHORT_NAME_RE.search(Path(fname).name)
    return m.group(1) if m else None


def load_yaml_full(yaml_path: Path) -> dict:
    with open(yaml_path, encoding="utf-8") as f:
        return yaml.safe_load(f)


def load_yaml_groups(cfg: dict) -> dict[str, dict]:
    return {g["title"]: g for g in (cfg.get("groups") or []) if g.get("title")}


def read_flows(path: Path) -> pd.DataFrame:
    df = pd.read_excel(path)
    rename = {}
    for c in df.columns:
        key = str(c).lower()
        if key == "variable":
            rename[c] = "Variable"
        elif key == "region":
            rename[c] = "Region"
        elif key == "unit":
            rename[c] = "Unit"
    return df.rename(columns=rename)


def sum_patterns(
    df: pd.DataFrame,
    patterns: list[str],
    year: int,
    scale_factor: float | None = None,
    scale_from_unit: str | None = None,
) -> float:
    available = set(df["Variable"].astype(str))
    vars_: list[str] = []
    for pat in patterns:
        vars_.extend(expand_var_pattern(pat, available))
    vars_ = sorted(set(vars_))
    if not vars_:
        return 0.0
    if year not in df.columns and str(year) not in df.columns:
        raise KeyError(f"Year {year} not in flows columns")
    ycol = year if year in df.columns else str(year)
    sub = df[df["Variable"].isin(vars_)].copy()
    units = sub["Variable"].astype(str).str.split("|").str[-1].map(infer_unit)
    values = sub[ycol].fillna(0).astype(float)
    if scale_factor is not None:
        if scale_from_unit:
            scaled = values.where(units != scale_from_unit, values * scale_factor)
            return float(scaled.sum())
        return float((values * scale_factor).sum())
    return float(values.sum())


def msg_indicator_values(
    df: pd.DataFrame, groups: dict[str, dict], year: int
) -> dict[str, float | None]:
    h2 = groups[H2_INDICATOR_TITLE]
    h2_green_scale = groups[H2_GREEN_SCALE_TITLE]
    meoh = groups[MEOH_TITLE]
    meoh_green_scale = groups[MEOH_GREEN_SCALE_TITLE]
    nh3 = groups[NH3_TITLE]

    hydrogen = sum_patterns(
        df, list(h2["variables"]), year,
        scale_factor=h2.get("scale_factor"),
        scale_from_unit=h2.get("scale_from_unit"),
    )
    green_h2 = sum_patterns(
        df, GREEN_H2_PATTERNS, year,
        scale_factor=h2_green_scale.get("scale_factor"),
        scale_from_unit=h2_green_scale.get("scale_from_unit"),
    )
    # Consumption (aligns with hist yearbook); production kept for green share.
    methanol = sum_patterns(
        df, list(meoh["variables"]), year,
        scale_factor=meoh.get("scale_factor"),
        scale_from_unit=meoh.get("scale_from_unit"),
    )
    meoh_prod = sum_patterns(
        df, list(meoh_green_scale["variables"]), year,
        scale_factor=meoh_green_scale.get("scale_factor"),
        scale_from_unit=meoh_green_scale.get("scale_from_unit"),
    )
    green_meoh_incl = sum_patterns(
        df, GREEN_MEOH_PATTERNS, year,
        scale_factor=meoh_green_scale.get("scale_factor"),
        scale_from_unit=meoh_green_scale.get("scale_from_unit"),
    )
    green_meoh_excl = sum_patterns(
        df, GREEN_MEOH_NONBIO_PATTERNS, year,
        scale_factor=meoh_green_scale.get("scale_factor"),
        scale_from_unit=meoh_green_scale.get("scale_from_unit"),
    )
    ammonia = sum_patterns(
        df, list(nh3["variables"]), year,
        scale_factor=nh3.get("scale_factor"),
        scale_from_unit=nh3.get("scale_from_unit"),
    )
    green_nh3_incl = sum_patterns(
        df, GREEN_NH3_PATTERNS, year,
        scale_factor=nh3.get("scale_factor"),
        scale_from_unit=nh3.get("scale_from_unit"),
    )
    green_nh3_excl = sum_patterns(
        df, GREEN_NH3_NONBIO_PATTERNS, year,
        scale_factor=nh3.get("scale_factor"),
        scale_from_unit=nh3.get("scale_from_unit"),
    )

    def share(num: float, den: float) -> float | None:
        if den == 0:
            return None
        return num / den

    return {
        "hydrogen": hydrogen,
        "green_hydrogen": green_h2,
        "green_share_hydrogen": share(green_h2, hydrogen),
        "methanol": methanol,
        "green_methanol_bio_incl": green_meoh_incl,
        # Green share of domestic production (not consumption; trade can
        # make green out > sector in).
        "green_share_methanol_bio_incl": share(green_meoh_incl, meoh_prod),
        "green_methanol_bio_excl": green_meoh_excl,
        "green_share_methanol_bio_excl": share(green_meoh_excl, meoh_prod),
        "ammonia": ammonia,
        "green_ammonia_bio_incl": green_nh3_incl,
        "green_share_ammonia_bio_incl": share(green_nh3_incl, ammonia),
        "green_ammonia_bio_excl": green_nh3_excl,
        "green_share_ammonia_bio_excl": share(green_nh3_excl, ammonia),
    }


def load_context_objective(path: Path) -> tuple[str, str]:
    raw = pd.read_excel(path, header=None)
    context = objective = ""
    for i in range(len(raw)):
        cell = str(raw.iloc[i, 0]).strip() if pd.notna(raw.iloc[i, 0]) else ""
        if cell.lower() == "context" and i + 1 < len(raw):
            context = str(raw.iloc[i + 1, 0]).strip()
        if cell.lower() == "objective" and i + 1 < len(raw):
            objective = str(raw.iloc[i + 1, 0]).strip()
    return context, objective


def load_hist_and_sources(
    path: Path,
) -> tuple[dict[str, dict[str, float]], list[dict[str, str]]]:
    raw = pd.read_excel(path, header=None)
    header_row = None
    for i in range(len(raw)):
        if str(raw.iloc[i, 0]).strip() == "Indicators":
            header_row = i
            break
    if header_row is None:
        raise SystemExit(f"Could not find Indicators header in {path}")

    headers = {
        str(raw.iloc[header_row, c]).strip(): c
        for c in range(raw.shape[1])
        if pd.notna(raw.iloc[header_row, c])
    }
    # Support either layout (cols may shift)
    c2020 = headers.get("2020_hist")
    c2025 = headers.get("2025_hist")
    c_src = headers.get("Source")
    # Fallback: scan row for known names when header row uses sparse cols
    if c2020 is None or c2025 is None:
        for c in range(raw.shape[1]):
            h = raw.iloc[header_row, c]
            if pd.isna(h):
                continue
            hs = str(h).strip()
            if hs == "2020_hist":
                c2020 = c
            elif hs == "2025_hist":
                c2025 = c
            elif hs == "Source":
                c_src = c

    hist: dict[str, dict[str, float]] = {"2020": {}, "2025": {}}
    sources: list[dict[str, str]] = []
    source_indicators = {
        "hydrogen", "green_hydrogen", "methanol", "green_methanol",
        "green_methanol_bio_excl", "ammonia", "green_ammonia",
        "green_ammonia_bio_excl",
    }

    for i in range(header_row + 1, len(raw)):
        name = raw.iloc[i, 0]
        if pd.isna(name):
            # Also allow indicator in col0 empty if name in another col — skip
            continue
        name_s = str(name).strip()
        if name_s.lower().startswith("tab_"):
            break
        if c2020 is not None and pd.notna(raw.iloc[i, c2020]):
            hist["2020"][name_s] = float(raw.iloc[i, c2020])
        if c2025 is not None and pd.notna(raw.iloc[i, c2025]):
            hist["2025"][name_s] = float(raw.iloc[i, c2025])
        if (
            c_src is not None
            and name_s in source_indicators
            and pd.notna(raw.iloc[i, c_src])
        ):
            text = str(raw.iloc[i, c_src]).strip()
            if text:
                sources.append({"indicator": name_s, "text": text})

    # Alias legacy green_* hist keys onto biomass-included indicators.
    for year_map in hist.values():
        for old, new in LEGACY_GREEN_ALIASES.items():
            if old in year_map and new not in year_map:
                year_map[new] = year_map[old]
    # Normalize CHEDR green MeOH/NH3 source labels (scope undefined in report).
    cleaned: list[dict[str, str]] = []
    for s in sources:
        ind = LEGACY_GREEN_ALIASES.get(s["indicator"], s["indicator"])
        if s["indicator"] in {"green_methanol", "green_ammonia"} or ind in {
            "green_methanol_bio_incl",
            "green_ammonia_bio_incl",
        }:
            if "Hydrogen Energy Development Report" in s["text"] or not s["text"]:
                cleaned.append({"indicator": ind, "text": GREEN_FUEL_HIST_SOURCE})
                continue
        cleaned.append({"indicator": ind, "text": s["text"]})
    seen: set[tuple[str, str]] = set()
    sources = []
    for s in cleaned:
        key = (s["indicator"], s["text"])
        if key in seen:
            continue
        seen.add(key)
        sources.append(s)
    return hist, sources


def load_tab2_sectors(path: Path) -> list[dict]:
    raw = pd.read_excel(path, header=None)
    start = None
    for i in range(len(raw)):
        if str(raw.iloc[i, 0]).strip().lower() == "tab_2":
            start = i + 1
            break
    if start is None:
        return []

    sectors: list[dict] = []
    current: dict | None = None
    for i in range(start, len(raw)):
        a = raw.iloc[i, 0]
        b = raw.iloc[i, 1]
        if pd.notna(a):
            name = str(a).strip()
            if name.lower().startswith("sectors") or name.lower().startswith("tab_"):
                if name.lower().startswith("tab_"):
                    break
                continue
            current = {"name": name, "techs": []}
            sectors.append(current)
        elif pd.notna(b) and current is not None:
            current["techs"].append(str(b).strip())

    # Ensure dri_steel is on the iron list
    for s in sectors:
        if s["name"].strip().lower() == "iron":
            if "dri_steel" not in s["techs"]:
                s["techs"].append("dri_steel")
    return sectors


def load_efc_guesses(path: Path) -> dict[str, dict[str, float]]:
    df = pd.read_csv(path)
    out: dict[str, dict[str, float]] = {"2040": {}, "2060": {}}
    for _, row in df.iterrows():
        year = str(int(row["year"]))
        out.setdefault(year, {})[str(row["indicator"])] = float(row["value"])
    # Alias legacy green_* EFC keys onto biomass-included indicators.
    for year_map in out.values():
        for old, new in LEGACY_GREEN_ALIASES.items():
            if old in year_map and new not in year_map:
                year_map[new] = year_map[old]
    return out


def _scenario_entry(
    fname: str,
    *,
    sid: str | None = None,
    label: str | None = None,
    filter_flag: bool | None = None,
) -> dict:
    short = short_name_from_filename(fname)
    resolved_id = sid or short or Path(fname).stem
    # Filter dropdown: any nz2060_sf_* run (unless filter: false forced)
    in_filter = short is not None if filter_flag is None else bool(filter_flag)
    return {
        "id": resolved_id,
        "file": fname,
        "label": label or short or resolved_id,
        "short": short or resolved_id,
        "filter": in_filter,
    }


def discover_nz2060_sf_files(check_dir: Path) -> list[str]:
    """All *chn_nz2060_sf_*_generic_flows.xlsx under the check folder."""
    if not check_dir.is_dir():
        return []
    names = []
    for p in sorted(check_dir.glob("*.xlsx")):
        if short_name_from_filename(p.name):
            names.append(p.name)
    return names


def load_scenario_pool(
    path: Path, check_dir: Path | None = None
) -> tuple[list[dict], dict]:
    with open(path, encoding="utf-8") as f:
        cfg = yaml.safe_load(f) or {}
    raw_list = cfg.get("scenarios") or []
    defaults = cfg.get("defaults") or {}
    scenarios: list[dict] = []
    seen_files: set[str] = set()
    for item in raw_list:
        fname = item["file"]
        seen_files.add(Path(fname).name)
        scenarios.append(
            _scenario_entry(
                fname,
                sid=item.get("id"),
                label=item.get("label"),
                filter_flag=item.get("filter"),
            )
        )
    # Auto-pick every chn_nz2060_sf_* file on disk (even if not listed in YAML).
    for fname in discover_nz2060_sf_files(check_dir or CHECK_DIR):
        if fname in seen_files:
            continue
        scenarios.append(_scenario_entry(fname))
        print(f"  auto-added filter scenario: {fname}")
    if not scenarios:
        raise SystemExit(f"No scenarios listed in {path}")
    return scenarios, defaults


def available_years(df: pd.DataFrame) -> set[int]:
    years = set()
    for c in df.columns:
        if isinstance(c, int):
            years.add(c)
        elif str(c).isdigit():
            years.add(int(c))
    return years


def compute_scenario_cutoffs(
    pool: list[dict], groups: dict[str, dict]
) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for item in pool:
        sid = item["id"]
        path = CHECK_DIR / item["file"]
        if not path.exists():
            raise SystemExit(f"Scenario file missing: {path}")
        df = read_flows(path)
        df = df[df["Region"].astype(str) == REGION].copy()
        years_avail = available_years(df)
        year_map: dict[str, dict[str, float | None]] = {}
        for y in MSG_YEARS:
            if y not in years_avail:
                continue
            year_map[str(y)] = msg_indicator_values(df, groups, y)
        out[sid] = {
            "label": item["label"],
            "short": item["short"],
            "file": item["file"],
            "filter": item["filter"],
            "years": year_map,
        }
        print(f"  scenario {sid} ({item['short']}): years {sorted(year_map)}")
    return out


def pick_inv_cost_row(sub: pd.DataFrame, year_cols: list[int]) -> pd.Series | None:
    if sub.empty:
        return None
    best = None
    best_n = -1
    for _, row in sub.iterrows():
        n = sum(1 for y in year_cols if y in row.index and pd.notna(row[y]))
        if n > best_n:
            best_n = n
            best = row
    return best if best_n > 0 else None


def load_inv_cost_by_sector(
    flows_path: Path, sectors: list[dict]
) -> list[dict]:
    df = read_flows(flows_path)
    df = df[df["Region"].astype(str) == REGION].copy()
    inv = df[df["Variable"].astype(str).str.startswith("inv_cost|")].copy()
    inv["tech"] = inv["Variable"].astype(str).str.split("|").str[1]

    year_cols = [y for y in INV_COST_YEARS if y in inv.columns]
    for c in inv.columns:
        if isinstance(c, int) and 2020 <= c <= 2100 and c not in year_cols:
            year_cols.append(c)
    year_cols = sorted(year_cols)

    out = []
    for sector in sectors:
        name = sector["name"]
        techs = sector.get("techs") or []
        series = []
        missing = []
        for i, tech in enumerate(techs):
            sub = inv[inv["tech"] == tech]
            row = pick_inv_cost_row(sub, year_cols)
            if row is None:
                missing.append(tech)
                continue
            values = [
                None if (y not in row.index or pd.isna(row[y])) else float(row[y])
                for y in year_cols
            ]
            series.append(
                {
                    "tech": tech,
                    "color": LINE_COLORS[i % len(LINE_COLORS)],
                    "years": year_cols,
                    "values": values,
                }
            )
        out.append(
            {
                "name": name,
                "series": series,
                "missing": missing,
                "placeholder": len(techs) == 0,
            }
        )
    return out


def build_dim_s_map(cfg: dict, available: set[str]) -> dict[str, str]:
    """First-match variable -> dim_s from YAML groups that declare dim_s."""
    mapping: dict[str, str] = {}
    for g in cfg.get("groups") or []:
        dim_s = g.get("dim_s")
        if not dim_s:
            continue
        for pat in g.get("variables") or []:
            for v in expand_var_pattern(pat, available):
                if v not in mapping:
                    mapping[v] = str(dim_s)
    return mapping


def load_usage_by_sector(
    flows_path: Path,
    groups: dict[str, dict],
    cfg: dict,
    colors: dict,
) -> dict[str, dict]:
    """Stacked green usage by dim_s (= sector total × green share), 2030/40/50/60.

    Green share uses the same Tab 1 definitions (green / total) for each year.
    """
    df = read_flows(flows_path)
    df = df[df["Region"].astype(str) == REGION].copy()
    available = set(df["Variable"].astype(str))
    dim_s_map = build_dim_s_map(cfg, available)
    years = [y for y in USAGE_YEARS if y in df.columns]

    # Green shares by year (Tab 1 method).
    share_key = {
        "hydrogen": "green_share_hydrogen",
        "methanol": "green_share_methanol_bio_incl",
        "ammonia": "green_share_ammonia_bio_incl",
    }
    green_share_by_year: dict[str, dict[int, float]] = {
        f: {} for f in USAGE_GROUP_TITLES
    }
    for y in years:
        ind = msg_indicator_values(df, groups, y)
        for fuel, key in share_key.items():
            s = ind.get(key)
            green_share_by_year[fuel][y] = float(s) if s is not None else 0.0

    out: dict[str, dict] = {}
    for fuel, title in USAGE_GROUP_TITLES.items():
        g = groups.get(title)
        if not g:
            out[fuel] = {"layers": [], "years": years, "green_share": {}}
            continue
        vars_: list[str] = []
        for pat in g.get("variables") or []:
            vars_.extend(expand_var_pattern(pat, available))
        vars_ = sorted(set(vars_))
        scale = g.get("scale_factor")
        scale_from = g.get("scale_from_unit")

        sector_year: dict[str, dict[int, float]] = {}
        missing_tag = []
        for v in vars_:
            sector = dim_s_map.get(v)
            if not sector:
                sector = str(v).split("|")[1] if "|" in v else v
                missing_tag.append(v)
            unit = infer_unit(str(v).split("|")[-1])
            row = df[df["Variable"] == v]
            if row.empty:
                continue
            for y in years:
                val = float(row.iloc[0][y]) if pd.notna(row.iloc[0][y]) else 0.0
                if scale is not None:
                    if scale_from is None or unit == scale_from:
                        val *= float(scale)
                # Scale by Tab 1 green share for this year.
                val *= green_share_by_year[fuel].get(y, 0.0)
                sector_year.setdefault(sector, {})
                sector_year[sector][y] = sector_year[sector].get(y, 0.0) + val

        layers = []
        for i, (sector, ymap) in enumerate(sorted(sector_year.items())):
            color = colors.get(sector) or LINE_COLORS[i % len(LINE_COLORS)]
            layers.append(
                {
                    "sector": sector,
                    "color": color,
                    "values": [ymap.get(y, 0.0) for y in years],
                }
            )
        out[fuel] = {
            "title": title,
            "years": years,
            "layers": layers,
            "green_share": {str(y): green_share_by_year[fuel][y] for y in years},
            "missing_tag_n": len(set(missing_tag)),
        }
        shares = ", ".join(
            f"{y}:{green_share_by_year[fuel][y]*100:.1f}%" for y in years
        )
        print(f"  usage {fuel}: {len(layers)} sectors; green share {shares}")
    return out


def load_key_layer_colors() -> dict[str, str]:
    """Commodity/tech colors for Tab 4 (deliverables colors.yaml + ribbon YAML)."""
    out: dict[str, str] = {}
    if KEY_COLORS_YAML.exists():
        with open(KEY_COLORS_YAML, encoding="utf-8") as f:
            raw = yaml.safe_load(f) or {}
        for k, v in raw.items():
            if v is not None:
                out[str(k)] = str(v)
    return out


def var_dim_part(variable: str, dim: str) -> str:
    parts = str(variable).split("|")
    idx = DIM_INDEX.get(dim)
    if idx is None or idx >= len(parts):
        return str(variable)
    return parts[idx]


def stack_key_sector_group(
    df: pd.DataFrame,
    group: dict,
    years: list[int],
) -> dict[str, list[float]]:
    """Aggregate one YAML group to layer -> values[year] (scaled to plot_unit)."""
    available = set(df["Variable"].astype(str))
    patterns = list(group.get("variables") or [])
    vars_: list[str] = []
    for pat in patterns:
        vars_.extend(expand_var_pattern(pat, available))
    vars_ = sorted(set(vars_))
    agg = str(group.get("aggregate_by") or "dim_c")
    scale = group.get("scale_factor")
    scale_from = group.get("scale_from_unit")

    layer_year: dict[str, dict[int, float]] = {}
    for v in vars_:
        layer = var_dim_part(v, agg)
        unit = infer_unit(var_dim_part(v, "dim_l"))
        row = df[df["Variable"] == v]
        if row.empty:
            continue
        for y in years:
            if y not in df.columns and str(y) not in df.columns:
                continue
            ycol = y if y in df.columns else str(y)
            val = float(row.iloc[0][ycol]) if pd.notna(row.iloc[0][ycol]) else 0.0
            if scale is not None:
                if scale_from is None or unit == scale_from:
                    val *= float(scale)
            layer_year.setdefault(layer, {})
            layer_year[layer][y] = layer_year[layer].get(y, 0.0) + val

    return {
        layer: [layer_year[layer].get(y, 0.0) for y in years]
        for layer in sorted(layer_year)
    }


def load_key_sectors(
    pool: list[dict],
    groups: dict[str, dict],
    ribbon_colors: dict[str, str],
    baseline_id: str,
) -> dict:
    """Stacked-area series for Tab 4: baseline + every filterable nz2060 scenario."""
    layer_colors = {**ribbon_colors, **load_key_layer_colors()}
    # Scenarios to load: baseline + filterable
    want: list[dict] = []
    seen: set[str] = set()
    for item in pool:
        sid = item["id"]
        if sid == baseline_id or item.get("filter"):
            if sid not in seen:
                want.append(item)
                seen.add(sid)
    if baseline_id not in seen:
        raise SystemExit(f"Baseline scenario missing for Tab 4: {baseline_id}")

    # Discover shared years from first available file (2020–2100).
    first_path = CHECK_DIR / want[0]["file"]
    df0 = read_flows(first_path)
    years = sorted(
        y
        for y in available_years(df0)
        if 2020 <= y <= 2100
    )
    if not years:
        years = list(range(2020, 2101, 5))

    sector_meta: list[dict] = []
    for spec in KEY_SECTOR_SPECS:
        g = groups.get(spec["yaml_title"])
        if not g:
            raise SystemExit(f"Missing YAML group for Tab 4: {spec['yaml_title']}")
        sector_meta.append(
            {
                "id": spec["id"],
                "title": spec["display"],
                "note": spec.get("note") or "",
                "yaml_title": spec["yaml_title"],
                "unit": str(g.get("plot_unit") or "Value"),
                "years": years,
                "layers": [],  # filled after we know all layers across scenarios
            }
        )

    series: dict[str, dict[str, dict[str, list[float]]]] = {}
    all_layers: dict[str, set[str]] = {s["id"]: set() for s in sector_meta}

    for item in want:
        sid = item["id"]
        path = CHECK_DIR / item["file"]
        print(f"  key-sectors from {path.name} ({item['short']})")
        df = read_flows(path)
        df = df[df["Region"].astype(str) == REGION].copy()
        series[sid] = {}
        for spec, meta in zip(KEY_SECTOR_SPECS, sector_meta):
            g = groups[spec["yaml_title"]]
            stacked = stack_key_sector_group(df, g, years)
            series[sid][spec["id"]] = stacked
            all_layers[spec["id"]].update(stacked.keys())

    # Shared layer order + colors per sector (alphabetical, like the R polish).
    for meta in sector_meta:
        sid = meta["id"]
        layers = sorted(all_layers[sid])
        meta["layers"] = [
            {
                "name": name,
                "color": layer_colors.get(name)
                or LINE_COLORS[i % len(LINE_COLORS)],
            }
            for i, name in enumerate(layers)
        ]
        # Ensure every scenario has every layer (zeros if missing).
        for scen_id in series:
            stacked = series[scen_id].setdefault(sid, {})
            for name in layers:
                if name not in stacked:
                    stacked[name] = [0.0] * len(years)

    # Near-term 2020/2025 on nz panels should match baseline (harmonized history).
    base_series = series.get(baseline_id) or {}
    year_idx = {y: i for i, y in enumerate(years)}
    near = [year_idx[y] for y in (2020, 2025) if y in year_idx]
    if near:
        for scen_id, by_sector in series.items():
            if scen_id == baseline_id:
                continue
            for sector_id, stacked in by_sector.items():
                base_stack = base_series.get(sector_id) or {}
                for layer, vals in stacked.items():
                    bvals = base_stack.get(layer) or [0.0] * len(years)
                    for yi in near:
                        vals[yi] = bvals[yi] if yi < len(bvals) else 0.0

    return {
        "baseline_id": baseline_id,
        "sectors": sector_meta,
        "series": series,
    }


def image_data_uri(path: Path) -> str:
    raw = path.read_bytes()
    b64 = base64.b64encode(raw).decode("ascii")
    suffix = path.suffix.lower().lstrip(".")
    mime = "jpeg" if suffix in {"jpg", "jpeg"} else suffix
    return f"data:image/{mime};base64,{b64}"


def _clean_policy_text(val) -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    text = str(val).strip()
    if text.lower() in {"nan", "none"}:
        return ""
    text = text.replace("_x000D_", "\n").replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _html_with_links(text: str) -> str:
    """Escape text and turn URLs into links that can wrap inside cells."""
    if not text:
        return ""
    parts: list[str] = []
    last = 0
    for m in URL_RE.finditer(text):
        parts.append(html.escape(text[last:m.start()]).replace("\n", "<br/>"))
        raw = m.group(1)
        url = raw.rstrip(".,);]")
        trail = raw[len(url):]
        parts.append(
            f"<a class='pol-link' href='{html.escape(url, quote=True)}' "
            f"target='_blank' rel='noopener noreferrer'>{html.escape(url)}</a>"
        )
        if trail:
            parts.append(html.escape(trail))
        last = m.end()
    parts.append(html.escape(text[last:]).replace("\n", "<br/>"))
    return "".join(parts)


def render_sens_matrix_html() -> str:
    """Compact text diagram of the Diffusion × Cost sensitivity cases."""
    hdr = (
        "<tr><th>Diffusion/Cost</th>"
        + "".join(f"<th>{html.escape(c)}</th>" for c in TAB2_COST_COLS)
        + "</tr>"
    )
    rows = []
    for row in TAB2_GROWTH_ROWS:
        cells = [f"<th scope='row'>{html.escape(row)}</th>"]
        for col in TAB2_COST_COLS:
            cells.append(
                "<td class='sens-td-x'>x</td>"
                if (row, col) in TAB2_SENS_MARKS
                else "<td></td>"
            )
        rows.append("<tr>" + "".join(cells) + "</tr>")
    return (
        "<table class='sens-table'>"
        f"<thead>{hdr}</thead><tbody>{''.join(rows)}</tbody></table>"
    )


def load_policy_table(path: Path) -> dict:
    """Load policy workbook as columns + rows of cleaned strings."""
    if not path.exists():
        raise SystemExit(f"Missing policy workbook: {path}")
    df = pd.read_excel(path)
    df.columns = [str(c).strip() for c in df.columns]
    columns = list(df.columns)
    rows: list[dict[str, str]] = []
    blank_stage_n = 0
    for _, row in df.iterrows():
        cleaned = {c: _clean_policy_text(row[c]) for c in columns}
        if not any(cleaned.values()):
            continue
        stage = cleaned.get("stage", "")
        cleaned["_stage_blank"] = "1" if not stage else "0"
        if not stage:
            blank_stage_n += 1
        rows.append(cleaned)
    print(f"  policy rows: {len(rows)} ({blank_stage_n} with blank stage)")
    return {"columns": columns, "rows": rows, "blank_stage_n": blank_stage_n}


def render_policy_table_html(policy: dict) -> str:
    cols = list(policy.get("columns") or [])
    rows = policy.get("rows") or []
    if not cols:
        return "<p class='panel-note'>No policy rows found.</p>"
    # Prefer notes immediately after source for reading flow.
    if "notes" in cols and "source" in cols:
        cols = [c for c in cols if c != "notes"]
        cols.insert(cols.index("source") + 1, "notes")
    wrap_cols = {
        "description", "source", "technology", "mode", "notes", "parameter",
        "relation", "commodity",
    }
    head = "".join(
        f"<th class='pol-th{' pol-wrap' if c in wrap_cols else ''}'>"
        f"{html.escape(c)}</th>"
        for c in cols
    )
    body = []
    for row in rows:
        tds = []
        for c in cols:
            val = row.get(c, "")
            cls = []
            if c in wrap_cols:
                cls.append("pol-wrap")
            if c == "stage":
                cls.append("pol-stage")
            cls_attr = f" class='{' '.join(cls)}'" if cls else ""
            # Links + line breaks; long URLs wrap inside the cell.
            cell = _html_with_links(val)
            tds.append(f"<td{cls_attr}>{cell}</td>")
        body.append(f"<tr>{''.join(tds)}</tr>")
    return (
        "<div class='policy-wrap'><table class='policy-table'>"
        + f"<thead><tr>{head}</tr></thead>"
        + f"<tbody>{''.join(body)}</tbody></table></div>"
    )


def snapshot_table(
    hist: dict[str, dict[str, float]],
    efc: dict[str, dict[str, float]],
    scenarios: dict[str, dict],
    defaults: dict,
) -> pd.DataFrame:
    msg_id = defaults.get("msg") or ""
    plain_id = defaults.get("msg_plain") or ""
    msg_2025_id = defaults.get("msg_2025") or ""
    s1 = scenarios.get(msg_id, {}).get("short") or msg_id or "s1"
    s2 = scenarios.get(plain_id, {}).get("short") or plain_id or "s2"

    def from_scen(sid: str, year: int, ind: str):
        if sid and sid in scenarios:
            ymap = scenarios[sid]["years"].get(str(year)) or {}
            if ind in ymap:
                return ymap[ind]
        return None

    cols = [
        "Indicators",
        "2020_hist",
        "2020_msg",
        "2025_hist",
        "2025_msg",
        "2040_efc",
        f"2040_msg_{s1}",
        f"2040_msg_{s2}",
        "2060_efc",
        f"2060_msg_{s1}",
        f"2060_msg_{s2}",
    ]
    rows = []
    for ind in INDICATOR_ORDER:
        rows.append(
            {
                "Indicators": ind,
                "2020_hist": hist.get("2020", {}).get(ind),
                "2020_msg": from_scen(msg_2025_id, 2020, ind),
                "2025_hist": hist.get("2025", {}).get(ind),
                "2025_msg": from_scen(msg_2025_id, 2025, ind),
                "2040_efc": efc.get("2040", {}).get(ind),
                f"2040_msg_{s1}": from_scen(msg_id, 2040, ind),
                f"2040_msg_{s2}": from_scen(plain_id, 2040, ind),
                "2060_efc": efc.get("2060", {}).get(ind),
                f"2060_msg_{s1}": from_scen(msg_id, 2060, ind),
                f"2060_msg_{s2}": from_scen(plain_id, 2060, ind),
            }
        )
    return pd.DataFrame(rows, columns=cols)


def render_html(
    payload: dict,
    context: str,
    objective: str,
    figure_uri: str,
    sector_figure_uri: str,
    usage_efc_uris: dict[str, str],
    policy_html: str = "",
) -> str:
    context_esc = html.escape(context)
    objective_esc = html.escape(objective)
    title_esc = html.escape(DASHBOARD_TITLE)
    support_esc = html.escape(TAB1_SUPPORT_LINE)
    table_title_esc = html.escape(TABLE_TITLE)
    tab2_intro_esc = html.escape(TAB2_INTRO)
    sens_matrix_html = render_sens_matrix_html()
    payload_json = json.dumps(payload, ensure_ascii=False)

    # Tab1 body — headers filled by JS from selected short names
    body_rows = []
    for ind in INDICATOR_ORDER:
        label = INDICATOR_LABELS.get(ind, ind.replace("_", " "))
        row_cls = ROW_GROUPS.get(ind, "")
        cells = [
            f"<td class='ind'>{html.escape(label)}</td>",
            "<td class='y2025 y-start col-y2020' data-role='hist' data-year='2020'></td>",
            "<td class='y2025 col-y2020' data-role='msg2020' data-year='2020' data-compare='hist:2020'></td>",
            "<td class='y2025 col-y2025-first' data-role='hist' data-year='2025'></td>",
            "<td class='y2025 y-end' data-role='msg2025' data-year='2025' data-compare='hist:2025'></td>",
            "<td class='y2040 y-start' data-role='efc' data-year='2040'></td>",
            "<td class='y2040 cell-msg' data-role='msg' data-year='2040' data-compare='efc:2040'></td>",
            "<td class='y2040 y-end cell-plain' data-role='plain' data-year='2040' data-compare='efc:2040'></td>",
            "<td class='y2060 y-start' data-role='efc' data-year='2060'></td>",
            "<td class='y2060 cell-msg' data-role='msg' data-year='2060' data-compare='efc:2060'></td>",
            "<td class='y2060 y-end cell-plain' data-role='plain' data-year='2060' data-compare='efc:2060'></td>",
        ]
        body_rows.append(
            f"<tr class='{row_cls}' data-indicator='{html.escape(ind)}'>"
            + "".join(cells)
            + "</tr>"
        )

    # Sources list: show plain green MeOH/NH3 labels (no biomass-included/excluded).
    SOURCE_LABEL_OVERRIDE = {
        "green_methanol_bio_excl": "green methanol",
        "green_methanol_bio_incl": "green methanol",
        "green_methanol": "green methanol",
        "green_ammonia_bio_excl": "green ammonia",
        "green_ammonia_bio_incl": "green ammonia",
        "green_ammonia": "green ammonia",
    }
    source_items = []
    for s in payload.get("sources") or []:
        ind_label = SOURCE_LABEL_OVERRIDE.get(
            s["indicator"],
            INDICATOR_LABELS.get(s["indicator"], s["indicator"].replace("_", " ")),
        )
        source_items.append(
            "<li><span class='src-ind'>"
            + html.escape(ind_label)
            + "</span> — "
            + html.escape(s["text"])
            + "</li>"
        )
    h2_note_html = (
        "<p class='table-footnote'><span class='src-ind'>hydrogen · 2025_msg</span> — "
        + html.escape(H2_MSG2025_NOTE)
        + "</p>"
        "<p class='table-footnote'><span class='src-ind'>methanol</span> — "
        + html.escape(GREEN_FUEL_HIST_SCOPE_NOTE)
        + "</p>"
    )
    sources_html = (
        h2_note_html
        + (
            "<div class='sources'><div class='sources-title'>Historical sources "
            "(2020_hist / 2025_hist)</div>"
            "<ul>"
            + "".join(source_items)
            + "</ul></div>"
            if source_items
            else ""
        )
    )

    # Tab2: sub-tabs per sector; row1 SSP2|SSP1; then 9 Diffusion×Cost placeholders
    tab2_sub_btns = []
    tab2_blocks = []
    for i, sector in enumerate(payload.get("tab2_sectors") or []):
        name = html.escape(sector["name"])
        sub_id = f"tab2-sec-{i}"
        tab2_sub_btns.append(
            f"<button class='subtab-btn{' active' if i == 0 else ''}' "
            f"type='button' data-subtab='{sub_id}' data-subtab-group='tab2'>"
            f"{name}</button>"
        )
        miss = sector.get("missing") or []
        miss_html = (
            "<div class='miss-note'>No inv_cost in baseline file for: "
            + html.escape(", ".join(miss))
            + "</div>"
            if miss
            else ""
        )
        legend_items = []
        for s in sector.get("series") or []:
            legend_items.append(
                "<span class='leg-item'>"
                f"<span class='leg-swatch' style='background:{html.escape(s['color'])}'></span>"
                f"{html.escape(s['tech'])}</span>"
            )
        legend_html = (
            f"<div class='chart-legend'>{''.join(legend_items)}</div>"
            if legend_items
            else ""
        )

        def _panel(plan: str, body: str) -> str:
            return (
                f"<div class='plan-panel'><div class='plan-title'>"
                f"{html.escape(plan)}</div>{body}</div>"
            )

        tab2_by_plan = payload.get("tab2_by_plan") or {}
        filled_tab2 = {
            k
            for k, secs in tab2_by_plan.items()
            if i < len(secs) and (secs[i].get("series") or [])
        }

        def _legend_for_plan(plan: str) -> str:
            secs = tab2_by_plan.get(plan) or []
            if i >= len(secs):
                return legend_html if plan == "SSP2" else ""
            items = []
            for s in secs[i].get("series") or []:
                items.append(
                    "<span class='leg-item'>"
                    f"<span class='leg-swatch' style='background:"
                    f"{html.escape(s['color'])}'></span>"
                    f"{html.escape(s['tech'])}</span>"
                )
            return (
                f"<div class='chart-legend'>{''.join(items)}</div>"
                if items
                else ""
            )

        def _tab2_body(plan: str, with_legend: bool = False) -> str:
            plan_esc = html.escape(plan)
            has_data = plan in filled_tab2
            empty_attr = "" if has_data else " data-empty='1'"
            note = ""
            leg = _legend_for_plan(plan) if (with_legend and has_data) else ""
            # Show a compact legend under each filled sensitivity panel too.
            if has_data and plan != "SSP2" and plan in TAB2_SENS_SLOTS:
                leg = _legend_for_plan(plan)
            return (
                f"<div class='chart-wrap' data-plan='{plan_esc}'{empty_attr} "
                f"data-sector-idx='{i}'>"
                "<canvas class='inv-chart' width='280' height='200'></canvas>"
                "<div class='chart-tip' hidden></div></div>"
                f"{leg}{note}"
            )

        ssp_panels = []
        for plan in TAB2_SSP_SLOTS:
            ssp_panels.append(
                _panel(plan, _tab2_body(plan, with_legend=(plan == "SSP2")))
            )

        # Keep all 9 sensitivity slots; unmatched stay blank (no data fallback).
        sens_panels = [
            _panel(plan, _tab2_body(plan)) for plan in TAB2_SENS_SLOTS
        ]

        # Same 3-col panel width for SSP and sensitivity placeholders.
        ssp_panels.append("<div class='plan-panel plan-panel-spacer' aria-hidden='true'></div>")
        tab2_blocks.append(
            f"<div class='subpanel{' active' if i == 0 else ''}' id='{sub_id}' "
            f"data-subtab-panel='tab2'>"
            f"<div class='sector-block'><h3>{name}</h3>{miss_html}"
            f"<div class='plan-row plan-row-tab2'>{''.join(ssp_panels)}</div>"
            f"<div class='plan-row plan-row-tab2'>{''.join(sens_panels)}</div>"
            f"</div></div>"
        )
    tab2_subtabs_html = (
        "<div class='subtabs' role='tablist'>"
        + "".join(tab2_sub_btns)
        + "</div>"
        if tab2_sub_btns
        else ""
    )

    # Tab3: sub-tabs per fuel; EFC figure; then same panel grid as Tab 2.
    tab3_sub_btns = []
    tab3_blocks = []
    for fi, fuel in enumerate(("hydrogen", "methanol", "ammonia")):
        sub_id = f"tab3-fuel-{fuel}"
        fuel_label = TAB3_FUEL_LABELS.get(fuel, fuel)
        tab3_sub_btns.append(
            f"<button class='subtab-btn{' active' if fi == 0 else ''}' "
            f"type='button' data-subtab='{sub_id}' data-subtab-group='tab3'>"
            f"{html.escape(fuel_label)}</button>"
        )
        efc_uri = usage_efc_uris.get(fuel, "")
        if efc_uri:
            efc_row = (
                f"<div class='usage-efc-row'>"
                f"<img class='usage-efc' src='{efc_uri}' "
                f"alt='EFC {html.escape(fuel)} figure'/>"
                f"</div>"
            )
        else:
            efc_row = (
                "<div class='usage-efc-row'>"
                "<div class='panel-note'>EFC figure missing</div></div>"
            )

        usage_by_scen = payload.get("usage_by_scen") or {}
        filled_usage = {
            k
            for k, u in usage_by_scen.items()
            if (u.get(fuel) or {}).get("layers")
        }

        def _usage_panel(plan: str, show_legend: bool = False) -> str:
            plan_esc = html.escape(plan)
            has_data = plan in filled_usage
            if has_data:
                legend = (
                    "<div class='chart-legend usage-legend' "
                    f"data-usage-legend='{fuel}' data-usage-scen='{plan_esc}'></div>"
                    if show_legend
                    else "<div class='chart-legend usage-legend' "
                    f"data-usage-scen='{plan_esc}'></div>"
                )
                return (
                    f"<div class='plan-panel'><div class='plan-title'>{plan_esc}</div>"
                    f"<div class='chart-wrap usage-wrap' data-usage-fuel='{fuel}' "
                    f"data-usage-scen='{plan_esc}'>"
                    "<canvas class='inv-chart' width='280' height='200'></canvas>"
                    "<div class='chart-tip' hidden></div></div>"
                    f"{legend}</div>"
                )
            return (
                f"<div class='plan-panel'><div class='plan-title'>{plan_esc}</div>"
                f"<div class='chart-wrap' data-empty='1' data-usage-ph='1' "
                f"data-usage-fuel='{fuel}' data-usage-scen='{plan_esc}'>"
                "<canvas class='inv-chart' width='280' height='200'></canvas>"
                "</div></div>"
            )

        primary_panels = [
            _usage_panel(TAB3_PRIMARY_SLOT, show_legend=True),
            "<div class='plan-panel plan-panel-spacer' aria-hidden='true'></div>",
            "<div class='plan-panel plan-panel-spacer' aria-hidden='true'></div>",
        ]
        # Keep all 9 sensitivity slots; unmatched stay blank (no data fallback).
        sens_panels = [_usage_panel(plan) for plan in TAB2_SENS_SLOTS]
        tab3_blocks.append(
            f"<div class='subpanel{' active' if fi == 0 else ''}' id='{sub_id}' "
            f"data-subtab-panel='tab3'>"
            f"<div class='sector-block'>"
            f"{efc_row}"
            f"<div class='plan-row plan-row-tab2'>{''.join(primary_panels)}</div>"
            f"<div class='plan-row plan-row-tab2'>{''.join(sens_panels)}</div>"
            f"</div></div>"
        )
    tab3_subtabs_html = (
        "<div class='subtabs' role='tablist'>"
        + "".join(tab3_sub_btns)
        + "</div>"
    )

    # Tab4: five key sectors, Baseline | selected nz2060 short name
    tab4_blocks = []
    for sector in (payload.get("key_sectors") or {}).get("sectors") or []:
        sid = html.escape(sector["id"])
        title = html.escape(sector["title"])
        note = html.escape(sector.get("note") or "")
        note_html = (
            f"<p class='sector-note'>{note}</p>" if note else ""
        )
        tab4_blocks.append(
            f"<div class='sector-block key-sector-block' data-key-sector='{sid}'>"
            f"<h3>{title}</h3>{note_html}"
            f"<div class='key-row'>"
            f"<div class='plan-panel key-panel'>"
            f"<div class='plan-title' data-key-panel-title='baseline'>Baseline</div>"
            f"<div class='chart-wrap key-wrap' data-key-sector='{sid}' "
            f"data-key-side='baseline'>"
            "<canvas class='inv-chart key-chart' width='480' height='260'></canvas>"
            "<div class='chart-tip' hidden></div></div></div>"
            f"<div class='plan-panel key-panel'>"
            f"<div class='plan-title' data-key-panel-title='nz' "
            f"data-for-sector='{sid}'>Net-zero</div>"
            f"<div class='chart-wrap key-wrap' data-key-sector='{sid}' "
            f"data-key-side='nz'>"
            "<canvas class='inv-chart key-chart' width='480' height='260'></canvas>"
            "<div class='chart-tip' hidden></div></div></div>"
            f"</div>"
            f"<div class='chart-legend' data-key-legend='{sid}'></div>"
            f"</div>"
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>{title_esc}</title>
<style>
  :root {{
    --bg: #f4f4f4; --card: #ffffff; --ink: #1c1c1c; --muted: #5a5a5a;
    --line: #d8d8d8; --line-thin: #e6e6e6; --line-group: #333333;
    --accent: #333333; --accent-soft: #ececec; --tab-idle: #e8e8e8;
    --diff: #fff3b0;
  }}
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    font-family: "IBM Plex Sans", "Segoe UI", Helvetica, Arial, sans-serif;
    color: var(--ink); background: var(--bg); line-height: 1.45;
  }}
  .wrap {{ max-width: 1560px; margin: 0 auto; padding: 28px 20px 48px; }}
  h1 {{ margin: 0 0 20px; font-size: 1.45rem; font-weight: 650; }}
  .meta {{ display: grid; gap: 12px; margin-bottom: 22px; }}
  .card {{
    background: var(--card); border: 1px solid var(--line);
    border-radius: 8px; padding: 14px 16px;
  }}
  .card h2 {{
    margin: 0 0 6px; font-size: 0.85rem; text-transform: uppercase;
    letter-spacing: 0.06em; color: var(--accent);
  }}
  .card p {{ margin: 0; font-size: 0.98rem; }}
  .tabs {{ display: flex; gap: 8px; margin: 8px 0 14px; flex-wrap: wrap; }}
  .tab-btn {{
    border: 1px solid var(--line); background: var(--tab-idle); color: var(--ink);
    padding: 8px 14px; border-radius: 6px; cursor: pointer; font: inherit;
  }}
  .tab-btn.active {{ background: var(--accent); border-color: var(--accent); color: #fff; }}
  .subtabs {{
    display: flex; gap: 6px; margin: 0 0 14px; flex-wrap: wrap;
  }}
  .subtab-btn {{
    border: 1px solid var(--line); background: #fff; color: var(--ink);
    border-radius: 6px; padding: 6px 12px; cursor: pointer; font: inherit;
    font-size: 0.9rem;
  }}
  .subtab-btn.active {{
    background: var(--accent-soft); border-color: var(--accent); font-weight: 650;
  }}
  .panel {{ display: none; }}
  .panel.active {{ display: block; }}
  .subpanel {{ display: none; }}
  .subpanel.active {{ display: block; }}
  .sector-note {{
    margin: -4px 0 12px; color: var(--muted); font-size: 0.9rem;
  }}
  .policy-wrap {{
    overflow-x: auto; background: var(--card);
    border: 1px solid var(--line); border-radius: 6px;
  }}
  .policy-table {{
    border-collapse: collapse; width: max-content; min-width: 100%;
    font-size: 0.72rem; line-height: 1.25;
  }}
  .policy-table th, .policy-table td {{
    border: 1px solid var(--line-thin); padding: 3px 6px;
    vertical-align: top; text-align: left; background: #fff;
  }}
  .policy-table thead th {{
    position: sticky; top: 0; z-index: 1;
    background: #f0f0f0; font-weight: 650; white-space: nowrap;
    font-size: 0.7rem; padding: 4px 6px;
  }}
  .policy-table td.pol-wrap, .policy-table th.pol-wrap {{
    min-width: 120px; max-width: 220px; white-space: normal;
    overflow-wrap: anywhere; word-break: break-word;
  }}
  .policy-table a.pol-link {{
    color: #1565c0; text-decoration: underline;
    overflow-wrap: anywhere; word-break: break-all;
  }}
  .policy-table td.pol-stage {{
    min-width: 72px; white-space: nowrap; font-weight: 600;
  }}
  .sens-table {{
    border-collapse: collapse; margin: 0 0 14px; font-size: 0.86rem;
    background: var(--card);
  }}
  .sens-table th, .sens-table td {{
    border: 1px solid var(--line); padding: 5px 12px; text-align: center;
  }}
  .sens-table th[scope='row'] {{ text-align: left; font-weight: 600; }}
  .sens-table .sens-td-x {{ font-weight: 700; }}
  .support-line {{ margin: 0 0 10px; font-size: 0.98rem; }}
  .efc-figure {{
    display: block; width: 100%; max-width: 520px; height: auto;
    margin: 0 0 18px; border: 1px solid var(--line); background: #fff;
  }}
  .table-title {{ margin: 0 0 10px; font-size: 1.02rem; font-weight: 650; }}
  .filters {{
    display: flex; flex-wrap: wrap; gap: 14px 22px; align-items: end;
    margin: 0 0 14px; padding: 12px 14px; background: var(--card);
    border: 1px solid var(--line); border-radius: 8px;
  }}
  .filter {{ display: flex; flex-direction: column; gap: 4px; min-width: 220px; }}
  .filter label {{
    font-size: 0.78rem; text-transform: uppercase; letter-spacing: 0.05em;
    color: var(--muted);
  }}
  .filter select {{
    font: inherit; padding: 7px 10px; border: 1px solid var(--line);
    border-radius: 6px; background: #fff;
  }}
  table {{
    width: 100%; border-collapse: collapse; background: var(--card);
    border: 1px solid var(--line-group); font-size: 0.9rem;
  }}
  th, td {{
    padding: 8px 9px; border: 0.5px solid var(--line-thin);
    text-align: right; white-space: nowrap;
  }}
  th {{
    background: var(--accent-soft); font-weight: 600;
    white-space: normal; line-height: 1.2; max-width: 4.8rem; vertical-align: bottom;
    font-size: inherit; padding: 6px 5px;
  }}
  th .hdr-main {{ display: block; }}
  th .hdr-short {{
    display: block; font-weight: 600; color: inherit; line-height: 1.2;
  }}
  th.ind, td.ind {{
    text-align: left; font-weight: 600; border-right: 1px solid var(--line);
    max-width: 9.5rem; white-space: normal; line-height: 1.25; font-size: inherit;
  }}
  th.y2025, td.y2025 {{
    max-width: 3.6rem; padding: 6px 4px;
  }}
  /* Sensitivity msg columns need room for growth_x / cost_y headers. */
  th.cell-msg, th.cell-plain,
  td.cell-msg, td.cell-plain {{
    min-width: 7.2rem; max-width: 8.5rem; white-space: normal;
  }}
  th.y-start, td.y-start {{ border-left: 2px solid var(--line-group); }}
  th.y-end, td.y-end {{ border-right: 2px solid var(--line-group); }}
  tr.g-end td {{ border-bottom: 2px solid var(--line-group); }}
  td.diff {{ background: var(--diff); }}
  #ind-table.hide-y2020 .col-y2020 {{ display: none; }}
  #ind-table.hide-y2020 .col-y2025-first {{
    border-left: 2px solid var(--line-group);
  }}
  .filter-check {{
    display: flex; flex-direction: row; align-items: center; gap: 8px;
    min-width: auto; padding-bottom: 8px;
  }}
  .filter-check label {{
    text-transform: none; letter-spacing: 0; font-size: 0.9rem; color: var(--ink);
    font-weight: 500; cursor: pointer;
  }}
  .filter-check input {{ width: 15px; height: 15px; accent-color: var(--accent); }}
  .table-footnote {{
    margin: 12px 0 8px; color: var(--muted); font-size: 0.82rem;
    line-height: 1.35;
  }}
  .sources {{
    margin-top: 8px; padding: 12px 14px; background: var(--card);
    border: 1px solid var(--line); border-radius: 8px; color: var(--muted);
    font-size: 0.86rem;
  }}
  .sources-title {{
    color: var(--ink); font-weight: 600; margin-bottom: 6px;
    font-size: 0.82rem; text-transform: uppercase; letter-spacing: 0.04em;
  }}
  .sources ul {{ margin: 0; padding-left: 18px; }}
  .src-ind {{ color: var(--ink); font-weight: 600; }}
  .sector-block {{
    margin: 0 0 28px; padding: 14px 16px 16px; background: var(--card);
    border: 1px solid var(--line); border-radius: 8px;
  }}
  .sector-block h3 {{ margin: 0 0 10px; font-size: 1.02rem; }}
  .plan-row {{
    display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: 10px;
  }}
  .plan-row-tab2 {{
    grid-template-columns: repeat(3, minmax(0, 1fr));
    margin-bottom: 10px;
  }}
  .plan-panel {{
    min-width: 0; border: 1px solid var(--line-thin); border-radius: 6px;
    padding: 8px; background: #fafafa;
  }}
  .plan-panel-spacer {{
    border: none; background: transparent; padding: 0;
  }}
  .plan-title {{
    font-size: 0.78rem; font-weight: 650; margin: 0 0 6px;
    text-align: center;
  }}
  .chart-wrap {{ position: relative; width: 100%; }}
  .inv-chart {{
    display: block; width: 100%; height: auto; background: #fff;
    border: 1px solid var(--line-thin);
  }}
  .chart-tip {{
    position: absolute; pointer-events: none; background: rgba(28,28,28,0.92);
    color: #fff; padding: 6px 8px; border-radius: 4px; font-size: 0.72rem;
    white-space: nowrap; z-index: 2;
  }}
  .chart-legend {{
    display: flex; flex-wrap: wrap; gap: 4px 8px; margin-top: 6px;
    font-size: 0.68rem; color: var(--muted);
  }}
  .leg-item {{ display: inline-flex; align-items: center; gap: 4px; }}
  .leg-swatch {{ width: 10px; height: 3px; border-radius: 1px; display: inline-block; }}
  .panel-note, .miss-note, .tab2-intro {{
    margin-top: 6px; color: var(--muted); font-size: 0.86rem;
  }}
  .tab2-intro {{ margin: 0 0 16px; font-size: 0.95rem; }}
  .usage-efc-row {{
    margin: 0 0 12px;
  }}
  .usage-efc {{
    display: block; width: 100%; max-width: 280px; max-height: 200px;
    height: auto; object-fit: contain; background: #fff;
    border: 1px solid var(--line-thin);
  }}
  .key-row {{
    display: grid; grid-template-columns: 1fr 1fr; gap: 12px;
  }}
  .key-panel {{ background: #fff; }}
  .key-chart {{ height: auto; min-height: 240px; }}
  @media (max-width: 1100px) {{
    .plan-row {{ grid-template-columns: repeat(3, minmax(0, 1fr)); }}
    .plan-row-tab2 {{ grid-template-columns: repeat(3, minmax(0, 1fr)); }}
    .key-row {{ grid-template-columns: 1fr; }}
  }}
</style>
</head>
<body>
  <div class="wrap">
    <h1>{title_esc}</h1>
    <div class="meta">
      <div class="card"><h2>Context</h2><p>{context_esc}</p></div>
      <div class="card"><h2>Objective</h2><p>{objective_esc}</p></div>
    </div>
    <div class="tabs" role="tablist">
      <button class="tab-btn active" data-tab="tab1" type="button">Indicators</button>
      <button class="tab-btn" data-tab="tab2" type="button">Sector and techs</button>
      <button class="tab-btn" data-tab="tab3" type="button">By usage</button>
      <button class="tab-btn" data-tab="tab4" type="button">Key sectors</button>
      <button class="tab-btn" data-tab="tab5" type="button">Policy</button>
    </div>

    <section id="tab1" class="panel active" role="tabpanel">
      <p class="support-line">{support_esc}</p>
      <img class="efc-figure" src="{figure_uri}" alt="EFC estimate figure"/>
      <div class="filters">
        <div class="filter">
          <label for="sel-msg">Sensitivity scenario 1</label>
          <select id="sel-msg"></select>
        </div>
        <div class="filter">
          <label for="sel-plain">Sensitivity scenario 2</label>
          <select id="sel-plain"></select>
        </div>
        <div class="filter filter-check">
          <input type="checkbox" id="tog-y2020" checked/>
          <label for="tog-y2020">Show 2020 columns</label>
        </div>
      </div>
      <div class="table-title">{table_title_esc}</div>
      <div style="overflow-x:auto">
        <table id="ind-table">
          <thead>
            <tr>
              <th class="ind">Indicators</th>
              <th class="y2025 y-start col-y2020">2020_hist</th>
              <th class="y2025 col-y2020">2020_msg</th>
              <th class="y2025 col-y2025-first">2025_hist</th>
              <th class="y2025 y-end">2025_msg</th>
              <th class="y2040 y-start">2040_efc</th>
              <th class="y2040 cell-msg" id="h-2040-msg">2040_msg</th>
              <th class="y2040 y-end cell-plain" id="h-2040-plain">2040_msg</th>
              <th class="y2060 y-start">2060_efc</th>
              <th class="y2060 cell-msg" id="h-2060-msg">2060_msg</th>
              <th class="y2060 y-end cell-plain" id="h-2060-plain">2060_msg</th>
            </tr>
          </thead>
          <tbody>{"".join(body_rows)}</tbody>
        </table>
      </div>
      {sources_html}
    </section>

    <section id="tab2" class="panel" role="tabpanel">
      <p class="tab2-intro">{tab2_intro_esc}</p>
      {sens_matrix_html}
      {tab2_subtabs_html}
      {"".join(tab2_blocks)}
    </section>

    <section id="tab3" class="panel" role="tabpanel">
      <p class="support-line">{support_esc}</p>
      <img class="efc-figure" src="{sector_figure_uri}" alt="EFC sector figure"/>
      <div class="table-title">{table_title_esc}</div>
      <p class="tab2-intro">{tab2_intro_esc}</p>
      {sens_matrix_html}
      {tab3_subtabs_html}
      {"".join(tab3_blocks)}
    </section>

    <section id="tab4" class="panel" role="tabpanel">
      <div class="filters">
        <div class="filter">
          <label for="sel-key-scen">Net-zero scenario</label>
          <select id="sel-key-scen"></select>
        </div>
      </div>
      {"".join(tab4_blocks)}
    </section>

    <section id="tab5" class="panel" role="tabpanel">
      {policy_html}
    </section>
  </div>
<script id="dashboard-data" type="application/json">{payload_json}</script>
<script>
  (function () {{
    var payload = JSON.parse(document.getElementById('dashboard-data').textContent);
    var selMsg = document.getElementById('sel-msg');
    var selPlain = document.getElementById('sel-plain');
    var DIFF = {DIFF_THRESHOLD};

    function fmtNum(val, indicator) {{
      if (val === null || val === undefined || (typeof val === 'number' && isNaN(val))) return '—';
      if (indicator.indexOf('share') !== -1) return (Number(val) * 100).toFixed(1) + '%';
      return Number(val).toFixed(1) + ' Mt';
    }}
    function fromScenario(sid, year, indicator) {{
      if (!sid || !payload.scenarios[sid]) return null;
      var ymap = payload.scenarios[sid].years[year] || {{}};
      return ymap[indicator] === undefined ? null : ymap[indicator];
    }}
    function shortOf(sid) {{
      if (!sid || !payload.scenarios[sid]) return sid || '';
      return payload.scenarios[sid].short || sid;
    }}
    function lookup(role, year, indicator) {{
      if (role === 'hist') {{
        var h = (payload.hist[year] || {{}})[indicator];
        return h === undefined ? null : h;
      }}
      if (role === 'efc') {{
        var e = (payload.efc[year] || {{}})[indicator];
        return e === undefined ? null : e;
      }}
      if (role === 'msg2020') return fromScenario(payload.defaults.msg_2025 || '', '2020', indicator);
      if (role === 'msg2025') return fromScenario(payload.defaults.msg_2025 || '', '2025', indicator);
      if (role === 'msg') return fromScenario(selMsg.value, year, indicator);
      if (role === 'plain') return fromScenario(selPlain.value, year, indicator);
      return null;
    }}
    function relDiff(a, b) {{
      if (a === null || a === undefined || b === null || b === undefined) return false;
      if (typeof a === 'number' && isNaN(a)) return false;
      if (typeof b === 'number' && isNaN(b)) return false;
      if (b === 0) return a !== 0;
      return Math.abs(a - b) / Math.abs(b) > DIFF;
    }}
    function fillSelect(sel, includeEmpty) {{
      sel.innerHTML = '';
      if (includeEmpty) {{
        var opt0 = document.createElement('option');
        opt0.value = ''; opt0.textContent = '(none)'; sel.appendChild(opt0);
      }}
      Object.keys(payload.scenarios).forEach(function (id) {{
        if (!payload.scenarios[id].filter) return;
        var opt = document.createElement('option');
        opt.value = id;
        opt.textContent = payload.scenarios[id].short || payload.scenarios[id].label || id;
        sel.appendChild(opt);
      }});
    }}
    function hdrHtml(year, shortName) {{
      var s = shortName || '—';
      var shortHtml;
      // growth_mid_cost_hi -> _growth_mid<br>cost_hi (readable two-line short)
      var m = String(s).match(/^(growth_(?:hi|mid|lo))_(cost_(?:hi|mid|lo))$/);
      if (m) {{
        shortHtml = '_' + m[1] + '<br>' + m[2];
      }} else {{
        shortHtml = '_' + String(s).replace(/_/g, '_<wbr>');
      }}
      return '<span class="hdr-main">' + year + '_msg</span>' +
             '<span class="hdr-short">' + shortHtml + '</span>';
    }}
    function updateHeaders() {{
      var s1 = shortOf(selMsg.value) || 's1';
      var s2 = selPlain.value ? (shortOf(selPlain.value) || 's2') : '—';
      document.getElementById('h-2040-msg').innerHTML = hdrHtml('2040', s1);
      document.getElementById('h-2060-msg').innerHTML = hdrHtml('2060', s1);
      document.getElementById('h-2040-plain').innerHTML = hdrHtml('2040', s2);
      document.getElementById('h-2060-plain').innerHTML = hdrHtml('2060', s2);
    }}
    function renderTable() {{
      updateHeaders();
      document.querySelectorAll('#ind-table tbody tr').forEach(function (tr) {{
        var ind = tr.getAttribute('data-indicator');
        tr.querySelectorAll('td[data-role]').forEach(function (td) {{
          var role = td.getAttribute('data-role');
          var year = td.getAttribute('data-year');
          var val = lookup(role, year, ind);
          td.textContent = fmtNum(val, ind);
          td.classList.remove('diff');
          var cmp = td.getAttribute('data-compare');
          if (cmp) {{
            var parts = cmp.split(':');
            var ref = lookup(parts[0], parts[1], ind);
            if (relDiff(val, ref)) td.classList.add('diff');
          }}
        }});
      }});
    }}

    fillSelect(selMsg, false);
    fillSelect(selPlain, true);
    selMsg.value = payload.defaults.msg || '';
    selPlain.value = payload.defaults.msg_plain || '';
    selMsg.addEventListener('change', renderTable);
    selPlain.addEventListener('change', renderTable);
    var togY2020 = document.getElementById('tog-y2020');
    var indTable = document.getElementById('ind-table');
    function applyY2020Toggle() {{
      if (!togY2020 || !indTable) return;
      indTable.classList.toggle('hide-y2020', !togY2020.checked);
    }}
    if (togY2020) {{
      togY2020.addEventListener('change', applyY2020Toggle);
      applyY2020Toggle();
    }}
    renderTable();

    var selKey = document.getElementById('sel-key-scen');
    fillSelect(selKey, false);
    selKey.value = payload.defaults.msg || selKey.value || '';

    // ---- shared axis helpers ----
    function drawAxes(ctx, cssW, cssH, years, ymin, ymax) {{
      var pad = {{ l: 36, r: 8, t: 10, b: 28 }};
      function xPos(i) {{
        return pad.l + (i / Math.max(years.length - 1, 1)) * (cssW - pad.l - pad.r);
      }}
      function yPos(v) {{
        return pad.t + (1 - (v - ymin) / (ymax - ymin || 1)) * (cssH - pad.t - pad.b);
      }}
      ctx.clearRect(0, 0, cssW, cssH);
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, cssW, cssH);
      ctx.strokeStyle = '#ccc'; ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.l, pad.t);
      ctx.lineTo(pad.l, cssH - pad.b);
      ctx.lineTo(cssW - pad.r, cssH - pad.b);
      ctx.stroke();
      ctx.fillStyle = '#666'; ctx.font = '9px sans-serif'; ctx.textAlign = 'center';
      years.forEach(function (y, i) {{
        if (years.length > 8 && i % 2 !== 0) return;
        ctx.fillText(String(y), xPos(i), cssH - pad.b + 12);
      }});
      ctx.textAlign = 'right';
      for (var t = 0; t < 4; t++) {{
        var v = ymin + (ymax - ymin) * t / 3;
        var yy = yPos(v);
        ctx.strokeStyle = '#eee';
        ctx.beginPath(); ctx.moveTo(pad.l, yy); ctx.lineTo(cssW - pad.r, yy); ctx.stroke();
        ctx.fillStyle = '#666'; ctx.fillText(v.toFixed(0), pad.l - 3, yy + 3);
      }}
      return {{ xPos: xPos, yPos: yPos, pad: pad }};
    }}

    function prepCanvas(canvas, cssHOpt) {{
      var ctx = canvas.getContext('2d');
      var dpr = window.devicePixelRatio || 1;
      var cssW = canvas.clientWidth || 280;
      var cssH = cssHOpt || 200;
      canvas.width = Math.floor(cssW * dpr);
      canvas.height = Math.floor(cssH * dpr);
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      return {{ ctx: ctx, cssW: cssW, cssH: cssH }};
    }}

    // ---- Tab 2 inv_cost ----
    function axisYears(sector) {{
      if (sector && sector.series && sector.series.length) return sector.series[0].years;
      return [2020, 2030, 2040, 2050, 2060, 2070, 2080, 2090, 2100];
    }}
    function yRange(sector) {{
      var allVals = [];
      if (sector && sector.series) {{
        sector.series.forEach(function (s) {{
          s.values.forEach(function (v) {{ if (v !== null && v !== undefined) allVals.push(v); }});
        }});
      }}
      if (!allVals.length) return {{ ymin: 0, ymax: 1 }};
      var ymin = Math.min.apply(null, allVals), ymax = Math.max.apply(null, allVals);
      if (ymin === ymax) {{ ymin = ymin === 0 ? 0 : ymin * 0.9; ymax = ymax === 0 ? 1 : ymax * 1.1; }}
      var padY = (ymax - ymin) * 0.08;
      return {{ ymin: ymin - padY, ymax: ymax + padY }};
    }}
    function clearBlank(canvas) {{
      var p = prepCanvas(canvas);
      p.ctx.clearRect(0, 0, p.cssW, p.cssH);
      p.ctx.fillStyle = '#fff';
      p.ctx.fillRect(0, 0, p.cssW, p.cssH);
      return p;
    }}
    function drawSectorChart(wrap, sector) {{
      var canvas = wrap.querySelector('canvas');
      var tip = wrap.querySelector('.chart-tip');
      if (!canvas) return;
      var empty = wrap.getAttribute('data-empty') === '1';
      if (empty || !sector || !sector.series || !sector.series.length) {{
        clearBlank(canvas);
        if (tip) tip.hidden = true;
        return;
      }}
      var p = prepCanvas(canvas);
      var years = axisYears(sector);
      var yr = yRange(sector);
      var geom = drawAxes(p.ctx, p.cssW, p.cssH, years, yr.ymin, yr.ymax);
      sector.series.forEach(function (s) {{
        p.ctx.strokeStyle = s.color; p.ctx.lineWidth = 1.8; p.ctx.beginPath();
        var started = false;
        s.values.forEach(function (v, i) {{
          if (v === null || v === undefined) {{ started = false; return; }}
          var x = geom.xPos(i), y = geom.yPos(v);
          if (!started) {{ p.ctx.moveTo(x, y); started = true; }} else p.ctx.lineTo(x, y);
        }});
        p.ctx.stroke();
      }});
      if (!tip) return;
      canvas.onmousemove = function (ev) {{
        var rect = canvas.getBoundingClientRect();
        var mx = (ev.clientX - rect.left) * (p.cssW / rect.width);
        var my = (ev.clientY - rect.top) * (p.cssH / rect.height);
        var best = null, bestDist = 8;
        sector.series.forEach(function (s) {{
          s.values.forEach(function (v, i) {{
            if (v === null || v === undefined) return;
            var dx = geom.xPos(i) - mx, dy = geom.yPos(v) - my;
            var d = Math.sqrt(dx * dx + dy * dy);
            if (d < bestDist) {{
              bestDist = d;
              best = {{ tech: s.tech, year: years[i], level: v, x: geom.xPos(i), y: geom.yPos(v) }};
            }}
          }});
        }});
        if (!best) {{ tip.hidden = true; return; }}
        tip.hidden = false;
        tip.textContent = best.tech + ' · ' + best.year + ' · level ' + best.level.toFixed(1);
        tip.style.left = Math.min(best.x + 8, p.cssW - 140) + 'px';
        tip.style.top = Math.max(best.y - 24, 2) + 'px';
      }};
      canvas.onmouseleave = function () {{ tip.hidden = true; }};
    }}

    // ---- Tab 3 stacked usage (tight bars; leave room for y-axis) ----
    function drawUsageChart(wrap, fuel) {{
      var canvas = wrap.querySelector('canvas');
      var tip = wrap.querySelector('.chart-tip');
      if (!canvas) return;
      var scen = wrap.getAttribute('data-usage-scen') || 'oct';
      var usageMap = payload.usage_by_scen || {{}};
      var data = null;
      if (Object.prototype.hasOwnProperty.call(usageMap, scen)) {{
        data = (usageMap[scen] || {{}})[fuel];
      }} else if (scen === 'oct') {{
        data = (payload.usage || {{}})[fuel];
      }}
      if (!data || !(data.layers || []).length) {{
        clearBlank(canvas);
        if (tip) tip.hidden = true;
        return;
      }}
      var p = prepCanvas(canvas);
      var ctx = p.ctx, cssW = p.cssW, cssH = p.cssH;
      // Extra left pad so year labels / first bar do not cover the y-axis.
      var pad = {{ l: 50, r: 8, t: 10, b: 26 }};
      var years = (data && data.years && data.years.length)
        ? data.years : [2030, 2040, 2050, 2060];
      var n = years.length;
      var plotW = cssW - pad.l - pad.r;
      // Tight gaps; bars fill most of the plot width (no large side margins).
      var gap = 3;
      var side = 4;
      var barW = Math.max(8, (plotW - 2 * side - gap * (n - 1)) / n);
      var startX = pad.l + side;

      function xPos(i) {{ return startX + i * (barW + gap) + barW / 2; }}
      function yPos(v, ymin, ymax) {{
        return pad.t + (1 - (v - ymin) / (ymax - ymin || 1)) * (cssH - pad.t - pad.b);
      }}

      var layers = (data && data.layers) ? data.layers : [];
      var totals = years.map(function (_, yi) {{
        return layers.reduce(function (s, L) {{ return s + (L.values[yi] || 0); }}, 0);
      }});
      var ymax = Math.max.apply(null, totals.concat([1])) * 1.08;
      var ymin = 0;

      ctx.clearRect(0, 0, cssW, cssH);
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, cssW, cssH);
      ctx.strokeStyle = '#ccc'; ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.l, pad.t);
      ctx.lineTo(pad.l, cssH - pad.b);
      ctx.lineTo(cssW - pad.r, cssH - pad.b);
      ctx.stroke();
      ctx.fillStyle = '#666'; ctx.font = '9px sans-serif';
      ctx.textAlign = 'center';
      years.forEach(function (y, i) {{
        ctx.fillText(String(y), xPos(i), cssH - pad.b + 12);
      }});
      ctx.textAlign = 'right';
      for (var t = 0; t < 4; t++) {{
        var v = ymin + (ymax - ymin) * t / 3;
        var yy = yPos(v, ymin, ymax);
        ctx.strokeStyle = '#eee';
        ctx.beginPath(); ctx.moveTo(pad.l, yy); ctx.lineTo(cssW - pad.r, yy); ctx.stroke();
        ctx.fillStyle = '#666';
        ctx.fillText(v.toFixed(0), pad.l - 4, yy + 3);
      }}

      years.forEach(function (y, yi) {{
        var y0 = 0;
        layers.forEach(function (L) {{
          var val = L.values[yi] || 0;
          if (val <= 0) return;
          var x = xPos(yi) - barW / 2;
          var yTop = yPos(y0 + val, ymin, ymax);
          var yBot = yPos(y0, ymin, ymax);
          ctx.fillStyle = L.color;
          ctx.fillRect(x, yTop, barW, Math.max(1, yBot - yTop));
          y0 += val;
        }});
      }});

      var legendSel = '.usage-legend[data-usage-scen="' + scen + '"]';
      if (wrap.parentElement) {{
        var local = wrap.parentElement.querySelector(legendSel);
        if (local) {{
          local.innerHTML = layers.map(function (L) {{
            return '<span class="leg-item"><span class="leg-swatch" style="background:' +
              L.color + ';height:8px;width:8px"></span>' + L.sector + '</span>';
          }}).join('');
        }}
      }}

      if (!tip) return;
      canvas.onmousemove = function (ev) {{
        var rect = canvas.getBoundingClientRect();
        var mx = (ev.clientX - rect.left) * (cssW / rect.width);
        var bestYi = 0, bestD = 1e9;
        years.forEach(function (_, yi) {{
          var d = Math.abs(xPos(yi) - mx);
          if (d < bestD) {{ bestD = d; bestYi = yi; }}
        }});
        if (bestD > barW) {{ tip.hidden = true; return; }}
        var parts = [String(years[bestYi])];
        layers.forEach(function (L) {{
          var val = L.values[bestYi] || 0;
          if (val > 1e-9) parts.push(L.sector + ' ' + val.toFixed(1));
        }});
        tip.hidden = false;
        tip.textContent = parts.join(' · ');
        tip.style.left = Math.min(xPos(bestYi) + 8, cssW - 160) + 'px';
        tip.style.top = '8px';
      }};
      canvas.onmouseleave = function () {{ tip.hidden = true; }};
    }}

    // ---- Tab 4 stacked areas (Baseline | selected short name) ----
    function keySectorMeta(sectorId) {{
      var ks = payload.key_sectors || {{}};
      var list = ks.sectors || [];
      for (var i = 0; i < list.length; i++) {{
        if (list[i].id === sectorId) return list[i];
      }}
      return null;
    }}
    function keyStackTotals(stacked, layers, years) {{
      var totals = years.map(function () {{ return 0; }});
      layers.forEach(function (L) {{
        var vals = (stacked && stacked[L.name]) || [];
        years.forEach(function (_, yi) {{
          totals[yi] += Number(vals[yi] || 0);
        }});
      }});
      return totals;
    }}
    function drawKeyArea(wrap, sectorId, side, ymax) {{
      var canvas = wrap.querySelector('canvas');
      var tip = wrap.querySelector('.chart-tip');
      if (!canvas) return;
      var meta = keySectorMeta(sectorId);
      if (!meta) return;
      var ks = payload.key_sectors || {{}};
      var sid = side === 'baseline'
        ? (ks.baseline_id || '')
        : (selKey.value || '');
      var stacked = ((ks.series || {{}})[sid] || {{}})[sectorId] || {{}};
      var years = meta.years || [];
      var layers = meta.layers || [];
      var unit = meta.unit || '';
      var p = prepCanvas(canvas, 260);
      var pad = {{ l: 48, r: 10, t: 12, b: 28 }};
      var ctx = p.ctx, cssW = p.cssW, cssH = p.cssH;
      var plotW = cssW - pad.l - pad.r;
      var plotH = cssH - pad.t - pad.b;
      function xPos(i) {{
        return pad.l + (i / Math.max(years.length - 1, 1)) * plotW;
      }}
      function yPos(v) {{
        return pad.t + (1 - v / (ymax || 1)) * plotH;
      }}
      ctx.clearRect(0, 0, cssW, cssH);
      ctx.fillStyle = '#fff';
      ctx.fillRect(0, 0, cssW, cssH);
      // grid + axes
      ctx.strokeStyle = '#ccc'; ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.l, pad.t);
      ctx.lineTo(pad.l, cssH - pad.b);
      ctx.lineTo(cssW - pad.r, cssH - pad.b);
      ctx.stroke();
      ctx.fillStyle = '#666'; ctx.font = '9px sans-serif';
      ctx.textAlign = 'center';
      years.forEach(function (y, i) {{
        if (years.length > 10 && i % 2 !== 0) return;
        ctx.fillText(String(y), xPos(i), cssH - pad.b + 12);
      }});
      ctx.textAlign = 'right';
      for (var t = 0; t < 4; t++) {{
        var v = ymax * t / 3;
        var yy = yPos(v);
        ctx.strokeStyle = '#eee';
        ctx.beginPath(); ctx.moveTo(pad.l, yy); ctx.lineTo(cssW - pad.r, yy); ctx.stroke();
        ctx.fillStyle = '#666';
        ctx.fillText(v >= 10 ? v.toFixed(0) : v.toFixed(1), pad.l - 4, yy + 3);
      }}
      if (unit) {{
        ctx.save();
        ctx.translate(11, pad.t + plotH / 2);
        ctx.rotate(-Math.PI / 2);
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillStyle = '#555';
        ctx.font = '10px sans-serif';
        ctx.fillText(unit, 0, 0);
        ctx.restore();
      }}
      // cumulative bottoms/tops per year for area stack
      var cum = years.map(function () {{ return 0; }});
      layers.forEach(function (L) {{
        var vals = stacked[L.name] || [];
        var top = years.map(function (_, yi) {{
          return cum[yi] + Number(vals[yi] || 0);
        }});
        ctx.beginPath();
        years.forEach(function (_, yi) {{
          var x = xPos(yi), y = yPos(top[yi]);
          if (yi === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        }});
        for (var yi = years.length - 1; yi >= 0; yi--) {{
          ctx.lineTo(xPos(yi), yPos(cum[yi]));
        }}
        ctx.closePath();
        ctx.fillStyle = L.color;
        ctx.globalAlpha = 0.92;
        ctx.fill();
        ctx.globalAlpha = 1;
        cum = top;
      }});
      if (!tip) return;
      canvas.onmousemove = function (ev) {{
        var rect = canvas.getBoundingClientRect();
        var mx = (ev.clientX - rect.left) * (cssW / rect.width);
        var bestYi = 0, bestD = 1e9;
        years.forEach(function (_, yi) {{
          var d = Math.abs(xPos(yi) - mx);
          if (d < bestD) {{ bestD = d; bestYi = yi; }}
        }});
        if (bestD > plotW / Math.max(years.length, 1)) {{ tip.hidden = true; return; }}
        var parts = [String(years[bestYi])];
        var total = 0;
        layers.forEach(function (L) {{
          var val = Number((stacked[L.name] || [])[bestYi] || 0);
          if (val > 1e-9) {{
            parts.push(L.name + ' ' + val.toFixed(2));
            total += val;
          }}
        }});
        parts.push('Σ ' + total.toFixed(2));
        tip.hidden = false;
        tip.textContent = parts.join(' · ');
        tip.style.left = Math.min(xPos(bestYi) + 8, cssW - 180) + 'px';
        tip.style.top = '8px';
      }};
      canvas.onmouseleave = function () {{ tip.hidden = true; }};
    }}
    function drawKeySectors() {{
      var ks = payload.key_sectors || {{}};
      var nzId = selKey.value || '';
      var short = shortOf(nzId) || nzId || '—';
      document.querySelectorAll('[data-key-panel-title="nz"]').forEach(function (el) {{
        el.textContent = 'Net-zero_' + short;
      }});
      (ks.sectors || []).forEach(function (meta) {{
        var sid = meta.id;
        var years = meta.years || [];
        var layers = meta.layers || [];
        var baseStack = ((ks.series || {{}})[ks.baseline_id] || {{}})[sid] || {{}};
        var nzStack = ((ks.series || {{}})[nzId] || {{}})[sid] || {{}};
        var totals = keyStackTotals(baseStack, layers, years)
          .concat(keyStackTotals(nzStack, layers, years));
        var ymax = Math.max.apply(null, totals.concat([0])) * 1.08;
        if (!isFinite(ymax) || ymax <= 0) ymax = 1;
        document.querySelectorAll(
          '.key-wrap[data-key-sector="' + sid + '"]'
        ).forEach(function (wrap) {{
          drawKeyArea(wrap, sid, wrap.getAttribute('data-key-side'), ymax);
        }});
        var legend = document.querySelector('[data-key-legend="' + sid + '"]');
        if (legend) {{
          legend.innerHTML = layers.map(function (L) {{
            return '<span class="leg-item"><span class="leg-swatch" style="background:' +
              L.color + ';height:8px;width:8px"></span>' + L.name + '</span>';
          }}).join('');
        }}
      }});
    }}
    selKey.addEventListener('change', drawKeySectors);

    function drawAllCharts() {{
      document.querySelectorAll('.chart-wrap[data-sector-idx]').forEach(function (wrap) {{
        var idx = Number(wrap.getAttribute('data-sector-idx'));
        var plan = wrap.getAttribute('data-plan') || 'SSP2';
        var byPlan = payload.tab2_by_plan || {{}};
        // Only use a plan's own data — never fall back to SSP2 for empty slots.
        var secs = Object.prototype.hasOwnProperty.call(byPlan, plan)
          ? byPlan[plan]
          : (plan === 'SSP2' ? (payload.tab2_sectors || []) : null);
        var sector = (secs && secs[idx]) || {{ series: [] }};
        if (sector.series && sector.series.length) {{
          wrap.removeAttribute('data-empty');
        }} else {{
          wrap.setAttribute('data-empty', '1');
        }}
        drawSectorChart(wrap, sector);
      }});
      document.querySelectorAll('.chart-wrap[data-usage-fuel]').forEach(function (wrap) {{
        var fuel = wrap.getAttribute('data-usage-fuel');
        var scen = wrap.getAttribute('data-usage-scen') || 'oct';
        var usageMap = payload.usage_by_scen || {{}};
        var u = null;
        if (Object.prototype.hasOwnProperty.call(usageMap, scen)) {{
          u = (usageMap[scen] || {{}})[fuel];
        }} else if (scen === 'oct') {{
          u = (payload.usage || {{}})[fuel];
        }}
        if (!u || !(u.layers || []).length) {{
          wrap.setAttribute('data-usage-ph', '1');
          wrap.setAttribute('data-empty', '1');
          clearBlank(wrap.querySelector('canvas'));
          return;
        }}
        wrap.removeAttribute('data-usage-ph');
        wrap.removeAttribute('data-empty');
        drawUsageChart(wrap, fuel);
      }});
      if (document.getElementById('tab4').classList.contains('active')) {{
        drawKeySectors();
      }}
    }}

    var buttons = document.querySelectorAll('.tab-btn');
    var panels = document.querySelectorAll('.panel');
    buttons.forEach(function (btn) {{
      btn.addEventListener('click', function () {{
        var id = btn.getAttribute('data-tab');
        buttons.forEach(function (b) {{ b.classList.toggle('active', b === btn); }});
        panels.forEach(function (p) {{ p.classList.toggle('active', p.id === id); }});
        if (id === 'tab2' || id === 'tab3' || id === 'tab4') setTimeout(drawAllCharts, 0);
      }});
    }});

    document.querySelectorAll('.subtab-btn').forEach(function (btn) {{
      btn.addEventListener('click', function () {{
        var group = btn.getAttribute('data-subtab-group');
        var id = btn.getAttribute('data-subtab');
        document.querySelectorAll(
          '.subtab-btn[data-subtab-group="' + group + '"]'
        ).forEach(function (b) {{
          b.classList.toggle('active', b === btn);
        }});
        document.querySelectorAll(
          '.subpanel[data-subtab-panel="' + group + '"]'
        ).forEach(function (p) {{
          p.classList.toggle('active', p.id === id);
        }});
        setTimeout(drawAllCharts, 0);
      }});
    }});

    window.addEventListener('resize', function () {{
      var t2 = document.getElementById('tab2').classList.contains('active');
      var t3 = document.getElementById('tab3').classList.contains('active');
      var t4 = document.getElementById('tab4').classList.contains('active');
      if (t2 || t3 || t4) drawAllCharts();
    }});
  }})();
</script>
</body>
</html>
"""


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    cfg = load_yaml_full(YAML_PATH)
    groups = load_yaml_groups(cfg)
    colors = {k: str(v) for k, v in (cfg.get("colors") or {}).items()}
    for title in (
        H2_INDICATOR_TITLE,
        H2_GREEN_SCALE_TITLE,
        MEOH_TITLE,
        MEOH_GREEN_SCALE_TITLE,
        NH3_TITLE,
        *USAGE_GROUP_TITLES.values(),
    ):
        if title not in groups:
            raise SystemExit(f"Missing YAML group: {title}")

    hist_path = DATA_DIR / HIST_XLSX
    context, _ = load_context_objective(hist_path)
    objective = OBJECTIVE_TEXT
    hist, sources = load_hist_and_sources(hist_path)
    efc = load_efc_guesses(DATA_DIR / EFC_GUESSED_CSV)
    figure_uri = image_data_uri(DATA_DIR / EFC_FIGURE)
    sector_fig_path = DATA_DIR / EFC_SECTOR_FIGURE
    if not sector_fig_path.exists():
        raise SystemExit(f"Missing sector figure: {sector_fig_path}")
    sector_figure_uri = image_data_uri(sector_fig_path)
    usage_efc_uris = {}
    for fuel, fname in USAGE_EFC_IMAGES.items():
        p = DATA_DIR / fname
        if p.exists():
            usage_efc_uris[fuel] = image_data_uri(p)

    pool, defaults_raw = load_scenario_pool(DATA_DIR / SCENARIO_POOL_YAML, CHECK_DIR)
    print("Computing scenario cut-offs:")
    scenarios = compute_scenario_cutoffs(pool, groups)

    # Resolve defaults: allow short names or ids
    def resolve(name: str) -> str:
        if not name:
            return ""
        if name in scenarios:
            return name
        for sid, meta in scenarios.items():
            if meta.get("short") == name or meta.get("label") == name:
                return sid
        raise SystemExit(f"Unknown scenario default: {name}")

    defaults = {
        "msg": resolve(defaults_raw.get("msg") or ""),
        "msg_plain": resolve(defaults_raw.get("msg_plain") or "")
        if defaults_raw.get("msg_plain")
        else "",
        "msg_2025": resolve(defaults_raw.get("msg_2025") or ""),
    }

    tab2_sectors_def = [
        s
        for s in load_tab2_sectors(hist_path)
        if str(s.get("name", "")).strip().lower() not in {"road", "indus use"}
    ]

    def _tab2_order_key(sector: dict) -> tuple:
        name = str(sector.get("name", "")).strip().lower()
        try:
            return (0, TAB2_SECTOR_PRIORITY.index(name))
        except ValueError:
            return (1, name)

    tab2_sectors_def = sorted(tab2_sectors_def, key=_tab2_order_key)
    baseline_item = next(
        (s for s in pool if s["id"] == defaults["msg_2025"] or "baseline" in s["id"]),
        pool[0],
    )
    baseline_path = CHECK_DIR / baseline_item["file"]
    print(f"Loading SSP2 inv_cost from {baseline_path.name}")
    tab2_sectors = load_inv_cost_by_sector(baseline_path, tab2_sectors_def)
    tab2_by_plan: dict[str, list] = {"SSP2": tab2_sectors}
    ssp1_item = next((s for s in pool if s.get("short") == TAB2_SSP1_SHORT), None)
    ssp1_path = CHECK_DIR / ssp1_item["file"] if ssp1_item else None
    if ssp1_path is not None and ssp1_path.exists():
        print(f"Loading SSP1 inv_cost from {ssp1_path.name}")
        tab2_by_plan["SSP1"] = load_inv_cost_by_sector(ssp1_path, tab2_sectors_def)
    else:
        print(
            "  SSP1 slot stays empty: no "
            f"*nz2060_sf_{TAB2_SSP1_SHORT}_generic_flows.xlsx"
        )

    # Tab3 usage stacks from oct run (+ growth×cost sensitivity files when present)
    oct_item = next(
        (s for s in pool if s.get("short") == "oct" or s["id"] == "oct"),
        None,
    )
    if oct_item is None:
        raise SystemExit("oct scenario missing from scenario_pool.yaml")
    print(f"Loading usage stacks from {oct_item['file']}")
    usage = load_usage_by_sector(
        CHECK_DIR / oct_item["file"], groups, cfg, colors
    )
    usage_by_scen: dict[str, dict] = {TAB3_PRIMARY_SLOT: usage}

    short_to_item = {
        str(s.get("short") or s["id"]): s for s in pool if s.get("filter")
    }
    for slot in TAB2_SENS_SLOTS:
        item = short_to_item.get(slot)
        if not item:
            continue
        path = CHECK_DIR / item["file"]
        if not path.exists():
            print(f"  skip missing sensitivity file: {path.name}")
            continue
        print(f"Loading Tab2/3 sensitivity {slot} from {path.name}")
        tab2_by_plan[slot] = load_inv_cost_by_sector(path, tab2_sectors_def)
        usage_by_scen[slot] = load_usage_by_sector(path, groups, cfg, colors)

    print("Loading Tab 4 key-sector stacks:")
    key_sectors = load_key_sectors(
        pool, groups, colors, defaults["msg_2025"]
    )

    print("Loading Tab 5 policy table:")
    policy = load_policy_table(DATA_DIR / POLICY_XLSX)
    policy_html = render_policy_table_html(policy)

    payload = {
        "indicators": INDICATOR_ORDER,
        "labels": INDICATOR_LABELS,
        "hist": hist,
        "efc": efc,
        "scenarios": scenarios,
        "defaults": defaults,
        "sources": sources,
        "diff_threshold": DIFF_THRESHOLD,
        "tab2_sectors": tab2_sectors,
        "tab2_by_plan": tab2_by_plan,
        "usage": usage,
        "usage_by_scen": usage_by_scen,
        "key_sectors": key_sectors,
        "policy": policy,
    }

    table = snapshot_table(hist, efc, scenarios, defaults)
    csv_path = OUTPUT_DIR / "tab1_comparison.csv"
    table.to_csv(csv_path, index=False)

    html_path = OUTPUT_DIR / "efc_dashboard.html"
    html_path.write_text(
        render_html(
            payload,
            context,
            objective,
            figure_uri,
            sector_figure_uri,
            usage_efc_uris,
            policy_html=policy_html,
        ),
        encoding="utf-8",
    )

    print(f"Wrote {csv_path}")
    print(f"Wrote {html_path}")
    for s in tab2_sectors:
        print(
            f"  tab2 {s['name']}: {len(s['series'])} series, "
            f"missing={s['missing']}"
        )
    for s in key_sectors["sectors"]:
        print(
            f"  tab4 {s['id']}: {len(s['layers'])} layers, "
            f"unit={s['unit']}, years={len(s['years'])}"
        )
    print(table.to_string(index=False))


if __name__ == "__main__":
    main()
