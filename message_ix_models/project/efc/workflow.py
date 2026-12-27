# The workflow mainly contains the steps to build EFC scenarios,
# as well as the steps to apply climate target settings. See efc-workflow.svg.
# Example cli command:
# mix-models efc run --from="base" "baseline_sf reported" --dry-run
# mix-models efc run --cost hi "baseline_sf reported"

import logging
from collections.abc import Iterable
from pathlib import Path

import message_ix  # type: ignore
import numpy as np
import pandas as pd
import yaml

from message_ix_models import Context
from message_ix_models.model.hydrogen.data_hydrogen import add_hydrogen_techs
from message_ix_models.model.hydrogen.yoga_modes import apply_meth_h2_mode_parity
from message_ix_models.project.efc import lock_agg_ref_from_act
from message_ix_models.project.efc.efc_tech import build as build_efc_tech
from message_ix_models.tools.policy import add_anchor
from message_ix_models.util import package_data_path
from message_ix_models.workflow import Workflow

# Hyway electrolyser techs that take over h2_elec's role as
# methanol_synthesis_addon parents after the hydrogen build removes h2_elec.
# h2_pyro_elec and h2_ct are excluded — pyro is a separate turquoise framing;
# h2_ct consumes H2.
METHANOL_ADDON_PARENTS = ["h2_elec_alk", "h2_elec_pem", "h2_elec_soe"]
METH_H2_CO2_RELATIONS = ("CO2_Emission", "CO2_Emission_Global_Total")
METH_H2_CO2_COEFFICIENT = 0.549

# CPOL anchor policies to try first.
# SF_POLICY_IDS = [
#     # ammonia
#     "10e-CHN-ENE-MOD-25_02",
#     "10e-CHN-ENE-MOD-30_01",
#     "10e-CHN-ENE-MOD-30_04",
#     "10e-CHN-ENE-MOD-30_05",
#     # methanol
#     "10f-CHN-ENE-MOD-25_02",
#     "10f-CHN-ENE-MOD-30_01",
#     "10f-CHN-ENE-MOD-30_03",
#     # "10f-CHN-ENE-MOD-30_04",
#     "10f-CHN-ENE-MOD-30_05",
#     "10f-CHN-ENE-MOD-30_06",
#     # hydrogen
#     "10d-CHN-ENE-MOD-30_01",
# ]
# SF_ACC_POLICY_IDS = [
#     # ammonia
#     "10e-CHN-ENE-MOD-25_02",
#     "10e-CHN-ENE-MOD-30_03",  # accelerated
#     "10e-CHN-ENE-MOD-30_04",
#     "10e-CHN-ENE-MOD-30_05",
#     # methanol
#     "10f-CHN-ENE-MOD-25_02",
#     "10f-CHN-ENE-MOD-30_02",  # accelerated
#     "10f-CHN-ENE-MOD-30_03",
#     # "10f-CHN-ENE-MOD-30_04",
#     "10f-CHN-ENE-MOD-30_05",
#     "10f-CHN-ENE-MOD-30_06",
#     # hydrogen
#     # "10d-CHN-ENE-MOD-30_02",  # accelerated
#     "10d-CHN-ENE-MOD-30_01",
# ]
log = logging.getLogger(__name__)

# EFC ixmp platform and model name
# Can rename for your local ixmp platform.
EFC_PLATFORM_NAME = "message-jdbc-pg"
EFC_MODEL_NAME = "MESSAGEix-GLOBIOM-GAINS 2.1-MT-R12 EFC"


def configure_context(context: Context) -> None:
    """Configure *context* for every EFC workflow and reporting entry point."""
    context.ssp = "SSP2"
    context.model.regions = "R12"
    context.platform_info.setdefault("name", EFC_PLATFORM_NAME)

    from message_ix_models.model.bmt.config import apply_bmt_config

    apply_bmt_config(context)


# Donor scenario for 1p5c ``bound_emission`` / ``tax_emission`` policy data.
_1P5C_SOURCE_MODEL = "MESSAGEix-GLOBIOM-GAINS 2.1-BMT-R12 NGFS C2"
_1P5C_SOURCE_SCENARIO = "o_1p5c_locdr_t3"
_EMISSION_CONSTRAINT_PARAMETERS = ("bound_emission", "tax_emission")

# Functions for individual workflow steps


def _write_report_xlsx(scenario: message_ix.Scenario) -> None:
    """Write IAMC Excel from the scenario's full timeseries.

    Legacy reporting (step 3) writes ``reporting_output/{model}_{scenario}.xlsx``
    before genno sectoral reporting runs. Re-export here so in|/out| sectoral
    variables (hydrogen, power, chemicals) are included in the local file.
    """
    from message_ix_models.report.legacy import pp_utils
    from message_ix_models.util.compat.message_data.utilities import (
        retrieve_region_mapping,
    )

    _, reg_ts = retrieve_region_mapping(
        scenario, scenario.platform, include_region_id=False
    )

    df = scenario.timeseries(iamc=True)
    df = df.rename(
        columns={
            "model": "Model",
            "scenario": "Scenario",
            "region": "Region",
            "variable": "Variable",
            "unit": "Unit",
        }
    )
    df["Model"] = scenario.model
    df["Scenario"] = scenario.scenario
    df["Region"] = df["Region"].map(reg_ts)

    if "subannual" in df.columns:
        df = df.drop(columns=["subannual"])

    out_dir = package_data_path("report", "legacy", "reporting_output")
    out_dir.mkdir(parents=True, exist_ok=True)
    pp_utils.model_nm = scenario.model  # type: ignore[assignment]
    pp_utils.scen_nm = scenario.scenario  # type: ignore[assignment]
    pp_utils.write_xlsx(df, out_dir)
    log.info(
        "Wrote post-sectoral IAMC Excel to %s",
        out_dir / f"{scenario.model}_{scenario.scenario}.xlsx",
    )


def _run_transport_report(
    context: Context, scenario: message_ix.Scenario
) -> message_ix.Scenario:
    """Run MESSAGEix-Transport reporting on the scenario."""
    from message_ix_models.model.transport.key import report as k_report
    from message_ix_models.model.transport.report import callback as transport_callback
    from message_ix_models.report import prepare_reporter

    if transport_callback not in context.report.callback:
        context.report.register(transport_callback)
    rep, _ = prepare_reporter(context, scenario=scenario)
    rep.get(k_report.all)
    return scenario


def report(context: Context, scenario: message_ix.Scenario) -> message_ix.Scenario:
    """Report the scenario.

    Runs transport, materials, hydrogen, and legacy reporting.
    """
    # EFC legacy IAMC tables
    from message_data.tools.post_processing import iamc_report_hackathon  # type: ignore

    from message_ix_models.model.material.report.run_reporting import (
        run as _materials_report,
    )

    report_config_check = scenario.par(
        "demand", filters={"commodity": "transport pax UREAM"}
    )
    run_config = (
        "materials_daccs_mt_run_config.yaml"
        if report_config_check is not None and len(report_config_check) > 0
        else "materials_daccs_run_config.yaml"
    )
    log.info("Legacy report will use run_config=%s", run_config)

    def _legacy_report(scen):
        iamc_report_hackathon.report(
            mp=scen.platform,
            scen=scen,
            merge_hist=True,
            run_config=run_config,
        )

    # Transport output is required whenever the scenario contains transport
    # demand. Propagate failures: continuing would publish a partial workbook.
    if report_config_check is not None and len(report_config_check) > 0:
        _run_transport_report(context, scenario)
    else:
        log.info("Transport reporting skipped (no transport pax demand).")

    # message_data/tools/post_processing/iamc_report_hackathon.py#L320-L342
    # legacy report merges scenario ts into each table by root
    # (3 main tables: Final Energy, Emissions, Energy Service)
    # TODO: so one needs to make sure that the transport report is mergable to
    # legacy report, which is basically already covered in the transport
    # test_report.py and transport parts in the 3 main tables of legacy report
    # are deactivated so that no double counting happens. In the next report PR,
    # ideally the B and T reporting can be handled in a way similar to
    # message_data/blob/navigate5.3/.../navigate/report.py#L290-L298

    # 2. Materials reporting
    try:
        scenario.check_out(timeseries_only=True)
    except ValueError:
        log.debug(f"Scenario {scenario.model}/{scenario.scenario} already checked out")

    _materials_report(scenario, region="R12_GLB", upload_ts=True)
    scenario.commit("Add materials reporting")

    # 3. Legacy reporting; writes reporting_output/{model}_{scenario}.xlsx (step 5
    # overwrites that file from full timeseries).
    _legacy_report(scenario)

    # 4. Genno sectoral reporting (hydrogen + power in|/out| flows) — overwrites
    # the hydrogen IAMC rows the legacy step just wrote with values derived from
    # the five hyway techs (h2_elec_alk/pem/soe, h2_pyro_elec, h2_ct) and adds the
    # power-sector in|/out| flows (e.g. in|Power|h2_ct|hydrogen). ixmp.add_timeseries
    # overwrites by design; that is the coexistence mechanism. Skipped on scenarios
    # where none of the hyway techs are present (e.g. the "base reported" step that
    # runs before "hydrogen added"); the power flows ride the same gate since their
    # only current tech, h2_ct, is in this set.
    hyway_techs = {
        "h2_elec_alk",
        "h2_elec_pem",
        "h2_elec_soe",
        "h2_pyro_elec",
        "h2_ct",
    }
    if hyway_techs <= set(scenario.set("technology").tolist()):
        from message_ix.report import Reporter

        from message_ix_models.report.hydrogen.h2_reporting import (
            run_sectoral_reporting,
        )

        rep = Reporter.from_scenario(scenario)
        iam_df = run_sectoral_reporting(
            rep,
            scenario.model,
            scenario.scenario,
            domains=["hydrogen", "power", "chemicals", "transport", "industry"],
            add_global_aggregates=True,
            add_net_trade=True,
            add_origin_estimates=True,
            origin_scenario=scenario,
        )
        try:
            scenario.check_out(timeseries_only=True)
        except ValueError:
            log.debug(
                "Scenario %s/%s already checked out",
                scenario.model,
                scenario.scenario,
            )
        scenario.add_timeseries(iam_df.timeseries().reset_index())
        scenario.commit("Add Genno sectoral reporting")

        # Re-write xlsx so in|/out| sectoral variables are included (step 3 wrote
        # before genno ran).
        _write_report_xlsx(scenario)
    else:
        log.info("Genno sectoral reporting skipped: no new hydrogen techs build.")

    return scenario


def generic_flow(
    context: Context, scenario: message_ix.Scenario
) -> message_ix.Scenario:
    """Write generic reporting to a local Excel file.

    in and out flows for all technologies are reported (ACT from genno plus
    explicit ``historical_activity × {input|output}`` with ``yv == ya``), plus
    stoichiometric ``in|{NH3,methanol tech}|*|hydrogen|captive`` rows,
    R12-regional international shipping bunker demand (downscaled from
    ``R12_GLB``), and selected ``inv_cost`` parameter rows
    (``inv_cost|{tech}`` with ``unit``). in|/out| rows leave ``unit`` empty.
    """
    from message_ix.report import Reporter

    from message_ix_models.project.efc.generic_report import (
        append_captive_hydrogen,
        append_inv_cost_parameter,
        append_regional_shipping,
        genno_generic,
    )

    rep = Reporter.from_scenario(scenario)
    df = genno_generic(
        rep,
        scenario.model,
        scenario.scenario,
        firstmodelyear=scenario.firstmodelyear,
        scenario=scenario,
        include_historical=True,
    )
    df = append_captive_hydrogen(df)
    df = append_regional_shipping(df, method="uniform_mix")
    df = append_inv_cost_parameter(df, scenario)

    out_path = context.get_local_path(
        "efc",
        f"{scenario.model}_{scenario.scenario}_generic_flows.xlsx",
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_excel(out_path, index=False)
    log.info(
        "Wrote generic in|/out|/inv_cost report to %s (%d rows)",
        out_path,
        len(df),
    )

    return scenario


def placeholder(context: Context, scenario: message_ix.Scenario) -> message_ix.Scenario:
    """Placeholder function that does nothing, just for building workflow."""
    return scenario


def _meth_h2_co2_rows(rows: "pd.DataFrame") -> "pd.DataFrame":
    """Select and validate the meth_h2 relation rows removed upstream."""
    selected = rows[
        (rows["technology"] == "meth_h2")
        & (rows["relation"].isin(METH_H2_CO2_RELATIONS))
    ]
    bad = selected[(selected["value"] - METH_H2_CO2_COEFFICIENT).abs() > 1e-9]
    if not bad.empty:
        raise RuntimeError(
            "Unexpected meth_h2 CO2 relation coefficients: "
            f"{sorted(bad['value'].unique())}"
        )
    return selected


def _remove_meth_h2_co2_relations(scenario: message_ix.Scenario) -> None:
    """Match upstream PR #537 by removing both meth_h2 CO2 relation charges."""
    rows = scenario.par(
        "relation_activity",
        filters={
            "technology": "meth_h2",
            "relation": list(METH_H2_CO2_RELATIONS),
        },
    )
    selected = _meth_h2_co2_rows(rows)
    if selected.empty:
        log.info("meth_h2 CO2 relation charges are already absent")
        return

    scenario.remove_par("relation_activity", selected)
    remaining = scenario.par(
        "relation_activity",
        filters={
            "technology": "meth_h2",
            "relation": list(METH_H2_CO2_RELATIONS),
        },
    )
    if not remaining.empty:
        raise RuntimeError(
            f"Failed to remove {len(remaining)} meth_h2 CO2 relation rows"
        )
    log.info("Removed %d meth_h2 CO2 relation rows", len(selected))


def build_hydrogen(
    context: Context, scenario: message_ix.Scenario
) -> message_ix.Scenario:
    """Add the hyway hydrogen techs and apply Yoga's meth_h2 mode-parity port.

    Two-step composition:

    1. ``add_hydrogen_techs`` populates the new techs (h2_elec_alk/pem/soe,
       h2_pyro_elec, h2_ct, carbon_black_*) from per-tech CSVs and removes
       h2_elec from the technology set. Each electrolyser receives addon_*
       parameters in pre-Yoga feedstock/fuel modes and input/output/var_cost
       in M1.
    2. ``apply_meth_h2_mode_parity`` ports Yoga's mode broadcast onto the
       chosen parent techs so meth_h2 (which already has the 6 split modes
       in the BMT base) can bind via methanol_synthesis_addon. Without this
       step ADDON_ACTIVITY_UP collapses against the missing h2_elec and
       meth_h2 silently zeros.
    """
    # add_hydrogen_techs assumes the global region exists.
    if "R12_GLB" not in list(scenario.platform.regions()["region"]):
        log.info("Adding global region R12_GLB")
        scenario.platform.add_region("R12_GLB", "region", "World")

    add_hydrogen_techs(scenario)

    with scenario.transact(
        message="Yoga meth_h2 mode-parity port for hyway electrolysers"
    ):
        apply_meth_h2_mode_parity(scenario, METHANOL_ADDON_PARENTS)

    with scenario.transact(message="Remove erroneous meth_h2 CO2 relation charges"):
        _remove_meth_h2_co2_relations(scenario)

    return scenario


# Ammonia calibration. The EFC workflow clones a scenario that already carries the
# materials data and never runs the materials build, so the values below are written
# into the scenario rather than into data/material/ammonia/data_R12.csv.
#
# technology, parameter, commodity, value the scenario holds, corrected value, in
# GWa per Mt NH3. Source: Tunå, Hulteberg and Ahlgren (2014), doi:10.1002/ep.11886,
# Tables 4 and 5: 50 MW biomass and 7.8 MW electricity in, 14.6 MW district heat
# out, 28 700 t NH3 per year at 8000 operating hours. Per tonne, electricity is
# 7.8 MW x 8000 h / 28 700 t = 2.174 MWh = 7.827 GJ, and 1 GWa/Mt = 31.536 GJ/t;
# heat likewise from 14.6 MW. The values below are MW x (290/289) / 31.536, an
# ammonia flow of 289/290 kg/s, which agrees with 28 700 t in 8000 h to 2.4e-5. The
# CCS electricity is the non-CCS value plus the CCS increment the scenario already
# holds (0.008028681429356602 - 0.007870132379356602).
NH3_BIOMASS_CORRECTIONS = [
    ("biomass_NH3", "input", "electr", 0.007870132379356602, 0.24819221268953456),
    ("biomass_NH3_ccs", "input", "electr", 0.008028681429356602, 0.24835076173953456),
    ("biomass_NH3", "output", "d_heat", 0.5368712, 0.4645649109316929),
    ("biomass_NH3_ccs", "output", "d_heat", 0.5368712, 0.4645649109316929),
]
NH3_ELECTR = "electr_NH3"
# What the scenario holds: the 10 MW plant of Tunå et al. (2014), the same cost in
# every region and year, and its 42.6 GJ of electricity per tonne.
NH3_ELECTR_OLD = {"inv_cost": 3824.86, "fix_cost": 152.9944, "input": 1.350838}
# 36 GJ = 10.0 MWh of electricity per tonne for the whole plant (IEA 2021, Ammonia
# Technology Roadmap, p. 36; IRENA 2022, p. 46), in GWa per Mt. The IEA Global
# Hydrogen Review 2025, Assumptions annex, agrees: 0.1776 t H2/t NH3 at 63 %
# electrolyser efficiency (LHV, p. 5) is 9.4 MWh, plus 0.6 MWh for synthesis (p. 7).
NH3_ELECTR_INPUT = 36.0 / 31.536
NH3_ELECTR_COST_FILE = "electr_NH3_gas_anchor_central.csv"
_NH3_ELECTR_COST_COLUMNS = ["node_loc", "year", "inv_cost", "fix_cost"]


def load_electr_nh3_cost(path: Path | None = None) -> pd.DataFrame:
    """Investment and fixed cost of ``electr_NH3`` by region and year.

    Reads :data:`NH3_ELECTR_COST_FILE` from the EFC project data unless `path` is
    given; the file header states how the values were derived.
    """
    path = path or package_data_path("efc", NH3_ELECTR_COST_FILE)
    table = pd.read_csv(path, comment="#")
    missing = [c for c in _NH3_ELECTR_COST_COLUMNS if c not in table.columns]
    if missing:
        raise ValueError(f"{path}: missing columns {missing}")
    table = table[_NH3_ELECTR_COST_COLUMNS]
    if table.empty or table.isna().any().any():
        raise ValueError(f"{path}: empty, or has missing values")
    if table.duplicated(["node_loc", "year"]).any():
        raise ValueError(f"{path}: more than one row for a region and year")
    if not ((table["inv_cost"] > 0) & (table["fix_cost"] > 0)).all():
        raise ValueError(f"{path}: costs must be positive")
    return table


def _nh3_state(
    rows: pd.DataFrame,
    old: float | np.ndarray,
    new: float | np.ndarray,
    label: str,
    rtol: float,
) -> str:
    """``"old"`` if every row holds `old`, ``"new"`` if every row holds `new`.

    Anything else raises: a scenario holding other values was built from other data
    or carries part of the change, and writing over it would hide that.
    """
    if rows.empty:
        raise ValueError(f"{label}: no rows to correct")
    values = pd.to_numeric(rows["value"], errors="coerce").to_numpy(dtype=float)
    expected_old = np.broadcast_to(np.asarray(old, dtype=float), values.shape)
    expected_new = np.broadcast_to(np.asarray(new, dtype=float), values.shape)
    for state, expected in (("old", expected_old), ("new", expected_new)):
        if (np.abs(values - expected) <= rtol * np.abs(expected)).all():
            return state
    raise ValueError(
        f"{label}: {len(rows)} rows hold neither the value to correct "
        f"({sorted(set(expected_old))[:5]}) nor the corrected one; found "
        f"{sorted(set(values))[:5]}"
    )


def _nh3_group_updates(
    checked: list[tuple[str, pd.DataFrame, str, str]], what: str
) -> list[tuple[str, pd.DataFrame]]:
    """Rows to write for one change, given each parameter's state.

    `checked` holds (parameter, corrected rows, label, state). All ``"old"``: write.
    All ``"new"``: the change is already in the scenario, for example because the
    materials data were corrected at the source; write nothing. A mix raises.
    """
    states = {state for *_, state in checked}
    if states == {"new"}:
        log.info("%s: already in the scenario, nothing written", what)
        return []
    if states != {"old"}:
        parts = ", ".join(f"{label}: {state}" for _, _, label, state in checked)
        raise ValueError(f"{what}: scenario holds part of the change ({parts})")
    return [(par, rows) for par, rows, *_ in checked]


def _nh3_biomass_updates(
    scenario: message_ix.Scenario,
) -> list[tuple[str, pd.DataFrame]]:
    """Rows to write for ``biomass_NH3`` and ``biomass_NH3_ccs``.

    Electricity input and district heat output, the same value in every region and
    year (:data:`NH3_BIOMASS_CORRECTIONS`).
    """
    checked = []
    for technology, par, commodity, old, new in NH3_BIOMASS_CORRECTIONS:
        label = f"{par} {technology} {commodity}"
        rows = scenario.par(
            par, filters={"technology": [technology], "commodity": [commodity]}
        )
        state = _nh3_state(rows, old, new, label, rtol=1e-9)
        checked.append((par, rows.assign(value=new), label, state))
    return _nh3_group_updates(checked, "biomass ammonia correction")


def _nh3_looked_up(
    rows: pd.DataFrame, table: pd.DataFrame, year_col: str, cost: str, label: str
) -> np.ndarray:
    """The value of `cost` in `table` for each row's region and `year_col`."""
    key = table.set_index(["node_loc", "year"])[cost]
    index = pd.MultiIndex.from_arrays([rows["node_loc"], rows[year_col].astype(int)])
    values = key.reindex(index).to_numpy(dtype=float)
    if np.isnan(values).any():
        lost = rows[np.isnan(values)][["node_loc", year_col]].drop_duplicates()
        raise ValueError(
            f"{label}: no new value for {len(lost)} region-year pairs, "
            f"for example {lost.head(3).values.tolist()}"
        )
    return values


def _nh3_electr_updates(
    scenario: message_ix.Scenario, table: pd.DataFrame
) -> list[tuple[str, pd.DataFrame]]:
    """Rows to write for ``electr_NH3``.

    ``inv_cost`` is by vintage. ``fix_cost`` is by activity year: the cost tool gives
    every vintage the fixed cost of the activity year.
    """
    tec = {"technology": [NH3_ELECTR]}
    checked = []
    for par, filters, year_col in (
        ("inv_cost", tec, "year_vtg"),
        ("fix_cost", tec, "year_act"),
        ("input", {**tec, "commodity": ["electr"]}, None),
    ):
        label = f"{par} {NH3_ELECTR}"
        rows = scenario.par(par, filters=filters)
        new = (
            _nh3_looked_up(rows, table, year_col, par, label)
            if year_col
            else NH3_ELECTR_INPUT
        )
        state = _nh3_state(rows, NH3_ELECTR_OLD[par], new, label, rtol=1e-6)
        checked.append((par, rows.assign(value=new), label, state))
    return _nh3_group_updates(checked, "electrolytic ammonia revision")


def fix_nh3(context: Context, scenario: message_ix.Scenario) -> message_ix.Scenario:
    """Correct biomass ammonia and revise electrolytic ammonia in every region.

    1. Electricity input and district heat output of ``biomass_NH3`` and
       ``biomass_NH3_ccs`` (:data:`NH3_BIOMASS_CORRECTIONS`).
    2. ``inv_cost`` and ``fix_cost`` of ``electr_NH3`` from
       :data:`NH3_ELECTR_COST_FILE`, and its electricity input set to
       :data:`NH3_ELECTR_INPUT`.

    Every parameter is checked before anything is written. Each change is written
    only if the scenario holds the old values in every row, and skipped if it holds
    the new ones in every row; anything else raises :class:`ValueError` and nothing
    is written.

    The workflow runs this at ``"base_hydrogen nh3 fixed"`` on
    ``chn_base_hydrogen_nh3_fixed``, a clone of the hydrogen build without solution;
    ``"base_hydrogen shipping fixed"`` clones it to
    ``chn_base_hydrogen_shipping_fixed``, which ``"base_hydrogen solved"`` solves and
    every later scenario derives from. A restart with ``--from`` at or after this
    step neither applies nor checks these changes: the scenario keeps what it has. A
    restart from ``"base_hydrogen added"`` clones the default version of
    ``chn_base_hydrogen`` afresh and runs this step on the clone.
    """
    table = load_electr_nh3_cost()
    updates = [
        *_nh3_biomass_updates(scenario),
        *_nh3_electr_updates(scenario, table),
    ]
    if not updates:
        return scenario

    with scenario.transact(
        "Correct biomass ammonia and revise electrolytic ammonia",
        discard_on_error=True,
    ):
        for par, rows in updates:
            scenario.add_par(par, rows)
            log.info(
                "%s %s: %d rows, %.6g to %.6g",
                par,
                "/".join(sorted(rows["technology"].unique())),
                len(rows),
                rows["value"].min(),
                rows["value"].max(),
            )

    return scenario


# Shipping that traded biomass needs, per GWa traded, on R12_GLB. The shipping build
# (message_data update_shipping.py, add_shp_energy) intends biomass to need 24/16
# times coal's shipping per unit of energy, but applies the factor to biomass's share
# of the bulk fleet, giving 0.7387: 41 times coal's. Corrected: coal's value x 24/16.
SHIP_BIOMASS_FILTERS = dict(
    node_loc=["R12_GLB"],
    technology=["biomass_trd"],
    commodity=["shp_solid"],
    level=["useful"],
    mode=["M1"],
)
SHIP_COAL_TRD = 0.017940080599515653
SHIP_BIOMASS_OLD = 0.7386591264344885
SHIP_BIOMASS_NEW = SHIP_COAL_TRD * 24 / 16


def fix_shipping_biomass(
    context: Context, scenario: message_ix.Scenario
) -> message_ix.Scenario:
    """Correct the shipping input of ``biomass_trd`` (:data:`SHIP_BIOMASS_NEW`).

    Written only if every row holds :data:`SHIP_BIOMASS_OLD` and ``coal_trd`` holds
    :data:`SHIP_COAL_TRD`, the value the correction derives from; skipped if every
    row already holds the new value. Anything else raises :class:`ValueError` and
    nothing is written.
    """
    coal = scenario.par(
        "input", filters={**SHIP_BIOMASS_FILTERS, "technology": ["coal_trd"]}
    )
    _nh3_state(coal, SHIP_COAL_TRD, SHIP_COAL_TRD, "input coal_trd", rtol=1e-9)

    rows = scenario.par("input", filters=SHIP_BIOMASS_FILTERS)
    label = "input biomass_trd shp_solid"
    if _nh3_state(rows, SHIP_BIOMASS_OLD, SHIP_BIOMASS_NEW, label, rtol=1e-9) == "new":
        log.info("%s: already corrected, nothing written", label)
        return scenario

    with scenario.transact(
        "Correct biomass_trd shipping input to coal_trd x 24/16",
        discard_on_error=True,
    ):
        scenario.add_par("input", rows.assign(value=SHIP_BIOMASS_NEW))
    log.info("%s: %d rows to %.6g", label, len(rows), SHIP_BIOMASS_NEW)
    return scenario


def build_other_efc_techs(
    context: Context, scenario: message_ix.Scenario
) -> message_ix.Scenario:
    """Run :mod:`.efc_tech` build.

    Lock ``agg_ref`` activity to solved ACT in all regions.
    """
    lock_agg_ref_from_act(scenario, node_loc="R12_CHN")
    build_efc_tech(context, scenario)

    scenario.set_as_default()

    return scenario


# IMO shipping CO₂ cap applied in ``add_1p5c`` (Mt C / a style units as in base).
_SHIPPING_IMO_BOUND = 15.0
_SHIPPING_IMO_YEAR_START = 2070
_SHIPPING_IMO_YEAR_END = 2110

# CHN aviation CO₂ cap (``CO2_aviation`` / ``aviation``). ~50% of unconstrained
# 2060 MESSAGE jet (127.4 Mt × 1.332 GWa/Mt × 0.631 tC/kWa ≈ 107 MtC → ~52–54).
_AVIATION_CO2_BOUND = 52.0
_AVIATION_CO2_YEAR_START = 2060
_AVIATION_CO2_YEAR_END = 2110
_AVIATION_CO2_UNIT = "Mt C/yr"

# R12_GLB CO₂ bound held in ``add_1p5c``, which copies ``bound_emission`` and
# ``tax_emission`` from the source scenario, the global 1.5 °C scenario
# ``MESSAGEix-GLOBIOM-GAINS 2.1-BMT-R12 NGFS C2`` / ``o_1p5c_locdr_t3``
# (:data:`_1P5C_SOURCE_MODEL` / :data:`_1P5C_SOURCE_SCENARIO`). Its R12_GLB TCE_CO2
# bound, which covers the CO₂ booked on R12_GLB (shipping and trade), is lowest in
# 2055 (102.0 Mt C in 2050, 87.9 in 2055, 103.6 in 2060), then rises (199.9 in 2070,
# 654.3 in 2110) and no longer binds. From 2070 it is held at the stored value of a
# reference year, by default 2060, the net-zero year, or at a given value in Mt C/yr
# (then set the year to None: giving both is an error). :func:`generate` passes these
# to both ``add_1p5c`` steps; a sensitivity run changes them or adds a step with
# other arguments.
_GLB_CO2_HOLD_YEAR: int | None = 2060
_GLB_CO2_VALUE: float | None = None
# Lowest given value accepted, against a slipped decimal; the source scenario's lowest
# R12_GLB bound is 87.9 Mt C/yr (2055)
_GLB_CO2_VALUE_MIN = 50.0
_GLB_CO2_FILTERS = {
    "node": ["R12_GLB"],
    "type_emission": ["TCE_CO2"],
    "type_tec": ["all"],
}
_GLB_CO2_YEAR_START = 2070
_GLB_CO2_YEAR_END = 2110
# Unit of a given value, as the source scenario stores the bound
_GLB_CO2_UNIT = "Mt C/yr"


def _glb_co2_level(
    year: int | None = None, value: float | None = None
) -> tuple[int | None, float | None]:
    """Return ``(year, None)`` or ``(None, value)`` for the R12_GLB CO₂ bound.

    *year* is the reference year whose stored bound is held, default
    :data:`_GLB_CO2_HOLD_YEAR`; it must come before :data:`_GLB_CO2_YEAR_START`.
    *value*, in :data:`_GLB_CO2_UNIT`, replaces the reference year and must be
    finite and at least :data:`_GLB_CO2_VALUE_MIN`. Giving both, or neither while
    :data:`_GLB_CO2_HOLD_YEAR` is None, raises :class:`ValueError`.
    """
    if year is not None and value is not None:
        raise ValueError(
            f"glb_co2_year {year!r} and glb_co2_value {value!r}: give one, not both"
        )
    if value is not None:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError(f"glb_co2_value must be a number, got {value!r}")
        if not (np.isfinite(value) and value >= _GLB_CO2_VALUE_MIN):
            raise ValueError(
                f"glb_co2_value must be finite and at least {_GLB_CO2_VALUE_MIN} "
                f"{_GLB_CO2_UNIT}, got {value}"
            )
        return None, float(value)
    year = _GLB_CO2_HOLD_YEAR if year is None else year
    if year is None:
        raise ValueError(
            "no R12_GLB CO2 level: set one of _GLB_CO2_HOLD_YEAR and _GLB_CO2_VALUE"
        )
    if isinstance(year, bool) or not isinstance(year, int):
        raise TypeError(f"glb_co2_year must be an integer year, got {year!r}")
    if year >= _GLB_CO2_YEAR_START:
        raise ValueError(
            f"glb_co2_year must be before {_GLB_CO2_YEAR_START}, got {year}"
        )
    return year, None


def _glb_co2_bound_rows(
    existing: pd.DataFrame,
    model_years: Iterable[int],
    year: int | None,
    value: float | None,
) -> pd.DataFrame:
    """R12_GLB TCE_CO2 ``bound_emission`` rows from :data:`_GLB_CO2_YEAR_START`.

    *existing* holds the R12_GLB TCE_CO2 ``all`` rows. Returns those for
    :data:`_GLB_CO2_YEAR_START` to :data:`_GLB_CO2_YEAR_END`, with ``type_year`` as
    stored and ``value`` set to the stored row of *year*, or to *value* (see
    :func:`_glb_co2_level`). Raises :class:`ValueError` unless the row of *year* is
    single and positive, each of *model_years* in the range has one row, all rows
    carry the unit of that row (of *value*: :data:`_GLB_CO2_UNIT`), and every
    replaced value is above the held level: the bound may only tighten.
    """
    label = "bound_emission R12_GLB TCE_CO2 all"
    # type_year also holds "cumulative"
    type_year = pd.to_numeric(existing["type_year"], errors="coerce")

    if value is None:
        hold = existing[type_year == year]
        if len(hold) != 1 or not hold["value"].iloc[0] > 0:
            raise ValueError(
                f"{label} {year}: need one positive row, found {hold['value'].tolist()}"
            )
        value, unit = float(hold["value"].iloc[0]), hold["unit"].iloc[0]
        held = f"the {year} level {value}"
    else:
        unit, held = _GLB_CO2_UNIT, f"the given value {value}"

    label += f" {_GLB_CO2_YEAR_START}–{_GLB_CO2_YEAR_END}"
    rows = existing[type_year.between(_GLB_CO2_YEAR_START, _GLB_CO2_YEAR_END)]
    want = sorted(
        y
        for y in map(int, model_years)
        if _GLB_CO2_YEAR_START <= y <= _GLB_CO2_YEAR_END
    )
    have = sorted(map(int, pd.to_numeric(rows["type_year"])))
    if rows.empty or have != want:
        raise ValueError(f"{label}: rows for years {have}, model years are {want}")
    if not (rows["unit"] == unit).all():
        raise ValueError(
            f"{label}: units {sorted(set(rows['unit']))}, {held} is in {unit!r}"
        )
    loose = rows[~(rows["value"] > value)]
    if not loose.empty:
        raise ValueError(
            f"{label}: {held} would not tighten the bound in "
            f"{loose['type_year'].tolist()} (stored {loose['value'].tolist()})"
        )
    return rows.assign(value=value)


def add_1p5c(
    context: Context,
    scenario: message_ix.Scenario,
    glb_co2_year: int | None = None,
    glb_co2_value: float | None = None,
) -> message_ix.Scenario:
    """Copy 1p5c emission constraints and cap international shipping and CHN aviation CO₂.

    Adds ``bound_emission`` and ``tax_emission`` data from the donor scenario,
    then caps ``R12_GLB`` / ``CO2_shipping_IMO`` / ``bunkers`` at 15, caps
    ``R12_CHN`` / ``CO2_aviation`` / ``aviation`` at 52 from 2060, and holds the
    bound ``R12_GLB`` / ``TCE_CO2`` / ``all`` from 2070 at its stored value in
    *glb_co2_year* (default 2060) or at *glb_co2_value* in Mt C/yr. The scenario it
    copies from, the source scenario, is the global 1.5 °C scenario
    ``MESSAGEix-GLOBIOM-GAINS 2.1-BMT-R12 NGFS C2`` / ``o_1p5c_locdr_t3``
    (:data:`_1P5C_SOURCE_MODEL` / :data:`_1P5C_SOURCE_SCENARIO`).

    The arguments, and that bound as the copy will leave it, are checked
    before anything is written (:func:`_glb_co2_level`, :func:`_glb_co2_bound_rows`):
    a refusal raises :class:`ValueError` or :class:`TypeError` and this function
    writes nothing.

    The workflow runs this at "nz2060 added" and "nz2060_sf added" with
    :data:`_GLB_CO2_HOLD_YEAR` and :data:`_GLB_CO2_VALUE`, which act only when the
    step runs. Each step has already cloned its target and made the clone the
    default version, so a refused step leaves a default ``chn_nz2060`` /
    ``chn_nz2060_sf_growth_*_cost_*`` (the suffix is added for every sensitivity
    level, mid/mid included) without any net-zero bounds. Restart with
    ``--from "baseline added"`` / ``--from "baseline_sf added"``, so the step clones
    afresh; never with ``--from`` at the refused step, which keeps the scenario as it
    is and solves it without these bounds. The same holds for any restart at or after
    either step: the scenario keeps the bound it has.
    """
    glb_co2_year, glb_co2_value = _glb_co2_level(glb_co2_year, glb_co2_value)
    source = message_ix.Scenario(
        scenario.platform,
        _1P5C_SOURCE_MODEL,
        _1P5C_SOURCE_SCENARIO,
    )

    # The R12_GLB bound as the copy will leave it (the source scenario's rows in
    # place of any of the scenario's own), checked before anything is written
    key = ["node", "type_emission", "type_tec", "type_year"]
    own = scenario.par("bound_emission", filters=_GLB_CO2_FILTERS)
    copied = source.par("bound_emission", filters=_GLB_CO2_FILTERS)
    own = own[~own.set_index(key).index.isin(copied.set_index(key).index)]
    glb = copied if own.empty else pd.concat([own, copied], ignore_index=True)
    rows = _glb_co2_bound_rows(
        glb, scenario.set("year").tolist(), glb_co2_year, glb_co2_value
    )

    from message_ix_models.tools.remove_emission_bounds import (
        main as remove_emission_bounds,
    )

    # remove_emission_bounds(scenario, remove_all=True)

    with scenario.transact("Copy bound_emission and tax_emission from donor scenario"):
        for par_name in _EMISSION_CONSTRAINT_PARAMETERS:
            df = source.par(par_name)
            if df.empty:
                log.warning(
                    "No %s in %s/%s; skipping",
                    par_name,
                    _1P5C_SOURCE_MODEL,
                    _1P5C_SOURCE_SCENARIO,
                )
                continue
            scenario.add_par(par_name, df)

    log.info(
        "add_1p5c: copied %s from %s/%s to %s/%s",
        ", ".join(_EMISSION_CONSTRAINT_PARAMETERS),
        _1P5C_SOURCE_MODEL,
        _1P5C_SOURCE_SCENARIO,
        scenario.model,
        scenario.scenario,
    )

    years = sorted(
        y
        for y in map(int, scenario.set("year").tolist())
        if _SHIPPING_IMO_YEAR_START <= y <= _SHIPPING_IMO_YEAR_END
    )
    with scenario.transact(
        "Cap R12_GLB CO2_shipping_IMO bunkers bound_emission"
    ):
        existing = scenario.par(
            "bound_emission",
            filters={
                "node": ["R12_GLB"],
                "type_emission": ["CO2_shipping_IMO"],
                "type_tec": ["bunkers"],
            },
        )
        unit = str(existing["unit"].iloc[0]) if not existing.empty else "???"
        df = message_ix.make_df(
            "bound_emission",
            node="R12_GLB",
            type_emission="CO2_shipping_IMO",
            type_tec="bunkers",
            type_year=years,
            value=_SHIPPING_IMO_BOUND,
            unit=unit,
        )
        scenario.add_par("bound_emission", df)
    log.info(
        "add_1p5c: set bound_emission R12_GLB/CO2_shipping_IMO/bunkers=%s for %d year(s) %s–%s",
        _SHIPPING_IMO_BOUND,
        len(years),
        years[0] if years else "?",
        years[-1] if years else "?",
    )

    av_years = sorted(
        y
        for y in map(int, scenario.set("year").tolist())
        if _AVIATION_CO2_YEAR_START <= y <= _AVIATION_CO2_YEAR_END
    )
    with scenario.transact(
        "Cap R12_CHN CO2_aviation aviation bound_emission"
    ):
        df = message_ix.make_df(
            "bound_emission",
            node="R12_CHN",
            type_emission="CO2_aviation",
            type_tec="aviation",
            type_year=av_years,
            value=_AVIATION_CO2_BOUND,
            unit=_AVIATION_CO2_UNIT,
        )
        scenario.add_par("bound_emission", df)
    log.info(
        "add_1p5c: set bound_emission R12_CHN/CO2_aviation/aviation=%s for %d year(s) %s–%s",
        _AVIATION_CO2_BOUND,
        len(av_years),
        av_years[0] if av_years else "?",
        av_years[-1] if av_years else "?",
    )

    origin = f"stored {glb_co2_year}" if glb_co2_value is None else "given"
    held = f"{rows['value'].iloc[0]} {rows['unit'].iloc[0]} ({origin} value)"
    with scenario.transact(
        f"Hold R12_GLB TCE_CO2 bound_emission from {_GLB_CO2_YEAR_START} at {held}"
    ):
        scenario.add_par("bound_emission", rows)
    log.info(
        "add_1p5c: bound_emission R12_GLB/TCE_CO2/all=%s, %d years %s–%s",
        held,
        len(rows),
        _GLB_CO2_YEAR_START,
        _GLB_CO2_YEAR_END,
    )

    return scenario


def solve(
    context: Context, scenario: message_ix.Scenario, model="MESSAGE"
) -> message_ix.Scenario:
    """Plain solve.

    A scenario whose name ends in ``_cost_ssp1`` is refused unless it holds SSP1
    costs (:func:`ssp1_cost_state`): a failed "sensitivity added" leaves a scenario
    of that name with SSP2 costs.
    """
    if str(scenario.scenario).endswith(f"_cost_{_SSP1_COST_LEVEL}"):
        if ssp1_cost_state(scenario) != "ssp1":
            raise ValueError(
                f"{scenario.scenario}: named for SSP1 costs but holds SSP2 costs; "
                'run again with --from "baseline added"'
            )
    solve_options = {
        "advind": 0,
        "lpmethod": 4,
        "threads": 4,
        "epopt": 1e-6,
        "scaind": -1,
        # "predual": 1,
        "barcrossalg": 0,
    }

    # scenario.solve(model, gams_args=["--cap_comm=0"])
    scenario.solve(model, solve_options=solve_options)
    scenario.set_as_default()

    return scenario


# EFC scenarios (ixmp scenario names / clone targets).
_scen_all = [
    "chn_baseline",
    "chn_baseline_sf",
    "chn_nz2060",
    "chn_nz2060_sf",
    "chn_nz2060_acc_sf",
]

# Sensitivity levels for the single ``sensitivity added`` step (CLI: --growth/--cost).
# Per-tech cost factors and growth_activity_up come from sensitivity_sectors.yaml.
# _SENS_COST_TECHS is only a fallback for H2/MeOH/NH3 production techs that
# are not listed in that file.
_SENS_GROWTH_LEVELS = ("hi", "mid", "lo")
_SENS_COST_LEVELS = ("hi", "mid", "lo", "ssp1")
_SENS_COST_FACTOR_2060 = {"hi": 1.0, "mid": 1.0, "lo": 0.5}
_SENS_COST_YEAR_ANCHOR = 2020
_SENS_COST_YEAR_TARGET = 2060
_SENS_COST_NODE = "R12_CHN"
_SENS_COST_TECHS = frozenset(
    {
        "biomass_NH3",
        "biomass_NH3_ccs",
        "electr_NH3",
        "meth_bio",
        "meth_bio_ccs",
        "meth_h2",
        "h2_bio",
        "h2_bio_ccs",
        "h2_elec_alk",
        "h2_elec_pem",
        "h2_elec_soe",
        "h2_pyro_elec",
    }
)
SENSITIVITY_SECTORS_FILE = "sensitivity_sectors.yaml"


def _sens_from_context(context: Context) -> tuple[str, str]:
    """Return ``(growth, cost)`` levels from *context* (default mid/mid)."""
    growth = str(getattr(context, "sens_growth", "mid")).lower()
    cost = str(getattr(context, "sens_cost", "mid")).lower()
    if growth not in _SENS_GROWTH_LEVELS:
        raise ValueError(
            f"sens_growth must be one of {_SENS_GROWTH_LEVELS}, got {growth!r}"
        )
    if cost not in _SENS_COST_LEVELS:
        raise ValueError(
            f"sens_cost must be one of {_SENS_COST_LEVELS}, got {cost!r}"
        )
    return growth, cost


def _sens_tag(growth: str, cost: str) -> str:
    return f"growth_{growth}_cost_{cost}"


def _with_sens_suffix(scenario_name: str, growth: str, cost: str) -> str:
    """Append ``_growth_*_cost_*`` to a scenario name (all variants, including mid/mid)."""
    return f"{scenario_name}_{_sens_tag(growth, cost)}"


def _inv_cost_scale_factor(
    year: int,
    factor_at_target: float,
    *,
    year_anchor: int = _SENS_COST_YEAR_ANCHOR,
    year_target: int = _SENS_COST_YEAR_TARGET,
) -> float:
    """Linear cost scale: 1.0 at *year_anchor* → ``factor_at_target`` at *year_target*, then flat."""
    if year <= year_anchor:
        return 1.0
    if year >= year_target:
        return factor_at_target
    weight = (year - year_anchor) / (year_target - year_anchor)
    return 1.0 + weight * (factor_at_target - 1.0)


def load_sensitivity_sectors(path: Path | None = None) -> dict:
    """Per-sector cost/growth fill-in for the growth × cost 3×3.

    Reads :data:`SENSITIVITY_SECTORS_FILE` unless *path* is given. Each sector
    lists tech groups ``a``, ``b``, ``c``, … with ``lo`` / ``mid`` / ``hi``.
    Unlisted H2/MeOH/NH3 production techs still fall back to the old 2060 lever.
    """
    path = path or package_data_path("efc", SENSITIVITY_SECTORS_FILE)
    with open(path, encoding="utf-8") as f:
        data = yaml.safe_load(f) or {}
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a mapping of sectors")
    return data


def _iter_groups(block: dict) -> list[tuple[str, dict]]:
    """Letter tech groups under a ``cost`` or ``growth`` block."""
    groups = block.get("groups") or {}
    if not isinstance(groups, dict):
        return []
    return [(str(gid), spec) for gid, spec in groups.items() if isinstance(spec, dict)]


def _group_techs(group: dict) -> list[str]:
    return [str(t) for t in (group.get("techs") or [])]


def _filled_cost_techs(sectors: dict) -> set[str]:
    techs: set[str] = set()
    for spec in sectors.values():
        if not isinstance(spec, dict):
            continue
        for _, group in _iter_groups(spec.get("cost") or {}):
            techs.update(_group_techs(group))
    return techs


def _scale_inv_cost_rows(
    scenario: message_ix.Scenario,
    *,
    cost: str,
    techs: list[str],
    factors: dict[str, float],
    year_anchor: int,
    year_target: int,
    label: str,
) -> None:
    """Multiply ``inv_cost`` in ``R12_CHN`` by the per-tech interpolated scale."""
    techs_to_scale = [t for t in techs if factors.get(t, 1.0) != 1.0]
    if not techs_to_scale:
        log.info("cost_%s %s: inv_cost unchanged (all factors 1.0)", cost, label)
        return

    par = scenario.par(
        "inv_cost",
        filters={"node_loc": [_SENS_COST_NODE], "technology": techs_to_scale},
    )
    if par.empty:
        log.warning(
            "cost_%s %s: no inv_cost rows for %s / %d tech(s); skip",
            cost,
            label,
            _SENS_COST_NODE,
            len(techs_to_scale),
        )
        return

    present = set(par["technology"].astype(str))
    missing = sorted(set(techs_to_scale) - present)
    if missing:
        log.info(
            "cost_%s %s: inv_cost missing for %d tech(s): %s",
            cost,
            label,
            len(missing),
            missing,
        )

    par = par.copy()
    scales = [
        _inv_cost_scale_factor(
            int(year),
            factors[str(tech)],
            year_anchor=year_anchor,
            year_target=year_target,
        )
        for year, tech in zip(par["year_vtg"], par["technology"])
    ]
    par["value"] = pd.to_numeric(par["value"], errors="coerce") * scales
    par = par.dropna(subset=["value"])
    scenario.add_par("inv_cost", par)
    log.info(
        "cost_%s %s: scaled inv_cost for %d row(s) (%s, target=%s)",
        cost,
        label,
        len(par),
        _SENS_COST_NODE,
        year_target,
    )


def apply_cost_sensitivity(
    scenario: message_ix.Scenario,
    *,
    cost: str,
    sectors: dict | None = None,
) -> None:
    """Scale ``inv_cost`` for sensitivity techs in ``R12_CHN``.

    Factors and the interpolation year come from
    :data:`SENSITIVITY_SECTORS_FILE`. 2020 stays at 1.0; factors are never
    above 1.0, so ``inv_cost`` does not rise. ``cost_lo`` cheapens green
    routes; ``cost_hi`` cheapens fossil/competitors. A leftover
    :data:`_SENS_COST_TECHS` entry that is not listed in the YAML still gets
    the old global 2060 lever (``lo`` 0.5, ``hi``/``mid`` 1.0). A technology
    listed in the YAML is not also scaled by that fallback.
    """
    if cost not in _SENS_COST_FACTOR_2060:
        raise ValueError(
            f"cost must be one of {sorted(_SENS_COST_FACTOR_2060)}, got {cost!r}"
        )
    if sectors is None:
        sectors = load_sensitivity_sectors()

    filled = _filled_cost_techs(sectors)
    global_techs = sorted(_SENS_COST_TECHS - filled)
    factor_2060 = _SENS_COST_FACTOR_2060[cost]
    _scale_inv_cost_rows(
        scenario,
        cost=cost,
        techs=global_techs,
        factors={t: factor_2060 for t in global_techs},
        year_anchor=_SENS_COST_YEAR_ANCHOR,
        year_target=_SENS_COST_YEAR_TARGET,
        label="global",
    )

    for sector_name, spec in sectors.items():
        if not isinstance(spec, dict):
            continue
        cost_spec = spec.get("cost") or {}
        groups = _iter_groups(cost_spec)
        if not groups:
            continue
        year_anchor = int(cost_spec.get("year_anchor", _SENS_COST_YEAR_ANCHOR))
        year_target = int(cost_spec.get("year_target", _SENS_COST_YEAR_TARGET))
        factors: dict[str, float] = {}
        for _, group in groups:
            if cost not in group:
                continue
            factor = float(group[cost])
            for tech in _group_techs(group):
                factors[tech] = factor
        if not factors:
            continue
        _scale_inv_cost_rows(
            scenario,
            cost=cost,
            techs=sorted(factors),
            factors=factors,
            year_anchor=year_anchor,
            year_target=year_target,
            label=str(sector_name),
        )


def apply_growth_sensitivity(
    scenario: message_ix.Scenario,
    *,
    growth: str,
    sectors: dict | None = None,
) -> None:
    """Set ``growth_activity_up`` for filled sectors in ``R12_CHN``.

    ``growth='mid'`` keeps the scenario rates. ``lo`` / ``hi`` replace the
    YAML group rates from years after 2020. Year 2020 is left as it is.
    """
    if growth not in _SENS_GROWTH_LEVELS:
        raise ValueError(
            f"growth must be one of {_SENS_GROWTH_LEVELS}, got {growth!r}"
        )
    if growth == "mid":
        log.info("growth_mid: leave growth_activity_up unchanged")
        return
    if sectors is None:
        sectors = load_sensitivity_sectors()

    for sector_name, spec in sectors.items():
        if not isinstance(spec, dict):
            continue
        gspec = spec.get("growth") or {}
        param = str(gspec.get("parameter") or "growth_activity_up")
        for gid, group in _iter_groups(gspec):
            techs = _group_techs(group)
            if not techs or growth not in group:
                continue
            rate = float(group[growth])
            try:
                par = scenario.par(
                    param,
                    filters={"node_loc": [_SENS_COST_NODE], "technology": techs},
                )
            except KeyError:
                log.warning(
                    "growth_%s %s group %s: scenario has no %s; skip",
                    growth,
                    sector_name,
                    gid,
                    param,
                )
                continue
            if par.empty:
                log.warning(
                    "growth_%s %s group %s: no %s rows for %s / %s; skip",
                    growth,
                    sector_name,
                    gid,
                    param,
                    _SENS_COST_NODE,
                    techs,
                )
                continue
            par = par.copy()
            year_col = next(
                (c for c in ("year_act", "year_all", "year") if c in par.columns),
                None,
            )
            if year_col is not None:
                par = par[par[year_col].astype(int) > _SENS_COST_YEAR_ANCHOR]
            if par.empty:
                log.info(
                    "growth_%s %s group %s: no %s rows after %s; skip",
                    growth,
                    sector_name,
                    gid,
                    param,
                    _SENS_COST_YEAR_ANCHOR,
                )
                continue
            par["value"] = rate
            scenario.add_par(param, par)
            log.info(
                "growth_%s %s group %s: set %s=%s for %d row(s) (%s)",
                growth,
                sector_name,
                gid,
                param,
                rate,
                len(par),
                _SENS_COST_NODE,
            )


#: SSP1/SSP2 ratio of investment and fixed cost, applied by cost level ``ssp1``.
SSP1_COST_RATIO_FILE = "ssp1_cost_ratio.csv"
_SSP1_COST_LEVEL = "ssp1"
_SSP1_COST_KEYS = ["node_loc", "technology"]
#: Parameters scaled by cost level ``ssp1``, and the year the ratio is read for.
_SSP1_COST_PARS = {"inv_cost": "year_vtg", "fix_cost": "year_act"}


def load_ssp1_cost_ratio(path: Path | None = None) -> pd.DataFrame:
    """SSP1/SSP2 cost ratio by ``node_loc``, ``technology`` and ``year``.

    Reads :data:`SSP1_COST_RATIO_FILE` from the EFC project data unless `path` is
    given; the file header states how the ratios were derived.
    """
    path = path or package_data_path("efc", SSP1_COST_RATIO_FILE)
    wide = pd.read_csv(path, comment="#")
    missing = [c for c in _SSP1_COST_KEYS if c not in wide.columns]
    if missing:
        raise ValueError(f"{path}: missing columns {missing}")
    if wide.empty or wide.isna().any().any():
        raise ValueError(f"{path}: empty, or has missing values")
    if wide.duplicated(_SSP1_COST_KEYS).any():
        raise ValueError(f"{path}: more than one row for a region and technology")
    ratio = wide.melt(_SSP1_COST_KEYS, var_name="year", value_name="ratio")
    if ratio.empty or not ratio["year"].str.fullmatch(r"\d{4}").all():
        raise ValueError(f"{path}: every other column must be named for a year")
    ratio["year"] = ratio["year"].astype(int)
    if not (pd.to_numeric(ratio["ratio"], errors="coerce") > 0).all():
        raise ValueError(f"{path}: ratios must be positive numbers")
    return ratio


def ssp1_cost_state(
    scenario: message_ix.Scenario, *, ratio: pd.DataFrame | None = None
) -> str:
    """``"ssp2"`` or ``"ssp1"``: which costs `scenario` holds, read from ``electr_NH3``.

    ``electr_NH3`` is the one technology whose SSP2 costs are in the EFC project
    data (:data:`NH3_ELECTR_COST_FILE`, written by :func:`fix_nh3`), so its rows from
    2030 tell the two states apart: the file's values, or those times the ratio.
    :func:`apply_ssp1_costs` writes all technologies in one transaction, so
    ``electr_NH3`` stands for the rest. A scenario holding anything else, or one
    state in ``inv_cost`` and the other in ``fix_cost``, raises :class:`ValueError`.
    """
    if ratio is None:
        ratio = load_ssp1_cost_ratio()
    ssp2 = load_electr_nh3_cost()
    electr = ratio[ratio["technology"] == NH3_ELECTR]
    ssp1 = ssp2.merge(electr, on=["node_loc", "year"], how="inner")
    if ssp1.empty:
        raise ValueError(f"{SSP1_COST_RATIO_FILE}: no ratio for {NH3_ELECTR}")
    states = set()
    for name, year in _SSP1_COST_PARS.items():
        ssp1[name] = ssp1[name] * ssp1["ratio"]
        label = f"{name} {NH3_ELECTR}"
        rows = scenario.par(name, filters={"technology": [NH3_ELECTR]})
        rows = rows[rows[year].astype(int) >= ssp1["year"].min()]
        old = _nh3_looked_up(rows, ssp2, year, name, label)
        new = _nh3_looked_up(rows, ssp1, year, name, label)
        states.add(_nh3_state(rows, old, new, label, rtol=1e-5))
    if len(states) != 1:
        raise ValueError(f"{NH3_ELECTR}: inv_cost and fix_cost are not on the same SSP")
    return {"old": "ssp2", "new": "ssp1"}[states.pop()]


def apply_ssp1_costs(
    scenario: message_ix.Scenario, *, ratio: pd.DataFrame | None = None
) -> None:
    """Scale ``inv_cost`` and ``fix_cost`` from SSP2 to SSP1 values, all regions.

    ``inv_cost`` is multiplied by the ratio of its vintage year and ``fix_cost`` by
    the ratio of its activity year, in every vintage, which is how the cost tool
    (:mod:`message_ix_models.tools.costs`) projects the two. Only the technologies
    in :data:`SSP1_COST_RATIO_FILE` are scaled; rows of a region, technology or year
    the file does not list keep their value.

    The scenario must hold SSP2 costs; one that already holds SSP1 costs is refused
    and nothing is written (:func:`ssp1_cost_state`).

    If this step fails, its writes are discarded, but the workflow has already
    cloned ``chn_baseline_growth_mid_cost_ssp1`` and made it the default, with SSP2
    costs. :func:`solve` refuses a scenario named ``*_cost_ssp1`` that does not hold
    SSP1 costs, so nothing can be solved on it by mistake. Restart with
    ``--from "baseline added"``, so the step clones afresh; never with
    ``--from "sensitivity added"``.
    """
    if ratio is None:
        ratio = load_ssp1_cost_ratio()
    if ssp1_cost_state(scenario, ratio=ratio) != "ssp2":
        raise ValueError("cost_ssp1: the scenario already holds SSP1 costs")
    techs = sorted(ratio["technology"].unique())
    for name, year in _SSP1_COST_PARS.items():
        par = scenario.par(name, filters={"technology": techs})
        on = [*_SSP1_COST_KEYS, year]
        scaled = par.astype({year: int}).merge(
            ratio.rename(columns={"year": year}), on=on, how="inner"
        )
        if scaled.empty:
            raise ValueError(f"cost_ssp1: no {name} row matches {SSP1_COST_RATIO_FILE}")
        scaled["value"] = pd.to_numeric(scaled["value"]) * scaled["ratio"]
        if scaled["value"].isna().any():
            raise ValueError(f"cost_ssp1: {name} has rows without a number")
        scenario.add_par(name, scaled.drop(columns="ratio"))
        log.info(
            "cost_ssp1: scaled %s for %d of %d row(s), %d tech(s)",
            name,
            len(scaled),
            len(par),
            scaled["technology"].nunique(),
        )


def apply_sensitivity(
    context: Context,
    scenario: message_ix.Scenario,
    *,
    growth: str | None = None,
    cost: str | None = None,
) -> message_ix.Scenario:
    """Apply the selected growth×cost sensitivity.

    Levels come from keyword args or ``context.sens_growth`` /
    ``context.sens_cost`` (CLI ``--growth`` / ``--cost``).

    Cost levels ``hi`` and ``lo`` scale ``inv_cost`` of the unfilled-sector
    production techs in ``R12_CHN`` and any per-tech factors in
    :data:`SENSITIVITY_SECTORS_FILE` (:func:`apply_cost_sensitivity`). Cost
    level ``ssp1`` scales the SSP2 investment and fixed costs of the
    technologies in :data:`SSP1_COST_RATIO_FILE` to SSP1 ones, in all regions
    (:func:`apply_ssp1_costs`). Growth levels ``lo`` and ``hi`` set
    ``growth_activity_up`` for filled sectors (:func:`apply_growth_sensitivity`).
    Growth ``mid`` keeps the current scenario rates.
    """
    ctx_growth, ctx_cost = _sens_from_context(context)
    growth = (growth or ctx_growth).lower()
    cost = (cost or ctx_cost).lower()
    if growth not in _SENS_GROWTH_LEVELS:
        raise ValueError(
            f"growth must be one of {_SENS_GROWTH_LEVELS}, got {growth!r}"
        )
    if cost not in _SENS_COST_LEVELS:
        raise ValueError(f"cost must be one of {_SENS_COST_LEVELS}, got {cost!r}")

    if cost == _SSP1_COST_LEVEL:
        with scenario.transact(
            f"Sensitivity {_sens_tag(growth, cost)}: SSP1 costs + growth",
            discard_on_error=True,
        ):
            apply_ssp1_costs(scenario)
            apply_growth_sensitivity(scenario, growth=growth)
        return scenario

    with scenario.transact(
        f"Sensitivity {_sens_tag(growth, cost)}: inv_cost + growth R12_CHN"
    ):
        apply_cost_sensitivity(scenario, cost=cost)
        apply_growth_sensitivity(scenario, growth=growth)

    return scenario


# main function to generate the workflow
def generate(context: Context) -> Workflow:
    wf = Workflow(context)
    configure_context(context)
    context.anchor_data_file = "20260828efc_current_policy.csv"
    growth, cost = _sens_from_context(context)
    # Refuse a bad R12_GLB CO₂ level before any step runs
    _glb_co2_level(_GLB_CO2_HOLD_YEAR, _GLB_CO2_VALUE)

    # EFC workflow: clone the parent scenario on specific ixmp platform.
    #
    # The parent is the MT chain rebuilt on 2026-08-18 from the step_14b shipping
    # patch, which restores loil_bunker's input/output (deleted upstream in model
    # v6.5; a hollow addon-parent with degenerate activity inflated shipping CO2).
    # It is cre_user juyiyi and lives under the EFC model name, but it is NOT ours
    # to overwrite: pin the version and clone, never build in place.
    #
    # Platform is named explicitly (not the process default): open/clone the parent
    # onto EFC_PLATFORM_NAME before running, e.g.
    #   import ixmp; mp = ixmp.Platform(EFC_PLATFORM_NAME)
    url_prefix = f"ixmp://{EFC_PLATFORM_NAME}/{EFC_MODEL_NAME}"
    url = url_prefix + "/"
    base_url = (
        f"ixmp://{EFC_PLATFORM_NAME}/"
        "MESSAGEix-GLOBIOM-GAINS 2.1-BMT-R12 NGFS C3/baseline_MT"
    )

    # which is a clone from
    # MESSAGEix-GLOBIOM-GAINS 2.1-BMT-R12 NGFS C3/baseline_MT#13
    # that starts from OF v6.6 step14 with the loil bunker fix by LC,
    # then the lastest transport build by 2026-10-16.

    # Common keyword argument for cloning (without solution; smaller DB writes)
    c = dict(keep_solution=False)

    name = wf.add_step("base", None, target=base_url)
    name = wf.add_step(
        "base cloned",
        name,
        target=f"{url}base",
        clone=dict(keep_solution=True),
    )
    name = wf.add_step("base reported", name, report)
    # YJ: updates in transport module after August 2026 not included,
    # i.e., the report of transport non-CO2 emissions
    name = wf.add_step(
        "base calibrated",
        name,
        add_anchor,
        target=f"{url}base_calibrated",
        clone=c,
        stage="_base",
    )
    name = wf.add_step(
        "base_hydrogen added",
        name,
        build_hydrogen,
        target=f"{url}chn_base_hydrogen",
        clone=c,
    )
    # Each fix clones the scenario before; "base_hydrogen solved" solves the last
    # clone, chn_base_hydrogen_shipping_fixed, and every later scenario derives from it.
    name = wf.add_step(
        "base_hydrogen nh3 fixed", 
        name, 
        fix_nh3,
        target=f"{url}chn_base_hydrogen_nh3_fixed",
        clone=c,
    )
    name = wf.add_step(
        "base_hydrogen shipping fixed",
        name,
        fix_shipping_biomass,
        target=f"{url}chn_base_hydrogen_shipping_fixed",
        clone=c,
    )
    name = wf.add_step(
        "base_hydrogen solved",
        name,
        solve,
    )
    name = wf.add_step(
        "baseline added",
        name,
        build_other_efc_techs,
        target=f"{url}chn_baseline",
        clone=dict(keep_solution=True),
    )

    # Single sensitivity step in the main chain; levels from --growth/--cost.
    # Scenario names: chn_baseline_growth_*_cost_* → chn_baseline_sf_growth_*_cost_*
    name = wf.add_step(
        "sensitivity added",
        name,
        apply_sensitivity,
        growth=growth,
        cost=cost,
        target=f"{url}{_with_sens_suffix('chn_baseline', growth, cost)}",
        clone=c,
    )

    name = wf.add_step(
        "baseline_sf added",
        name,
        add_anchor,
        stage="cpol",
        target=f"{url}{_with_sens_suffix('chn_baseline_sf', growth, cost)}",
        clone=c,
    )
    # NZ without SF stays on unperturbed baseline (not through sensitivity).
    name = wf.add_step(
        "nz2060 added",
        "baseline added",
        add_1p5c,
        target=f"{url}chn_nz2060",
        clone=dict(keep_solution=False),
        glb_co2_year=_GLB_CO2_HOLD_YEAR,
        glb_co2_value=_GLB_CO2_VALUE,
    )

    name = wf.add_step(
        "nz2060_sf added",
        "baseline_sf added",
        add_1p5c,
        target=f"{url}{_with_sens_suffix('chn_nz2060_sf', growth, cost)}",
        clone=dict(keep_solution=False, shift_first_model_year=2030),
        glb_co2_year=_GLB_CO2_HOLD_YEAR,
        glb_co2_value=_GLB_CO2_VALUE,
    )

    name = wf.add_step(
        "nz2060_acc_sf added",
        "nz2060_sf added",
        add_anchor,
        target=f"{url}{_with_sens_suffix('chn_nz2060_acc_sf', growth, cost)}",
        stage="acc",
        clone=dict(keep_solution=False),
    )

    # Then "{step} added" → solved → reported / generic reported
    for scen in _scen_all:
        step = scen.removeprefix("chn_")
        wf.add_step(f"{step} solved", f"{step} added", solve)
        wf.add_step(f"{step} reported", f"{step} solved", report)
        wf.add_step(f"{step} generic reported", f"{step} solved", generic_flow)

    wf.add_step("sensitivity solved", "sensitivity added", solve)
    wf.add_step("sensitivity reported", "sensitivity solved", report)
    wf.add_step("sensitivity generic reported", "sensitivity solved", generic_flow)

    return wf
