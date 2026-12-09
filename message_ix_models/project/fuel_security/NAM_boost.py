# -*- coding: utf-8 -*-
"""
Add NAM export boost sensitivities
"""
# Import packages
from typing import Any

import logging
import numpy as np
import pandas as pd
import ixmp
from ixmp import Platform
import message_ix
from itertools import product

# Import packages
from message_ix_models.tools.bilateralize.prepare_edit import *
from message_ix_models.tools.bilateralize.bare_to_scenario import *
from message_ix_models.tools.bilateralize.load_and_solve import *
from message_ix_models.project.fuel_security.gdx_cleanup import delete_gdx
from message_ix_models.project.fuel_security.lt_contracts import remove_contract_bounds
from message_ix_models.tools.bilateralize.utils import load_config

import os

def boosted_trade_technologies() -> list[str]:
    """Trade technologies covered by the NAM boost, from config.yaml (nam_boost)."""
    config, _ = load_config(project_name = 'fuel_security', config_name = 'config.yaml')
    return list(config['nam_boost']['technologies'])


def boosted_export_outputs(scenario: message_ix.Scenario,
                           exporters: list[str],
                           importers: list[str],
                           trade_technologies: list[str]) -> pd.DataFrame:
    """Trade-level output rows of exports of `trade_technologies` from `exporters` to `importers`.

    Export technologies are named <trade_technology>_exp_<importer suffix> and have a
    single output row at the trade level, with node_dest = importer (see
    bilateralize.prepare_edit.build_output), so each row is one unit of exports.
    """
    export_technologies = [f"{t}_exp_{j.split('_')[-1].lower()}"
                           for t in trade_technologies for j in importers]
    out = scenario.par("output", filters = {"node_loc": exporters,
                                            "node_dest": importers,
                                            "technology": export_technologies})
    out = out[out["unit"] == "GWa"]
    return out


def run_nam_boost_scenario(base_scenario: message_ix.Scenario,
                           bound_level_ej: float,
                           bound_year: int = 2030,
                           bound_exporters: list = ['R12_NAM'],
                           bound_importers: list = ['R12_EEU', 'R12_WEU'],
                           solve_scenario: bool = True) -> message_ix.Scenario:
    """Clone `base_scenario`, apply a NAM export boost, and solve.

    Args:
        base_scenario: Already-solved scenario to boost (e.g. a bilateralized or
            FSU-restricted fuel_security scenario).
        bound_level_ej: Floor, in EJ, on total exports of the trade technologies
            listed under nam_boost in config.yaml from `bound_exporters` to
            `bound_importers` in `bound_year`. This is a total, not an increment
            over the base.
        solve_scenario: Whether to solve the resulting scenario.

    Returns:
        The cloned, boosted (and, if `solve_scenario`, solved) scenario.
    """
    bound_level = bound_level_ej * 31.71 # approximation of EJ to GWa

    target_scenario_name = f"{base_scenario.scenario}_NAM{bound_level_ej}EJ"
    target_scenario = base_scenario.clone('fuel_security', target_scenario_name, keep_solution = False)
    target_scenario.set_as_default()

    # Aggregate exports for bounds: copy each export output row to a tracking commodity
    outputdf = boosted_export_outputs(base_scenario, bound_exporters, bound_importers,
                                      boosted_trade_technologies())
    bound_technologies = sorted(outputdf['technology'].unique())
    import_technologies = sorted({t.rsplit("_exp_", 1)[0] + "_imp" for t in bound_technologies})
    print(f"...boosted export technologies: {bound_technologies}")

    outputdf['node_dest'] = "R12_GLB"
    outputdf['commodity'] = "tracked_imports"
    outputdf['level'] = "imports_input"
    outputdf['unit'] = "GWa"

    # import_tracking has no capacity, so one row per year with year_vtg == year_act
    years = sorted(outputdf['year_act'].unique())

    inputdf = message_ix.make_df(
                "input",
                node_origin = "R12_GLB",
                node_loc = "R12_GLB",
                technology = "import_tracking",
                commodity = "tracked_imports",
                level = "imports_input",
                unit = "GWa",
                year_vtg = years,
                year_act = years,
                mode = "M1",
                time = "year", time_origin = "year",
                value = 1)

    outputdf2 = message_ix.make_df(
                    "output",
                    node_dest = "R12_GLB",
                    node_loc = "R12_GLB",
                    technology = "import_tracking",
                    commodity = "tracked_imports",
                    level = "imports_output",
                    unit = "GWa",
                    year_vtg = years,
                    year_act = years,
                    mode = "M1",
                    time = "year", time_dest = "year",
                    value = 1)

    outputdf = pd.concat([outputdf, outputdf2])

    with target_scenario.transact("Add sets"):
        target_scenario.add_set('commodity', 'tracked_imports')
        target_scenario.add_set('level', ['imports_input', 'imports_output'])
        target_scenario.add_set('technology', 'import_tracking')

    with target_scenario.transact("Aggregate tracked imports"):
        target_scenario.add_par('output', outputdf)
        target_scenario.add_par('input', inputdf)

    # Add activity bounds
    bounddf = message_ix.make_df(
                "bound_activity_lo",
                node_loc = "R12_GLB",
                technology = "import_tracking",
                value = bound_level,
                year_act = bound_year,
                mode = 'M1',
                time = 'year',
                unit = 'GWa')

    with target_scenario.transact('Add activity bound'):
        target_scenario.add_par('bound_activity_lo', bounddf)

    # Shock supersedes long-term contract bounds on boosted NAM exports in the bound year
    remove_contract_bounds(
        target_scenario,
        pd.DataFrame(product(bound_exporters, bound_technologies, [bound_year]),
                     columns=["node_loc", "technology", "year_act"]),
    )

    # Remove activity constraints on targeted technologies
    with target_scenario.transact("Remove activity constraints on target exporters in specified year"):
         for par in ["growth_activity_up", "initial_activity_up",
                     "growth_activity_lo", "initial_activity_lo"]:
             basepar = target_scenario.par(par, filters = {"technology": bound_technologies,
             #                                              "node_loc": bound_exporters,
                                                            "year_act": bound_year})
             if len(basepar) != 0:
                 print(f"...{par}")
                 target_scenario.remove_par(par, basepar)

    # Remove activity constraints on the importers' import technologies in the bound
    # year, so WEU/EEU can take in the boosted volumes
    with target_scenario.transact("Remove activity constraints on target importers in specified year"):
         for par in ["growth_activity_up", "initial_activity_up",
                     "growth_activity_lo", "initial_activity_lo"]:
             basepar = target_scenario.par(par, filters = {"technology": import_technologies,
                                                           "node_loc": bound_importers,
                                                           "year_act": bound_year})
             if len(basepar) != 0:
                 print(f"...{par} (importers)")
                 target_scenario.remove_par(par, basepar)

    # Adjust low constraints (allow steeper decline) for targeted technologies (except bound year)
    with target_scenario.transact("Adjust lo activity constraints on target tec"):
         for par in ["growth_activity_lo"]:
             basepar = target_scenario.par(par, filters = {"technology": bound_technologies})
             adjpar = basepar.copy()
             adjpar['value'] *= 4 # slack

             if len(basepar) != 0:
                 print(f"...{par}")
                 target_scenario.remove_par(par, basepar)
                 target_scenario.add_par(par, adjpar)

    if solve_scenario == True:
        target_scenario.solve(quiet=False, model="MESSAGE",
                              solve_options={"lpmethod": "4", "scaind": "1", "solutiontype": "1", "threads": "8",
                                             "numericalemphasis":"1", "baralg":"1"},
                              gams_args=["--foresight=15", "--clean_tol=1e-10", "--myopic_fix_tol=1e-3"],
                              equ_list=["COMMODITY_BALANCE_GT"],
                              check_solution = False)
        delete_gdx(target_scenario)

    return target_scenario
