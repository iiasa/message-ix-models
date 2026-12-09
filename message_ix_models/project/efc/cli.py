"""Command-line tools specific to EFC scenarios."""

import logging
import re
from pathlib import Path

import click

from message_ix_models.util.click import common_params

log = logging.getLogger(__name__)

# Define a command-line option for EFC scenarios
_SCENARIO = click.Option(
    ["--scenario", "efc_scenario"],
    default="baseline",
    help="The scenario ID of the specific step in the EFC workflow.",
)


# Define a Click command group for EFC-related commands
@click.group("efc", params=[_SCENARIO])
@click.pass_obj
def cli(context, efc_scenario):
    """MESSAGEix EFC scenarios."""
    # Store the scenario in the context for use in commands
    context.efc_scenario = efc_scenario
    pass


# Define run command
@cli.command("run")
@common_params("dry_run")
@click.option("--from", "truncate_step", help="Run workflow from this step.")
@click.option(
    "--growth",
    "sens_growth",
    type=click.Choice(["hig", "mid", "lo"], case_sensitive=False),
    default="mid",
    show_default=True,
    help="Sensitivity growth level for the single 'sensitivity added' step.",
)
@click.option(
    "--cost",
    "sens_cost",
    type=click.Choice(["hi", "mid", "lo"], case_sensitive=False),
    default="mid",
    show_default=True,
    help="Sensitivity cost level for the single 'sensitivity added' step.",
)
@click.option(
    "--nh3-fix/--no-nh3-fix",
    "nh3_fix",
    default=True,
    show_default=True,
    help="Correct biomass ammonia and revise electrolytic ammonia after the "
    "hydrogen build.",
)
@click.argument("target_step", metavar="TARGET")
@click.pass_obj
def run(context, truncate_step, target_step, sens_growth, sens_cost, nh3_fix):
    """Run the EFC workflow up to step TARGET.

    --from is interpreted as a regular expression, and the workflow is truncated at
    every point matching this expression.

    --growth / --cost select the sensitivity variant inserted between baseline and
    baseline_sf (default mid/mid). Scenario names become
    ``chn_baseline_growth_*_cost_*``, ``chn_baseline_sf_growth_*_cost_*``, etc.

    --no-nh3-fix leaves out the step "base_hydrogen nh3 fixed", which otherwise
    runs between "base_hydrogen added" and "base_hydrogen solved".
    """
    from . import workflow

    context.sens_growth = sens_growth.lower()
    context.sens_cost = sens_cost.lower()
    context.nh3_fix = nh3_fix
    wf = workflow.generate(context)

    # Compile the regular expression for truncating the workflow
    try:
        expr = re.compile(truncate_step.replace("\\", ""))
    except AttributeError:
        pass  # truncate_step is None
    else:
        # Truncate the workflow at steps matching the expression
        for step in filter(expr.fullmatch, wf.keys()):
            log.info(f"Truncate workflow at {step!r}")
            wf.truncate(step)

    # Compile the regular expression for the target step
    target_expr = re.compile(target_step)
    target_steps = sorted(filter(lambda k: target_expr.fullmatch(k), wf.keys()))
    if len(target_steps) > 1:
        # If multiple target steps match, create a composite target
        target_step = "cli-targets"
        wf.add(target_step, target_steps)

    log.info(f"Execute workflow:\n{wf.describe(target_step)}")

    # If dry_run is enabled, visualize the workflow instead of executing it
    if context.dry_run:
        path = context.get_local_path("efc_workflow.svg")
        wf.visualize(str(path), rankdir="LR")
        log.info(f"Workflow diagram written to {path}")
        return

    # Run the workflow up to the specified target step
    wf.run(target_step)


@cli.command("levelised-cost")
@click.option("--commodity", required=True, help="Product commodity, e.g. NH3.")
@click.option("--level", required=True, help="Product level, e.g. secondary_material.")
@click.option("--node", default="R12_CHN", show_default=True)
@click.option(
    "--year",
    "years",
    type=int,
    multiple=True,
    required=True,
    help="Period to cost; repeatable.",
)
@click.option(
    "--unit",
    required=True,
    help=(
        "Cost unit with its currency year: model costs per t for products in Mt, "
        "per kWa in GWa; MESSAGEix-GLOBIOM costs are in 2005 USD (USD2005/t)."
    ),
)
@click.option(
    "--out",
    "out_dir",
    type=click.Path(path_type=Path),
    default=None,
    help="Output folder; default: the local data path.",
)
@click.pass_obj
def levelised_cost(context, commodity, level, node, years, unit, out_dir):
    """Single-period levelised cost of each technology producing a commodity.

    Costs a plant built and run in each --year at that period's shadow prices; not a
    lifetime cost. Give the solved scenario with --url, including its version (the
    group's --scenario option is not used), for example:

    \b
    mix-models --url "ixmp://message-jdbc-pg/MODEL/SCENARIO#3" efc levelised-cost \\
      --commodity NH3 --level secondary_material --year 2030 --unit "USD2005/t NH3"

    The scenario is read without being checked out. Writes a CSV and a figure; see
    message_ix_models.project.efc.levelised_cost for how to read them.
    """
    import ixmp

    from . import levelised_cost as lc

    info = context.core.scenario_info
    if info.get("version") is None:
        raise click.UsageError("--url must name the scenario version (…#VERSION)")
    mp = ixmp.Platform(**context.core.platform_info)
    try:
        scen = lc.open_readonly(mp, info["model"], info["scenario"], info["version"])
        years = sorted(set(years))
        data = lc.load(scen, commodity, level, node, years)
    finally:
        mp.close_db()

    table = lc.cost_table(data, commodity, level, node, years, unit)
    out_dir = out_dir or context.get_local_path("efc", "levelised_cost")
    stem = (
        f"{info['model']}_{info['scenario']}_v{info['version']}"
        f"_{commodity}_{level}_{node}"
    )
    out_dir.mkdir(parents=True, exist_ok=True)
    table.to_csv(out_dir / f"{stem}.csv", index=False)
    log.info(f"Wrote {out_dir / stem}.csv")
    if table["gross"].isna().all():
        log.warning("No technology could be costed; no figure written")
        return
    lc.plot(
        table,
        f"Single-period levelised cost of {commodity}@{level} in {node}, "
        f"{info['scenario']} v{info['version']}",
        unit,
        out_dir / f"{stem}.png",
    )
    log.info(f"Wrote {out_dir / stem}.png")
