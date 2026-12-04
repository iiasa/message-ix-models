"""Command-line tools specific to EFC scenarios."""

import logging
import re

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
