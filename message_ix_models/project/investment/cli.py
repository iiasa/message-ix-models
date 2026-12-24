"""Command-line tools specific to adding CoC (Cost of Capital) to the MESSAGE model."""

import logging
import re
from pathlib import Path

import click

from message_ix_models.util.click import common_params

log = logging.getLogger(__name__)

# Define a command-line option for coc scenarios
_SCENARIO = click.Option(
    ["--scenario", "coc_scenario"],
    default="baseline",
    help="The scenario ID of the specific step in the coc workflow.",
)


# Define a Click command group for coc-related commands
@click.group("coc", params=[_SCENARIO])
@click.pass_obj
def cli(context, coc_scenario):
    """Runs with cost of capital in MESSAGE."""
    # Store the scenario in the context for use in commands
    context.coc = coc_scenario
    pass


def _ensure_platform(context):
    """Use --platform if given, otherwise default to the local ixmp database."""
    from .data import platform_name_from_context

    name = platform_name_from_context(context)
    context.platform_info["name"] = name
    return name


# Define run command
@cli.command("run")
@common_params("dry_run")
@click.option("--from", "truncate_step", help="Run workflow from this step.")
@click.argument("target_step", metavar="TARGET")
@click.pass_obj
def run(context, truncate_step, target_step):
    """Run the coc workflow up to step TARGET.

    --from is interpreted as a regular expression, and the workflow is truncated at
    every point matching this expression.
    """
    from . import workflow

    _ensure_platform(context)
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
        path = context.get_local_path("coc-workflow.svg")
        wf.visualize(str(path))
        log.info(f"Workflow diagram written to {path}")
        return

    # Run the workflow up to the specified target step
    wf.run(target_step)


@cli.command("import")
@click.argument(
    "xlsx_dir",
    type=click.Path(exists=True, file_okay=False, path_type=Path),
)
@click.pass_obj
def import_xlsx(context, xlsx_dir: Path):
    """Import the five SSP starting scenarios from Excel files.

    XLSX_DIR must contain ssp1_1000f.xlsx … ssp5_1000f.xlsx.
    """
    import message_ix

    from .data import SCEN_NAMES, STARTING_SCENARIO_XLSX, model_name_from_context

    platform_name = _ensure_platform(context)
    model_name = model_name_from_context(context)
    mp = context.get_platform()

    mapped = {
        name: STARTING_SCENARIO_XLSX.get(name) or f"{name}.xlsx" for name in SCEN_NAMES
    }
    missing = [
        name for name, filename in mapped.items() if not (xlsx_dir / filename).exists()
    ]
    if missing:
        raise click.ClickException(
            "Missing scenario Excel files in "
            f"{xlsx_dir}: "
            + ", ".join(f"{mapped[name]} → {name}" for name in missing)
        )

    existing = set()
    try:
        listed = mp.scenario_list(model=model_name, default=False)
        if len(listed):
            existing = set(listed["scenario"].astype(str))
    except Exception as exc:
        log.warning(f"Could not list existing scenarios: {exc}")

    for scen_name, filename in mapped.items():
        path = xlsx_dir / filename
        if scen_name in existing:
            log.info(
                f"Skip {model_name}/{scen_name}: already on platform "
                f"{platform_name!r}."
            )
            continue

        log.info(f"Import {path.name} → {platform_name}/{model_name}/{scen_name}")
        scen = message_ix.Scenario(
            mp,
            model_name,
            scen_name,
            version="new",
            annotation="Imported from Excel for the CoC workflow",
        )
        scen.read_excel(path, add_units=True, init_items=True)
        scen.commit(f"Import {scen_name} from {path.name}")
        scen.set_as_default()
        log.info(f"Imported {scen.url}")


@cli.command("check")
@click.pass_obj
def check(context):
    """Check local platform, starting scenarios, and required input files."""
    from .data import (
        SCEN_NAMES,
        investment_data_dir,
        missing_input_files,
        model_name_from_context,
    )

    platform_name = _ensure_platform(context)
    model_name = model_name_from_context(context)
    click.echo(f"Platform: {platform_name}")
    click.echo(f"Model:    {model_name}")
    click.echo(f"Data dir: {investment_data_dir()}")

    missing = missing_input_files()
    if missing:
        click.echo("Missing input files:")
        for name in missing:
            click.echo(f"  - {name}")
    else:
        click.echo("All required input files were found.")

    mp = context.get_platform()
    present = set()
    try:
        listed = mp.scenario_list(model=model_name, default=False)
        if len(listed):
            present = set(listed["scenario"].astype(str))
    except ValueError:
        # ixmp raises if the model name is not yet registered on the platform.
        present = set()
    click.echo("Starting scenarios:")
    for name in SCEN_NAMES:
        status = "found" if name in present else "MISSING"
        click.echo(f"  - {name}: {status}")
