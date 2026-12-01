"""Build MESSAGEix-Transport on a base model."""

import logging
from copy import copy
from functools import partial
from importlib import import_module
from operator import itemgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any

import genno
import pandas as pd
from genno import Computer, Key, KeyExistsError, Keys, quote
from ixmp.report.operator import data_for_quantity
from message_ix import Scenario

from message_ix_models import Context, ScenarioInfo
from message_ix_models.model import bare, build
from message_ix_models.model.structure import get_codelist
from message_ix_models.report import STAGE, add_plots
from message_ix_models.report.operator import summarize
from message_ix_models.util import (
    MappingAdapter,
    WildcardAdapter,
    either_dict_or_kwargs,
    minimum_version,
)
from message_ix_models.util._logging import mark_time
from message_ix_models.util.genno import Collector
from message_ix_models.util.graphviz import HAS_GRAPHVIZ

from . import Config, plot
from . import key as K
from .data import LABEL_SUBS
from .structure import get_commodity_groups, get_technology_groups

if TYPE_CHECKING:
    from typing import TypedDict

    from genno.types import KeyLike

    from message_ix_models.tools.exo_data import ExoDataSource

    AddTasksKw = TypedDict("AddTasksKw", {"context": Context, "strict": bool})


log = logging.getLogger(__name__)

#: Key for a task that computes all transport data and adds it to the scenario.
TARGET = "add transport data"


def add_debug(c: Computer) -> None:
    """Add tasks for debugging the build."""

    context: Context = c.graph["context"]
    config: Config = context.transport

    # Path to output file
    if config.with_scenario and config.with_solution:
        # Output to a directory corresponding to the Scenario URL
        label = c.graph["scenario"].url.replace("/", "_")
    else:
        # Output to a directory name constructed from settings
        # Remove ":" to be compatible with actions/upload-artifact
        ssp = str(config.ssp).replace(":", "_")
        label = f"{ssp}-{context.model.regions}-{context.model.years}"
    output_dir = context.get_local_path("transport", f"debug-{label}")
    output_dir.mkdir(exist_ok=True, parents=True)

    # Store in the config, but not at "output_dir" that is used by e.g. reporting
    c.graph["config"]["build debug dir"] = output_dir

    # FIXME Duplicated from base.prepare_reporter()
    e = Keys(iea="energy:n-y-product-flow:iea", cnlt="energy:c-nl-t:iea+0")
    e.fnp = Key(e.iea / "y")
    # Transform IEA EWEB data for comparison
    c.add(e.fnp[0], "select", e.iea, indexers=dict(y=2020), drop=True)
    c.add(e.fnp[1], "aggregate", e.fnp[0], "groups::iea to transport", keep=False)
    c.add(e.cnlt, "rename_dims", e.fnp[1], quote(dict(flow="t", n="nl", product="c")))

    # Write some intermediate calculations from the build process to file
    k_debug = copy(K.debug)  # Make a copy so the original does not collect .generated
    for i, (k, stem) in enumerate(
        (
            (K.gdp_cap, "gdp-ppp-cap"),
            (K.pdt_nyt, "pdt"),
            (K.pdt_nyt + "capita+post", "pdt-cap"),
            (K.ms, "mode-share"),
            (e.fnp[0], "energy-iea-0"),
            (e.cnlt, "energy-iea-1"),
        )
    ):
        c.add(k_debug[i], "write_report_debug", k, output_dir.joinpath(f"{stem}.csv"))

    add_plots(c, plot, k_debug["plot"], stage=STAGE.BUILD, single=True)

    # Also generate these debugging outputs when building the scenario
    def _summarize(*args):
        """Summarize the arguments, but return only an empty :class:`dict`."""
        log.info("\n" + summarize(args))
        return {}

    c.add(k_debug, _summarize, *k_debug.generated)
    add_parameter_data("debug", _summarize, *k_debug.generated)


#: Collect parameter data from all transport modules at "transport::build+ixmp".
add_parameter_data = Collector("transport::build+ixmp", "add {}".format)


def debug_multi(context: Context, *paths: Path) -> None:
    """Generate plots comparing data from multiple build debug directories."""
    if isinstance(paths[0], Scenario):
        # Workflow was called with --from="…", so paths from the previous step are not
        # available; try to guess
        paths = sorted(
            filter(
                Path.is_dir, context.get_local_path("transport").glob("debug-ICONICS_*")
            )
        )

    c = Computer(config={"build debug dir": paths[0].parent})
    c.require_compat("message_ix_models.report.operator")

    add_plots(c, plot, "debug multi", stage=STAGE.BUILD, single=False)

    c.get("debug multi")


def add_exogenous_data(c: Computer, info: ScenarioInfo) -> None:
    """Add exogenous data to `c` that mocks data coming from an actual Scenario.

    The specific quantities added include:

    - ``GDP:n-y``, from GEA, SSP, or SHAPE data; see :func:`.gdp_pop`.
    - ``PRICE_COMMODITY:n-c-y``, currently mocked based on the shape of ``GDP:n-y``
      using :func:`.dummy_prices`.

      .. todo:: Add an external data source.

    - ``MERtoPPP:n-y``, from :file:`mer-to-ppp.csv`. If ``context.model.regions`` is
      “R14”, data are adapted from R11 using :obj:`.adapt_R11_R14`.
    - All of the :class:`ExoDataSource` subclasses from :mod:`.transport.data`, via
      their :meth:`~.ExoDataSource.add_tasks` methods.

    See also
    --------
    :doc:`/reference/model/transport/input`
    """
    from message_ix_models.project.advance.data import ADVANCE
    from message_ix_models.project.ssp import SSP_2017, SSP_2024
    from message_ix_models.project.ssp.data import SSPOriginal, SSPUpdate
    from message_ix_models.tools.gains import EmissionFactor
    from message_ix_models.tools.iea.web import IEA_EWEB, TRANSFORM
    from message_ix_models.util.sdmx import Dataflow

    from . import data

    # Added keys
    keys = {}

    context = c.graph["context"]
    config: "Config" = c.graph["config"]["transport"]
    nodes = context.model.regions

    # Common arguments for ExoDataSource.add_tasks(…): context and strict
    cs: "AddTasksKw" = dict(context=context, strict=False)

    # Identify appropriate source keyword arguments for loading GDP and population data
    if config.ssp in SSP_2017:
        cls: type["ExoDataSource"] = SSPOriginal
        source_kw: tuple[dict[str, Any], ...] = (
            dict(measure="GDP", model="IIASA GDP"),
            dict(measure="POP", model="IIASA GDP"),
        )
    elif config.ssp in SSP_2024:
        cls, r = SSPUpdate, dict(release="3.2.beta")
        source_kw = (
            dict(
                measure="GDP",
                # model="IIASA GDP 2023",  # with release="3.1"
                model="OECD ENV-Growth 2025",  # with release="3.2.beta"
                unit="billion USD_2017/yr",
            )
            | r,
            dict(measure="POP") | r,
        )

    for kw in source_kw:
        keys[kw["measure"]] = cls.add_tasks(c, source=config.ssp.urn, **kw, **cs)

    # Miscellaneous input data flows
    kw = dict(nodes=nodes)
    data.ActivityVehicle.add_tasks(c, **kw, **cs)
    data.CapShareT.add_tasks(c, **kw, **cs)
    data.IEA_Future_of_Trucks.add_tasks(c, measure=1, **cs)
    data.IEA_Future_of_Trucks.add_tasks(c, measure=2, **cs)
    data.InputVehicle.add_tasks(c, **kw, **cs)
    data.Lifetime.add_tasks(c, **kw, **cs)
    data.LoadFactorF.add_tasks(c, **kw, **cs)

    kw.update(config=config)
    data.InvestmentCost.add_tasks(c, **kw, **cs)
    data.LoadFactorLDV.add_tasks(c, **kw, **cs)

    # Add data for MERtoPPP
    kw = dict(measure="MERtoPPP", nodes=nodes)
    data.MERtoPPP.add_tasks(c, **kw, **cs)

    # Add GAINS emission factor data
    s = LABEL_SUBS["E"](config.label)
    kw = dict(nodes=nodes, scenario=s, variant="L" if s != "SSP3" else "M")
    setattr(K.exo, "emission_factor", EmissionFactor.add_tasks(c, **kw, **cs)[0])

    # Add IEA Extended World Energy Balances data; select only the flows related to
    # transport
    kw = dict(provider="IEA", edition="2024", regions=nodes)
    if context.model.regions == "R12":
        kw.update(flow=data.IEA_EWEB_FLOW, transform=TRANSFORM.B | TRANSFORM.C)
    IEA_EWEB.add_tasks(c, **kw, **cs)

    # Add ADVANCE data
    adv_common = dict(model="MESSAGE", scenario="ADV3TRAr2_Base", aggregate=False)
    for n, m, u in (
        ("pdt ldv", "Transport|Service demand|Road|Passenger|LDV", "Gp km / a"),
        ("fv", "Transport|Service demand|Road|Freight", "Gt km"),
    ):
        # Add the base data
        kw = adv_common | dict(measure=m, name=f"advance {n}")
        keys_advance = ADVANCE.add_tasks(c, **kw, **cs)
        # Broadcast to R12
        c.add(f"{n}:n:advance", "broadcast_advance", keys_advance[0], "y0", "config")

    # Alias for other computations which expect the upper-case name
    c.add("MERtoPPP:n-y", "mertoppp:n-y")

    # FIXME Ensure the latter case for a simulated solution
    # if key.GDP in c:
    if False:
        pass  # Solved scenario that already has this key
    else:
        c.add(K.GDP, keys["GDP"][0])

    # Ensure correct units
    c.add(K.pop, "mul", "pop:n-y", genno.Quantity(1.0, units="passenger"))

    # FIXME Adjust to derive PRICE_COMMODITY c=transport from solved scenario with
    #       MESSAGEix-Transport detail, then uncomment the following line
    # if key.price.base - "transport" in c:
    if False:
        # Alias PRICE_COMMODITY:… to PRICE_COMMODITY:*:transport, e.g. solved scenario
        # that already has this key
        c.add(K.price[0], K.price.base - "transport")
    else:
        # Not solved scenario → dummy prices
        c.add(K.price[0], "dummy_prices", keys["GDP"][0], sums=True)

    # Data from files

    # Identify the mode-share file according to the config setting
    # TODO Transfer this to a MultiFile subclass in .transport.data; select path based
    #      on .project.transport_futures values in Config.project_scenario_code.
    Dataflow(
        module=__name__,
        key="mode share:n-t:exo",
        path=("mode-share", config.mode_share),
        name="Reference (base year) mode share",
        units="dimensionless",
        replace=True,
    )

    for _, f in filter(lambda x: x[1].intent & Dataflow.FLAG.IN, data.iter_files()):
        c.add("", f, context=context)


#: :mod:`genno` tasks for model structure information that are 'static'—that is, do not
#: change based on :class:`~.transport.config.Config` settings. See
#: :func:`add_structure`.
#:
#: These include:
#:
#: - :data:`TARGET`: call :func:`.add_par_data` with the collected and merged data
#:   from :any:`add_parameter_data`.
#: - :data:`key.report.all`: same, but for reporting.
#: - ``info``: :attr:`transport.Config.base_model_info
#:   <transport.config.Config.base_model_info>`, an instance of :class:`.ScenarioInfo`.
#: - ``transport info``: the logical union of
#:   :attr:`~.transport.config.Config.base_model_info` and the :attr:`.Spec.add` member
#:   of :attr:`Config.spec <.transport.config.Config.spec>`. This includes
#:   all set elements that will be present in the build model.
#: - ``dry_run``: :attr:`.Config.dry_run`.
#: - ``e::codelist``: :func:`.get_codelist` for :ref:`emission-yaml`.
#: - ``groups::iea to transport``, ``groups::transport to iea``, ``indexers::iea to
#:   transport``: the 3 outputs of :func:`.groups_iea_eweb`, for use with IEA Extended
#:   World Energy Balances data.
#: - ``n::ex world``: |n| as :class:`list` of :class:`str`, excluding "World". See
#:   :func:`.nodes_ex_world`.
#: - ``n::ex world+code``: |n| as :class:`list`` of :class:`.Code`, excluding "World".
#: - ``n:n:ex world``: a 1-dimensional :class:`.Quantity` for broadcasting (values all
#:   1).
#: - ``nl::world agg``: :class:`dict` mapping to aggregate "World" from individual |n|.
#:   See :func:`.nodes_world_agg`.
STRUCTURE_STATIC: tuple[tuple, ...] = (
    (TARGET, "add_par_data", "scenario", add_parameter_data.target, "dry_run"),
    (K.report.all, "summarize"),
    (
        "transport info",
        lambda c: c.transport.base_model_info | c.transport.spec.add,
        "context",
    ),
    (
        K.demand_base,
        partial(data_for_quantity, "par", "demand", "value"),
        "scenario",
        "config",
    ),
    ("dry_run", lambda c: c.core.dry_run, "context"),
    ("e::codelist", partial(get_codelist, "emission")),
    ("groups::iea eweb", "groups_iea_eweb", K.t),
    ("groups::iea to transport", itemgetter(0), "groups::iea eweb"),
    ("groups::transport to iea", itemgetter(1), "groups::iea eweb"),
    ("indexers::iea to transport", itemgetter(2), "groups::iea eweb"),
    (K.coord.scenario, "indexer_scenario", "config"),
    ("indexers::usage", "indexers_usage", K.t),
    (K.n, "nodes_ex_world", "n"),
    ("n:n:ex world", lambda n: genno.Quantity([1.0] * len(n), coords={"n": n}), K.n),
    ("n::ex world+code", "nodes_ex_world", "nodes"),
    ("nl::world agg", "nodes_world_agg", "config"),
    ("scenario::all", "scenario_codes", "config"),
    (K.coord.y_0, lambda y0: dict(y=[y0]), "y0"),
    (K.coord.y_0_drop, lambda y0: dict(y=y0), "y0"),
    (K.coord.y_to_y0, lambda Y, y0: dict(y=[y for y in Y if y <= y0]), "y", "y0"),
    (K.coord.yv_1plus, lambda Y, y0: dict(yv=[y for y in Y if y > y0]), "y", "y0"),
    (K.coord.yv_hist, lambda Y, y0: dict(yv=[y for y in Y if y < y0]), "y", "y0"),
    # Duration_period up to and including y0
    ("duration_period:y:to y0", "select", "duration_period:y", K.coord.y_to_y0),
    # Groups for aggregating annual to period data
    (K.agg.y_annual, "groups_y_annual", "duration_period:y"),
)


def add_structure(c: Computer) -> None:
    """Add tasks to `c` for structures required by :mod:`.transport.build`.

    These include:

    - ``info``: :class:`.transport.Config.base_model_info`.
    - Tasks added by :func:`structure_from_scenarioinfo`.
    - All tasks from :data:`STRUCTURE_STATIC`.
    - ``c::transport``: the |c| set of the :attr:`~.Spec.add` member of
      :attr:`Config.spec <.transport.config.Config.spec>`, transport commodities to be
      added.
    - ``c::transport+base``: all |c| that will be present in the build model
    - ``cg``: "consumer group" set elements.
    - ``indexers:cg``: ``cg`` as indexers.
    - ``nodes``: |n| in the base model.
    - ``t::transport``: all transport |t| to be added, :class:`list`.
    - ``t::transport agg``: :class:`dict` mapping "t" to the output of
      :func:`.get_technology_groups`. For use with operators like 'aggregate', 'select',
      etc.
    - ``t::transport all``: :class:`dict` mapping "t" to ``t::transport``.
      .. todo:: Choose a more informative key.
    - ``t::transport modes``: :attr:`Config.demand_modes
      <.transport.config.Config.demand_modes>`.
    - ``t::transport modes 0``: :class:`dict` mapping "t" to the keys only from
      ``t::transport agg``. Use with 'aggregate' to produce the sum across modes,
      including "non-LDV".
    - ``t::transport modes 1``: same as ``t::transport modes 0`` except excluding
      "non-ldv".
    - ``t::P RAIL`` etc.: transport |t| in the "P RAIL" mode/group as :class:`list` of
      :class:`str`. See :func:`.get_technology_groups`.
    - ``t::transport RAIL`` etc.: :class:`dict` mapping "t" to the elements of
      ``t::RAIL``.
    - All of the keys in :data:`.bcast_tcl` and :data:`.bcast_y`.
    """
    from ixmp.report import configure

    from .operator import broadcast_t_c_l, broadcast_y_yv_ya

    # Retrieve configuration and other information
    config: "Config" = c.graph["context"].transport  # .model.transport.Config object
    info = config.base_model_info  # ScenarioInfo describing the base scenario
    spec = config.spec  # Specification for MESSAGEix-Transport structure to be built
    c_groups = get_commodity_groups(spec)  # Commodity groups/hierarchy
    t_groups = get_technology_groups(spec)  # Technology groups/hierarchy

    # Update RENAME_DIMS with transport-specific concepts/dimensions. This allows to use
    # genno.operator.load_file(…, dims=RENAME_DIMS) in add_exogenous_data()
    # TODO Read from a concept scheme or list of dimensions
    configure(
        rename_dims={
            "area_type": "area_type",
            "attitude": "attitude",
            "census_division": "census_division",
            "consumer_group": "cg",
            "driver_type": "driver_type",
            "vehicle_class": "vehicle_class",
        }
    )

    # Retrieve the base model's ScenarioInfo from transport Config instance
    c.add("info", lambda c: c.transport.base_model_info, "context")

    # Structure from the base model's ScenarioInfo
    structure_from_scenarioinfo(c, "info")

    # Assemble a queue of tasks; first, `static` tasks
    tasks: list[tuple] = list(STRUCTURE_STATIC)

    # Commodity and technology coordinates
    for name, groups in ("commodity", c_groups), ("technology", t_groups):
        dim = name[0]  # Dimension short ID ← first letter of set name
        # Reference existing keys from .key module
        k0 = Keys(
            list=getattr(K, dim), agg=getattr(K.agg, dim), coord=getattr(K.coord, dim)
        )

        # 1. Flat list of all Codes.
        # 2. Coordinates: dimension ID as the top-level key, then list of str.
        # 3. Aggregator: dimension ID as the top-level key, then all groups.
        # 4. Groups as top-level keys.
        tasks += [
            (k0.list, quote(spec.add.set[name])),
            (k0.coord, quote({dim: groups["_T"]})),
            (k0.agg, quote({dim: groups})),
            (f"groups:{dim}:T", quote(groups)),
        ]

        # Each group individually
        for group_id, members in groups.items():
            # Flat list of members as Codes
            codes = sorted(filter(members.__contains__, spec.add.set[name]))
            tasks.append((k0.list[group_id], quote(codes)))
            # Coordinates
            tasks.append((k0.coord[group_id], quote({dim: members})))

    # Single 'dynamic' tasks based on config, info, spec, and/or t_groups
    tasks += [
        # Convert to str to avoid TypeError in broadcast_wildcard → sorted()
        # TODO Remove once sdmx.model.common.Code is sortable with str
        (
            "c::transport+base",
            quote(list(map(str, spec.add.set["commodity"] + info.set["commodity"]))),
        ),
        (
            "c::transport wildcard",
            lambda coords: WildcardAdapter("c", coords),
            "c::transport+base",
        ),
        ("cg", quote(spec.add.set["consumer_group"])),
        ("indexers:cg", spec.add.set["consumer_group indexers"]),
        ("nodes", quote(info.set["node"])),
        (K.t_modes, quote(config.demand_modes)),
        ("t::transport modes 0", quote(dict(t=list(t_groups.keys())))),
        (
            "t::transport modes 1",
            quote(dict(t=list(filter(lambda k: k != "non-ldv", t_groups.keys())))),
        ),
    ]

    # Multiple static and dynamic tasks generated in loops etc.
    # Coordinates for "select" based on .Config.label
    tasks.extend(
        (
            getattr(K.coord, f"scenario_label_{x}"),
            quote(dict(scenario=subs(config.label))),
        )
        for x, subs in LABEL_SUBS.items()
    )

    # Quantities for broadcasting (t,) to (t, c, l) dimensions
    tasks.extend(
        (
            getattr(K.bcast_tcl, kind),
            partial(broadcast_t_c_l, kind=kind, default_level="final"),
            K.t,
            "c::transport+base",
        )
        for kind in ("input", "output")
    )

    # Quantities for broadcasting y to (yv, ya)
    for k1, base, method in (
        (K.bcast_y.all, "y", "product"),  # All periods
        (K.bcast_y.model, K.y, "product"),  # Model periods only
        (K.bcast_y.no_vintage, K.y, "zip"),  # Model periods with no vintaging
    ):
        tasks.append((k1, partial(broadcast_y_yv_ya, method=method), base, base))

    # Change each task from single-tuple form to (args, kwargs) with strict=True.
    tasks = [(t, dict(strict=True)) for t in tasks]

    # Further task(s) with keyword argument(s)
    tasks.append(
        (
            (K.map_t, MappingAdapter.from_dicts, "groups:t:T"),
            dict(dims=("t",), on_missing="raise", strict=True),
        )
    )

    # Add all to the Computer, making 2 passes.
    c.add_queue(tasks, max_tries=2, fail="raise")


@minimum_version("genno 1.28")
def get_computer(
    context: Context,
    obj: Computer | None = None,
    *,
    visualize: bool = True,
    scenario: Scenario | None = None,
    options: dict | None = None,
) -> Computer:
    """Return a :class:`genno.Computer` set up for model-building computations.

    The returned computer contains:

    - Everything added by :func:`.add_structure`, :func:`.add_exogenous_data`, and
      :func:`.add_debug`.
    - For each module in :attr:`.transport.config.Config.modules`, everything added by
      the :py:`prepare_computer()` function in that module.
    - "context": a reference to `context`.
    - "scenario": a reference to `scenario`.

    Parameters
    ----------
    obj :
       If `obj` is an existing :class:`.Computer` (or subclass, such as
       :class`.Reporter`), tasks are added the existing tasks in its graph. Otherwise, a
       new Computer is created and populated.
    visualize :
       If :any:`True` (the default), a file :file:`transport/build.svg` is written in
       the local data directory with a visualization of task graph for :data:`TARGET`.
    options :
       Passed to :meth:`.transport.Config.from_context` *except* if the single key
       "config" is present: if so, the corresponding value **must** be an instance
       of :class:`.transport.Config`, and this is used directly.
    """
    from . import operator

    # Update .model.Config with the regions of a given scenario
    context.model.regions_from_scenario(scenario)

    # Ensure an instance of .transport.Config
    if options is not None and "config" in options:
        # Use an instance passed as a keyword argument
        config = context.transport = options.pop("config")
        if len(options):
            raise ValueError(
                "Both config=.transport.Config(...) and additional options={...}"
            )
    elif "transport" in context:
        # Retrieve the current .transport.Config. AttributeError if no instance exists.
        config = context.transport
    else:
        # Create a new instance using `kwargs`
        config = Config.from_context(context, options=options)

    # Structure information for the base model
    if scenario:
        # Retrieve structure information from an existing base model/`scenario`
        config.base_model_info = ScenarioInfo(scenario)

        config.with_scenario = True
        config.with_solution = scenario.has_solution()
    else:
        # Generate a Spec/ScenarioInfo for a non-existent base model/`scenario` as
        # described by `context`
        base_spec = bare.get_spec(context)
        config.base_model_info = base_spec["add"]

        config.with_scenario = config.with_solution = False

    # Ensure that members of e.g. base_model_info.set["commodity"] are Code objects with
    # their respective annotations
    config.base_model_info.substitute_codes()

    # Create a Computer
    c = obj or Computer()

    # Require modules with operators
    c.require_compat("ixmp.report.operator")
    c.require_compat("message_ix.report.operator")
    c.require_compat("message_ix_models.report.operator")
    c.require_compat(operator)

    # Transfer data from `context` to "config" in the genno graph
    for k, v in {
        "regions": context.model.regions,
        "transport": context.transport,
        "data source": dict(),
        "output_dir": context.get_local_path(),
    }.items():
        c.graph["config"].setdefault(k, v)

    # Attach the context and scenario
    c.add("context", context)
    c.add("scenario", scenario)

    # Connect add_parameter_data to this Computer
    add_parameter_data.computer = c
    # Add structure-related tasks
    add_structure(c)
    # Add exogenous data
    add_exogenous_data(c, config.base_model_info)

    # For each module in transport.Config.modules, invoke the function
    # prepare_computer() to add further calculations
    for name in context.transport.modules:
        module = import_module(name if "." in name else f"..{name}", __name__)
        module.prepare_computer(c)

    # Add tasks for debugging the build
    add_debug(c)

    if visualize and HAS_GRAPHVIZ:
        path = context.get_local_path("transport", "build.svg")
        path.parent.mkdir(exist_ok=True)
        c.visualize(filename=path, key=TARGET, rankdir="LR")
        log.info(f"Visualization written to {path}")

    return c


def main(
    context: Context,
    scenario: Scenario,
    options: dict | None = None,
    **option_kwargs,
) -> Scenario:
    """Build MESSAGEix-Transport on `scenario`.

    Parameters
    ----------
    options :
        These (or `options_kwargs`) are passed to :func:`.get_computer`, *except* an
        optional key "dry_run", which is removed and used to update
        :attr:`.Config.dry_run`.

    See also
    --------
    add_data
    apply_spec
    get_spec
    """
    options = either_dict_or_kwargs("options", options, option_kwargs)

    # Remove the "dry_run" option, if any, and update `context`
    context.core.dry_run = options.pop("dry_run", context.core.dry_run)

    log.info("Configure MESSAGEix-Transport")
    mark_time()

    # Set up a Computer for input data calculations. This also:
    # - Creates a Config instance.
    # - Generates and stores context.transport.spec, i.e the specification of the
    #   MESSAGEix-Transport structure: required, added, and removed set items.
    # - Prepares the "add transport data" key used below.
    c = get_computer(context, scenario=scenario, options=options)

    if context.core.dry_run:
        print(c.get(K.debug))
        return scenario

    def _add_data(s, **kw) -> None:
        """Data-adding callback for :func:`.build.apply_spec`."""
        assert s is c.graph["scenario"]  # Ensure consistency
        # Compute all transport data and add it to the scenario
        result: int = c.get(TARGET)
        log.info(f"Added {result} total obs")

    # Apply the structural changes AND add the data
    log.info("Build MESSAGEix-Transport")
    build.apply_spec(scenario, context.transport.spec, data=_add_data, **options)

    # Required for time series data from genno reporting that is expected by legacy
    # reporting
    # TODO Include this in the spec, while not using it as a value for `node_loc`
    scenario.platform.add_region(f"{context.model.regions}_GLB", "region", "World")

    mark_time()

    scenario.set_as_default()
    log.info(f"Built {scenario.url} and set as default version")

    return scenario


def structure_from_scenarioinfo(c: Computer, info_key: "KeyLike") -> None:
    """Add tasks to `c` for structures based on :class:`.ScenarioInfo`.

    The following keys/tasks are added *only* if not already present in `c`. If, for
    instance, `c` is a :class:`.Reporter` prepared from an already-solved
    :class:`.Scenario`, the existing tasks referring to the Scenario contents are not
    changed. Otherwise, they are derived from a :class:`.ScenarioInfo` instance found
    at `info_key`:

    - ``n``: |n| as :class:`list` of :class:`str`.
    - ``y``: all |y| in the model, including historical periods.
    - ``cat_year``: simulated data structure for "cat_year" with at least 1 row
        :py:`("firstmodelyear", y0)`.
    - ``y::model``: |y| within the model horizon as :class:`list` of :class:`int`;
      the output of :func:`.report.operator.model_periods`.
    - ``y0``: the first model period, :class:`int`.
    - ``duration_period:y``: the output of :func:`.transport.operator.duration_period`.
    """
    for task in (
        ("n", lambda info: list(map(str, info.set["node"])), info_key),
        ("y", lambda info: info.set["year"], info_key),
        (
            "cat_year",
            lambda info: pd.DataFrame(
                [["firstmodelyear", info.y0]], columns=["type_year", "year"]
            ),
            info_key,
        ),
        (K.y, "model_periods", "y", "cat_year"),
        ("y0", itemgetter(0), K.y),
        # Convert duration_period to Quantity
        ("duration_period:y", "duration_period", info_key),
    ):
        try:
            c.add(*task, strict=True)
        except KeyExistsError:  # Already present
            # log.debug(f"Use existing {c.describe(task[0])}")
            pass
