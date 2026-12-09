from __future__ import annotations

import math
import sys
from contextlib import contextmanager
from types import ModuleType, SimpleNamespace

import pandas as pd
import pytest

from message_ix_models.model.bmt import config as bmt_config
from message_ix_models.project.efc import workflow
from message_ix_models.project.efc.workflow import (
    METH_H2_CO2_RELATIONS,
    _meth_h2_co2_rows,
    _remove_meth_h2_co2_relations,
)

HYWAY_TECHS = {
    "h2_elec_alk",
    "h2_elec_pem",
    "h2_elec_soe",
    "h2_pyro_elec",
    "h2_ct",
}


class ReportingScenario:
    def __init__(self, events: list[str], *, transport: bool = True) -> None:
        self.events = events
        self.transport = transport
        self.model = "model"
        self.scenario = "scenario"
        self.platform = object()

    def par(self, name, filters=None):
        assert name == "demand"
        assert filters == {"commodity": "transport pax UREAM"}
        self.events.append("demand-check")
        return pd.DataFrame([{"value": 1.0}]) if self.transport else pd.DataFrame()

    def check_out(self, timeseries_only=False):
        assert timeseries_only
        self.events.append("check-out")

    def commit(self, message):
        self.events.append(f"commit:{message}")

    def set(self, name):
        assert name == "technology"
        self.events.append("technology-check")
        return pd.Series(sorted(HYWAY_TECHS))

    def add_timeseries(self, data):
        assert "value" in data.columns
        self.events.append("add-timeseries")


class IamData:
    def timeseries(self):
        return pd.DataFrame({"value": [1.0]})


def _stub_reporters(monkeypatch, events: list[str]) -> None:
    legacy = ModuleType("message_data.tools.post_processing.iamc_report_hackathon")
    setattr(legacy, "report", lambda **kwargs: events.append("legacy"))
    post_processing = ModuleType("message_data.tools.post_processing")
    setattr(post_processing, "iamc_report_hackathon", legacy)
    tools = ModuleType("message_data.tools")
    setattr(tools, "post_processing", post_processing)
    message_data = ModuleType("message_data")
    setattr(message_data, "tools", tools)
    monkeypatch.setitem(sys.modules, "message_data", message_data)
    monkeypatch.setitem(sys.modules, "message_data.tools", tools)
    monkeypatch.setitem(
        sys.modules,
        "message_data.tools.post_processing",
        post_processing,
    )
    monkeypatch.setitem(
        sys.modules,
        "message_data.tools.post_processing.iamc_report_hackathon",
        legacy,
    )

    from message_ix.report import Reporter

    from message_ix_models.model.material.report import run_reporting
    from message_ix_models.report.hydrogen import h2_reporting

    def reporter_from_scenario(scenario: object) -> object:
        events.append("reporter")
        return object()

    def run_sectoral_reporting(*args: object, **kwargs: object) -> IamData:
        events.append("genno")
        return IamData()

    monkeypatch.setattr(
        run_reporting,
        "run",
        lambda scenario, region, upload_ts: events.append("materials"),
    )
    monkeypatch.setattr(Reporter, "from_scenario", reporter_from_scenario)
    monkeypatch.setattr(
        h2_reporting,
        "run_sectoral_reporting",
        run_sectoral_reporting,
    )
    monkeypatch.setattr(
        workflow,
        "_write_report_xlsx",
        lambda scenario: events.append("xlsx"),
    )


def test_configure_context(monkeypatch):
    calls = []
    context = SimpleNamespace(model=SimpleNamespace(), platform_info={})
    monkeypatch.setattr(
        bmt_config,
        "apply_bmt_config",
        lambda value: calls.append(value),
    )

    workflow.configure_context(context)

    assert context.ssp == "SSP2"
    assert context.model.regions == "R12"
    assert context.platform_info == {"name": workflow.EFC_PLATFORM_NAME}
    assert calls == [context]


def test_generate_uses_shared_context_configuration(monkeypatch):
    events = []

    class Workflow:
        def __init__(self, context):
            events.append(("workflow", context))

        def add_step(self, name, *args, **kwargs):
            return name

    context = SimpleNamespace()
    monkeypatch.setattr(workflow, "Workflow", Workflow)
    monkeypatch.setattr(
        workflow,
        "configure_context",
        lambda value: events.append(("configure", value)),
    )

    workflow.generate(context)

    assert events == [("workflow", context), ("configure", context)]


def test_report_runs_complete_order(monkeypatch):
    events = []
    scenario = ReportingScenario(events)
    _stub_reporters(monkeypatch, events)
    monkeypatch.setattr(
        workflow,
        "_run_transport_report",
        lambda context, scenario: events.append("transport") or scenario,
    )

    result = workflow.report(SimpleNamespace(), scenario)

    assert result is scenario
    assert events == [
        "demand-check",
        "transport",
        "check-out",
        "materials",
        "commit:Add materials reporting",
        "legacy",
        "technology-check",
        "reporter",
        "genno",
        "check-out",
        "add-timeseries",
        "commit:Add Genno sectoral reporting",
        "xlsx",
    ]


def test_report_skips_transport_only_without_transport_demand(monkeypatch):
    events = []
    scenario = ReportingScenario(events, transport=False)
    _stub_reporters(monkeypatch, events)
    monkeypatch.setattr(
        workflow,
        "_run_transport_report",
        lambda context, scenario: pytest.fail("transport reporter was called"),
    )

    workflow.report(SimpleNamespace(), scenario)

    assert "materials" in events
    assert "legacy" in events
    assert "genno" in events
    assert "xlsx" in events


def test_report_propagates_transport_failure(monkeypatch):
    events = []
    scenario = ReportingScenario(events)
    _stub_reporters(monkeypatch, events)

    def fail(context, scenario):
        events.append("transport")
        raise RuntimeError("transport configuration failed")

    monkeypatch.setattr(workflow, "_run_transport_report", fail)

    with pytest.raises(RuntimeError, match="transport configuration failed"):
        workflow.report(SimpleNamespace(), scenario)

    assert events == ["demand-check", "transport"]


def _relation_rows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "relation": [
                "CO2_Emission",
                "CO2_Emission_Global_Total",
                "meth_exp_limit",
            ],
            "node_rel": ["R12_AFR"] * 3,
            "year_rel": [2030] * 3,
            "node_loc": ["R12_AFR"] * 3,
            "technology": ["meth_h2"] * 3,
            "year_act": [2030] * 3,
            "mode": ["fuel_fic"] * 3,
            "value": [0.549, 0.549, 1.0],
            "unit": ["???"] * 3,
        }
    )


class RelationScenario:
    def __init__(self, rows: pd.DataFrame) -> None:
        self.rows = rows
        self.removed = pd.DataFrame()

    def par(self, name: str, filters: dict[str, object]) -> pd.DataFrame:
        assert name == "relation_activity"
        result = self.rows
        for column, values in filters.items():
            values = values if isinstance(values, list) else [values]
            result = result[result[column].isin(values)]
        return result

    def remove_par(self, name: str, rows: pd.DataFrame) -> None:
        assert name == "relation_activity"
        self.removed = rows.copy()
        self.rows = self.rows.drop(rows.index)


def test_select_meth_h2_co2_rows_preserves_other_relations() -> None:
    selected = _meth_h2_co2_rows(_relation_rows())

    assert set(selected["relation"]) == set(METH_H2_CO2_RELATIONS)
    assert len(selected) == 2


def test_select_meth_h2_co2_rows_rejects_wrong_coefficient() -> None:
    rows = _relation_rows()
    rows.loc[0, "value"] = -0.549

    with pytest.raises(RuntimeError, match="Unexpected.*-0.549"):
        _meth_h2_co2_rows(rows)


def test_remove_meth_h2_co2_relations() -> None:
    scenario = RelationScenario(_relation_rows())

    _remove_meth_h2_co2_relations(scenario)  # type: ignore[arg-type]

    assert set(scenario.removed["relation"]) == set(METH_H2_CO2_RELATIONS)
    assert scenario.rows["relation"].tolist() == ["meth_exp_limit"]


def test_remove_meth_h2_co2_relations_is_noop_when_clean() -> None:
    scenario = RelationScenario(_relation_rows().iloc[2:].copy())

    _remove_meth_h2_co2_relations(scenario)  # type: ignore[arg-type]

    assert scenario.removed.empty
    assert scenario.rows["relation"].tolist() == ["meth_exp_limit"]


class Nh3Scenario:
    """Holds the ammonia parameters ``fix_nh3`` reads; ``add_par`` updates them."""

    REGIONS = ("R12_CHN", "R12_NAM")
    VINTAGES = (2015, 2020, 2030)
    YEARS = (2020, 2030)

    def __init__(self) -> None:
        nodes, years = self.REGIONS, self.YEARS
        old = workflow.NH3_ELECTR_OLD
        flows: dict[str, list[dict]] = {"input": [], "output": []}
        for tech, par, commodity, value, _ in workflow.NH3_BIOMASS_CORRECTIONS:
            flows[par] += self._flow_rows(tech, commodity, value)
        flows["input"] += self._flow_rows("biomass_NH3", "biomass", 1.59)
        flows["input"] += self._flow_rows(workflow.NH3_ELECTR, "electr", old["input"])
        flows["input"] += self._flow_rows(
            workflow.NH3_ELECTR, "freshwater_supply", 1.98
        )
        tec = workflow.NH3_ELECTR
        self.frames = {
            **{par: pd.DataFrame(rows) for par, rows in flows.items()},
            "inv_cost": pd.DataFrame(
                [(n, tec, v, old["inv_cost"], "USD/kWa") for n in nodes for v in years],
                columns=["node_loc", "technology", "year_vtg", "value", "unit"],
            ),
            # Vintage 2015 has no row in the cost file; its fix_cost must come from
            # the activity year.
            "fix_cost": pd.DataFrame(
                [
                    (n, tec, v, a, old["fix_cost"], "USD/kWa")
                    for n in nodes
                    for v in self.VINTAGES
                    for a in years
                    if a >= v
                ],
                columns=["node_loc", "technology", "year_vtg", "year_act", "value"]
                + ["unit"],
            ),
        }
        self.transactions: list[tuple[str, bool]] = []
        self.written: list[tuple[str, pd.DataFrame]] = []

    def _flow_rows(self, tech: str, commodity: str, value: float) -> list[dict]:
        return [
            dict(
                node_loc=n,
                technology=tech,
                year_vtg=y,
                year_act=y,
                mode="M1",
                commodity=commodity,
                value=value,
                unit="-",
            )
            for n in self.REGIONS
            for y in self.YEARS
        ]

    def par(self, name: str, filters: dict[str, list]) -> pd.DataFrame:
        frame = self.frames[name]
        for column, wanted in filters.items():
            frame = frame[frame[column].isin(wanted)]
        return frame.copy()

    @contextmanager
    def transact(self, message: str, discard_on_error: bool = False):
        self.transactions.append((message, discard_on_error))
        yield

    def add_par(self, name: str, rows: pd.DataFrame) -> None:
        self.written.append((name, rows))
        self.frames[name].loc[rows.index, "value"] = rows["value"]

    def value(self, par: str, **filters: object) -> pd.Series:
        return self.par(par, {k: [v] for k, v in filters.items()})["value"]


def _written(scenario: Nh3Scenario) -> list[tuple[str, str]]:
    return [
        (par, "/".join(sorted(rows["technology"].unique())))
        for par, rows in scenario.written
    ]


def test_fix_nh3_writes_both_changes() -> None:
    scenario = Nh3Scenario()
    table = workflow.load_electr_nh3_cost().set_index(["node_loc", "year"])

    assert workflow.fix_nh3(SimpleNamespace(), scenario) is scenario  # type: ignore[arg-type]

    # One transaction, discarded on error so a failed add_par leaves no partial change
    assert scenario.transactions == [
        ("Correct biomass ammonia and revise electrolytic ammonia", True)
    ]
    assert sorted(_written(scenario)) == sorted(
        [(par, tech) for tech, par, *_ in workflow.NH3_BIOMASS_CORRECTIONS]
        + [("inv_cost", "electr_NH3"), ("fix_cost", "electr_NH3")]
        + [("input", "electr_NH3")]
    )
    for tech, par, commodity, _, new in workflow.NH3_BIOMASS_CORRECTIONS:
        assert (scenario.value(par, technology=tech, commodity=commodity) == new).all()

    inv = scenario.frames["inv_cost"]
    assert len(inv) == 4
    for r in inv.itertuples():
        assert r.value == table.loc[(r.node_loc, r.year_vtg), "inv_cost"]
    fix = scenario.frames["fix_cost"]
    assert (fix["year_vtg"] == 2015).any()
    for r in fix.itertuples():
        assert r.value == table.loc[(r.node_loc, r.year_act), "fix_cost"]
    assert set(inv["unit"]) == set(fix["unit"]) == {"USD/kWa"}

    electr = scenario.value("input", technology="electr_NH3", commodity="electr")
    assert (electr == 36.0 / 31.536).all()
    assert abs(electr.iloc[0] * 8.76 - 10.0) < 1e-9  # MWh per tonne
    # Other inputs untouched
    assert (scenario.value("input", commodity="freshwater_supply") == 1.98).all()
    assert (scenario.value("input", commodity="biomass") == 1.59).all()


def _partial_biomass(s: Nh3Scenario) -> None:
    # The last correction is the one refused, so code that wrote each correction as
    # it checked it would already have written the others.
    tech, par, commodity, _, new = workflow.NH3_BIOMASS_CORRECTIONS[-1]
    f = s.frames[par]
    f.loc[(f.technology == tech) & (f.commodity == commodity), "value"] = new


def _no_biomass_rows(s: Nh3Scenario) -> None:
    tech, par, commodity, *_ = workflow.NH3_BIOMASS_CORRECTIONS[-1]
    f = s.frames[par]
    s.frames[par] = f[~((f.technology == tech) & (f.commodity == commodity))]


def _one_region_differs(s: Nh3Scenario) -> None:
    f = s.frames["output"]
    f.loc[f.index[-1], "value"] *= 1.01


def _missing_value(s: Nh3Scenario) -> None:
    f = s.frames["output"]
    f.loc[f.index[-1], "value"] = float("nan")


def _electr_input_revised(s: Nh3Scenario) -> None:
    f = s.frames["input"]
    f.loc[f.technology.eq("electr_NH3") & f.commodity.eq("electr"), "value"] = (
        workflow.NH3_ELECTR_INPUT
    )


def _inv_cost_differs(s: Nh3Scenario) -> None:
    s.frames["inv_cost"].loc[0, "value"] *= 1.01


def _no_fix_cost(s: Nh3Scenario) -> None:
    s.frames["fix_cost"] = s.frames["fix_cost"].iloc[0:0]


def _vintage_not_in_file(s: Nh3Scenario) -> None:
    f = s.frames["inv_cost"]
    s.frames["inv_cost"] = pd.concat([f, f.iloc[[0]].assign(year_vtg=2015)])


@pytest.mark.parametrize(
    "spoil, match",
    [
        (_partial_biomass, "biomass ammonia correction: scenario holds part"),
        (_no_biomass_rows, "output biomass_NH3_ccs d_heat: no rows"),
        (_one_region_differs, "hold neither"),
        (_missing_value, "hold neither"),
        (_electr_input_revised, "electrolytic ammonia revision: scenario holds part"),
        (_inv_cost_differs, "inv_cost electr_NH3: 4 rows hold neither"),
        (_no_fix_cost, "fix_cost electr_NH3: no rows"),
        (_vintage_not_in_file, "inv_cost electr_NH3: no new value for 1"),
    ],
)
def test_fix_nh3_refused_writes_nothing(spoil, match) -> None:
    scenario = Nh3Scenario()
    spoil(scenario)

    with pytest.raises(ValueError, match=match):
        workflow.fix_nh3(SimpleNamespace(), scenario)  # type: ignore[arg-type]

    assert scenario.transactions == []
    assert scenario.written == []


def test_fix_nh3_already_applied(caplog) -> None:
    scenario = Nh3Scenario()
    workflow.fix_nh3(SimpleNamespace(), scenario)  # type: ignore[arg-type]
    after = {par: frame.copy() for par, frame in scenario.frames.items()}
    scenario.transactions.clear()
    scenario.written.clear()

    with caplog.at_level("INFO", logger=workflow.log.name):
        workflow.fix_nh3(SimpleNamespace(), scenario)  # type: ignore[arg-type]

    assert scenario.transactions == [] and scenario.written == []
    assert all(scenario.frames[par].equals(after[par]) for par in after)
    assert "biomass ammonia correction: already in the scenario" in caplog.text
    assert "electrolytic ammonia revision: already in the scenario" in caplog.text


def test_fix_nh3_one_change_already_applied() -> None:
    # Biomass values corrected at the source, electrolytic ammonia not yet revised
    scenario = Nh3Scenario()
    for tech, par, commodity, _, new in workflow.NH3_BIOMASS_CORRECTIONS:
        f = scenario.frames[par]
        f.loc[(f.technology == tech) & (f.commodity == commodity), "value"] = new

    workflow.fix_nh3(SimpleNamespace(), scenario)  # type: ignore[arg-type]

    assert sorted(_written(scenario)) == [
        ("fix_cost", "electr_NH3"),
        ("input", "electr_NH3"),
        ("inv_cost", "electr_NH3"),
    ]


def test_load_electr_nh3_cost(tmp_path) -> None:
    table = workflow.load_electr_nh3_cost()

    assert table["node_loc"].nunique() == 12 and len(table) == 168
    chn = table[table["node_loc"] == "R12_CHN"].set_index("year")
    assert chn.loc[2025, "inv_cost"] == pytest.approx(1138.6923, abs=1e-4)
    assert chn.loc[2060, "inv_cost"] == pytest.approx(747.286, abs=1e-3)
    assert ((table["fix_cost"] / table["inv_cost"] - 0.04).abs() < 1e-4).all()

    good = table.head(4)
    cases = {
        "missing columns": good.drop(columns="fix_cost"),
        "missing values": good.assign(inv_cost=[None, *good["inv_cost"][1:]]),
        "more than one row": pd.concat([good, good.iloc[[0]]]),
        "must be positive": good.assign(fix_cost=[0.0, *good["fix_cost"][1:]]),
        "empty": good.iloc[0:0],
    }
    for match, frame in cases.items():
        path = tmp_path / "bad.csv"
        frame.to_csv(path, index=False)
        with pytest.raises(ValueError, match=match):
            workflow.load_electr_nh3_cost(path)
    with pytest.raises(FileNotFoundError):
        workflow.load_electr_nh3_cost(tmp_path / "absent.csv")


@pytest.fixture
def nh3_context(test_context, monkeypatch):
    """A Context for :func:`.workflow.generate`, without the BMT configuration."""
    monkeypatch.setattr(workflow, "configure_context", lambda context: None)
    return test_context


@pytest.mark.parametrize("nh3_fix", [True, False])
def test_generate_nh3_step(nh3_context, nh3_fix: bool) -> None:
    test_context = nh3_context
    test_context.nh3_fix = nh3_fix
    wf = workflow.generate(test_context)

    def base(step: str) -> str:
        return wf.graph[step][2]

    step = "base_hydrogen nh3 fixed"
    if nh3_fix:
        assert wf.graph[step][0].action is workflow.fix_nh3
        assert base(step) == "base_hydrogen added"
        assert base("base_hydrogen shipping fixed") == step
    else:
        assert step not in wf.graph
        assert base("base_hydrogen solved") == "base_hydrogen added"

    # A restart with --from at or after the step loads the hydrogen build's scenario
    for name in ([step] if nh3_fix else []) + ["base_hydrogen solved"]:
        assert wf.guess_target(name, "scenario")[0]["scenario"] == "chn_base_hydrogen"


def test_generate_nh3_step_same_chain_otherwise(nh3_context) -> None:
    test_context = nh3_context
    graphs = {}
    for nh3_fix in (True, False):
        test_context.nh3_fix = nh3_fix
        graphs[nh3_fix] = workflow.generate(test_context).graph

    step = "base_hydrogen nh3 fixed"
    assert set(graphs[True]) - set(graphs[False]) == {step}
    for name in set(graphs[False]) - {"base_hydrogen solved"}:
        if isinstance(graphs[False][name], tuple):
            (a, *rest), (b, *rest_b) = graphs[True][name], graphs[False][name]
            assert rest == rest_b, name
            assert (a.action, a.scenario_info) == (b.action, b.scenario_info), name


def test_generate_nh3_fix_must_be_bool() -> None:
    with pytest.raises(TypeError, match="nh3_fix must be True or False"):
        workflow._nh3_fix_from_context(SimpleNamespace(nh3_fix="no"))  # type: ignore[arg-type]
    assert workflow._nh3_fix_from_context(SimpleNamespace()) is True  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "option, expected", [([], True), (["--nh3-fix"], True), (["--no-nh3-fix"], False)]
)
def test_cli_nh3_fix(monkeypatch, mix_models_cli, option, expected) -> None:
    seen = []

    class StubWorkflow(dict):
        def describe(self, target):
            return target

        def run(self, target):
            seen.append(("run", target))

    def generate(context):
        seen.append(("nh3_fix", context.nh3_fix))
        return StubWorkflow({"base": None})

    monkeypatch.setattr(workflow, "generate", generate)
    mix_models_cli.assert_exit_0(["efc", "run", *option, "base"])

    assert seen == [("nh3_fix", expected), ("run", "base")]


def test_nh3_numbers_pinned() -> None:
    """The ammonia numbers, derived here independently of the module constants."""
    gj_per_t_per_mw = 290 / 289  # an ammonia flow of 289/290 kg/s
    gj_per_t_per_gwa_per_mt = 31.536
    electr = 7.8 * gj_per_t_per_mw / gj_per_t_per_gwa_per_mt
    heat = 14.6 * gj_per_t_per_mw / gj_per_t_per_gwa_per_mt
    old_electr, old_electr_ccs = 0.007870132379356602, 0.008028681429356602
    old_heat = 0.5368712
    expected = [
        ("biomass_NH3", "input", "electr", old_electr, electr),
        (
            "biomass_NH3_ccs",
            "input",
            "electr",
            old_electr_ccs,
            electr + (old_electr_ccs - old_electr),
        ),
        ("biomass_NH3", "output", "d_heat", old_heat, heat),
        ("biomass_NH3_ccs", "output", "d_heat", old_heat, heat),
    ]

    corrections = workflow.NH3_BIOMASS_CORRECTIONS
    assert [c[:4] for c in corrections] == [e[:4] for e in expected]
    # The derivation reproduces each value to within one unit in the last place.
    for (*_, new), (*_, want) in zip(corrections, expected):
        assert abs(new - want) <= 2 * math.ulp(want), (new, want)
    # 28 700 t in 8000 h: 7.8 MW x 8000 h / 28 700 t = 7.827 GJ/t
    assert electr == pytest.approx(7.8 * 8000 * 3.6 / 28700 / 31.536, rel=3e-5)

    assert workflow.NH3_ELECTR_OLD == {
        "inv_cost": 3824.86,
        "fix_cost": 152.9944,
        "input": 1.350838,
    }
    assert workflow.NH3_ELECTR_INPUT == 36.0 / 31.536


def _scale_biomass(s: Nh3Scenario, factor: float, every_row: bool) -> None:
    f = s.frames["output"]
    rows = f.index[f.commodity.eq("d_heat")]
    f.loc[rows if every_row else rows[-1:], "value"] *= factor


def _scale_inv_cost(s: Nh3Scenario, factor: float, every_row: bool) -> None:
    f = s.frames["inv_cost"]
    f.loc[f.index if every_row else f.index[-1:], "value"] *= factor


@pytest.mark.parametrize(
    "scale, factor, accepted",
    [
        # Biomass: relative tolerance 1e-9
        (_scale_biomass, 1 + 5e-10, True),
        (_scale_biomass, 1 + 2e-9, False),
        # electr_NH3: relative tolerance 1e-6
        (_scale_inv_cost, 1 + 5e-7, True),
        (_scale_inv_cost, 1 + 2e-6, False),
    ],
)
def test_fix_nh3_tolerance(scale, factor: float, accepted: bool) -> None:
    scenario = Nh3Scenario()
    scale(scenario, factor, every_row=accepted)

    if accepted:
        workflow.fix_nh3(SimpleNamespace(), scenario)  # type: ignore[arg-type]
        assert len(scenario.written) == 7
    else:
        with pytest.raises(ValueError, match="hold neither"):
            workflow.fix_nh3(SimpleNamespace(), scenario)  # type: ignore[arg-type]
        assert scenario.written == []


class ShipScenario(Nh3Scenario):
    """Holds the shipping inputs ``fix_shipping_biomass`` reads."""

    def __init__(self) -> None:
        super().__init__()
        rows = [
            ("biomass_trd", "R12_GLB", "M1", workflow.SHIP_BIOMASS_OLD),
            ("coal_trd", "R12_GLB", "M1", workflow.SHIP_COAL_TRD),
            # Outside the filter: must stay as it is
            ("biomass_trd", "R12_GLB", "M2", workflow.SHIP_BIOMASS_OLD),
        ]
        self.frames["input"] = pd.DataFrame(
            [
                dict(
                    node_loc=n,
                    technology=t,
                    year_vtg=y,
                    year_act=y,
                    mode=m,
                    commodity="shp_solid",
                    level="useful",
                    value=v,
                    unit="-",
                )
                for t, n, m, v in rows
                for y in self.YEARS
            ]
        )


def _ship(s: ShipScenario, technology: str, mode: str = "M1") -> pd.Series:
    f = s.frames["input"]
    return f.technology.eq(technology) & f["mode"].eq(mode)


def test_fix_shipping_biomass() -> None:
    scenario = ShipScenario()

    assert workflow.fix_shipping_biomass(SimpleNamespace(), scenario) is scenario  # type: ignore[arg-type]

    f = scenario.frames["input"]
    assert scenario.transactions == [
        ("Correct biomass_trd shipping input to coal_trd x 24/16", True)
    ]
    assert _written(scenario) == [("input", "biomass_trd")]
    assert (
        f.loc[_ship(scenario, "biomass_trd"), "value"] == workflow.SHIP_BIOMASS_NEW
    ).all()
    assert (
        f.loc[_ship(scenario, "biomass_trd", "M2"), "value"]
        == workflow.SHIP_BIOMASS_OLD
    ).all()
    assert (f.loc[_ship(scenario, "coal_trd"), "value"] == workflow.SHIP_COAL_TRD).all()


def test_fix_shipping_biomass_already_applied(caplog) -> None:
    scenario = ShipScenario()
    workflow.fix_shipping_biomass(SimpleNamespace(), scenario)  # type: ignore[arg-type]
    scenario.transactions.clear()
    scenario.written.clear()

    with caplog.at_level("INFO", logger=workflow.log.name):
        workflow.fix_shipping_biomass(SimpleNamespace(), scenario)  # type: ignore[arg-type]

    assert scenario.transactions == [] and scenario.written == []
    assert "already corrected" in caplog.text


@pytest.mark.parametrize(
    "technology, spoil, match",
    [
        ("biomass_trd", lambda v: v.iloc[:0], "biomass_trd shp_solid: no rows"),
        ("biomass_trd", lambda v: v * 1.01, "biomass_trd shp_solid: 2 rows hold"),
        (
            "biomass_trd",
            lambda v: v.where(v.index != v.index[-1], float("nan")),
            "biomass_trd shp_solid: 2 rows hold",
        ),
        ("coal_trd", lambda v: v.iloc[:0], "coal_trd: no rows"),
        ("coal_trd", lambda v: v * 1.01, "coal_trd: 2 rows hold"),
    ],
)
def test_fix_shipping_biomass_refused_writes_nothing(technology, spoil, match) -> None:
    scenario = ShipScenario()
    f = scenario.frames["input"]
    where = _ship(scenario, technology)
    changed = spoil(f.loc[where, "value"])
    scenario.frames["input"] = pd.concat(
        [f[~where], f.loc[changed.index].assign(value=changed)]
    )

    with pytest.raises(ValueError, match=match):
        workflow.fix_shipping_biomass(SimpleNamespace(), scenario)  # type: ignore[arg-type]

    assert scenario.transactions == [] and scenario.written == []


def test_shipping_numbers_pinned() -> None:
    assert workflow.SHIP_BIOMASS_NEW == pytest.approx(0.026910120899273478, rel=1e-15)
    assert workflow.SHIP_BIOMASS_NEW / workflow.SHIP_COAL_TRD == pytest.approx(1.5)


def test_generate_shipping_step(nh3_context) -> None:
    wf = workflow.generate(nh3_context)
    step = "base_hydrogen shipping fixed"

    assert wf.graph[step][0].action is workflow.fix_shipping_biomass
    assert wf.graph[step][2] == "base_hydrogen nh3 fixed"
    assert wf.graph["base_hydrogen solved"][2] == step
    target = wf.guess_target(step, "scenario")[0]["scenario"]
    assert target == "chn_base_hydrogen_shipping_fixed"
