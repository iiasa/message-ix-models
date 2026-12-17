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


def test_generate_nh3_step(nh3_context) -> None:
    wf = workflow.generate(nh3_context)

    def base(step: str) -> str:
        return wf.graph[step][2]

    step = "base_hydrogen nh3 fixed"
    assert wf.graph[step][0].action is workflow.fix_nh3
    assert base(step) == "base_hydrogen added"
    assert base("base_hydrogen shipping fixed") == step

    # The scenario a restart with --from at each step loads
    targets = {
        step: "chn_base_hydrogen_nh3_fixed",
        "base_hydrogen solved": "chn_base_hydrogen_shipping_fixed",
    }
    for name, target in targets.items():
        assert wf.guess_target(name, "scenario")[0]["scenario"] == target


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


BOUND_KEY = ["node", "type_emission", "type_tec", "type_year"]
BOUND_YEARS = (2020, 2025, 2030, 2035, 2040, 2045, 2050, 2055, 2060)
BOUND_YEARS += (2070, 2080, 2090, 2100, 2110)
# R12_GLB TCE_CO2 all in the source scenario of add_1p5c, as on the reference
# net-zero scenario after the copy (it has no rows before 2030)
GLB_TCE_CO2 = {
    2030: 218.297918,
    2035: 190.248359,
    2040: 148.671062,
    2045: 118.593511,
    2050: 101.986969,
    2055: 87.941382,
    2060: 103.648667,
    2070: 199.923886,
    2080: 315.004369,
    2090: 456.731404,
    2100: 593.481215,
    2110: 654.250175,
}


def _bound_rows(node, emission, tec, values: dict, unit: str) -> list[dict]:
    return [
        dict(
            node=node,
            type_emission=emission,
            type_tec=tec,
            type_year=str(y),
            value=v,
            unit=unit,
        )
        for y, v in values.items()
    ]


def _source_bound_emission() -> pd.DataFrame:
    chn = {2030: 2502.0, 2040: 910.0, 2050: 167.0, 2060: -107.0, 2070: -200.0}
    return pd.DataFrame(
        _bound_rows("R12_GLB", "TCE_CO2", "all", GLB_TCE_CO2, "Mt C/yr")
        + _bound_rows("R12_GLB", "TCE_CO2", "all", {"cumulative": 5000.0}, "Mt C")
        # Another type_tec on the same node and emission: not part of the bound
        + _bound_rows("R12_GLB", "TCE_CO2", "bunkers", {2070: 50.0}, "Mt C/yr")
        + _bound_rows("R12_CHN", "TCE_CO2", "all", chn, "Mt C/yr")
    )


def _imo(years) -> pd.DataFrame:
    """The IMO cap of 15 in `years`, unit as the scenario holds it."""
    values = dict.fromkeys(years, 15.0)
    return pd.DataFrame(
        _bound_rows("R12_GLB", "CO2_shipping_IMO", "bunkers", values, "MtC")
    )


class BoundScenario:
    """Holds ``bound_emission`` keyed as the platform does, ``type_year`` a string."""

    def __init__(self, frames: dict[str, pd.DataFrame]) -> None:
        self.frames = frames
        self.platform = object()
        self.model, self.scenario = "model", "scenario"
        self.transactions: list[str] = []

    def par(self, name: str, filters: dict | None = None) -> pd.DataFrame:
        frame = self.frames.get(name, pd.DataFrame(columns=BOUND_KEY))
        for column, wanted in (filters or {}).items():
            frame = frame[frame[column].isin(wanted)]
        return frame.copy()

    def set(self, name: str) -> pd.Series:
        assert name == "year"
        return pd.Series(BOUND_YEARS)

    @contextmanager
    def transact(self, message: str, discard_on_error: bool = False):
        self.transactions.append(message)
        yield

    def add_par(self, name: str, rows: pd.DataFrame) -> None:
        rows = rows.assign(type_year=rows["type_year"].astype(str))
        key = [c for c in rows.columns if c not in ("value", "unit")]
        self.frames[name] = (
            pd.concat([self.frames.get(name), rows], ignore_index=True)
            .drop_duplicates(subset=key, keep="last")
            .reset_index(drop=True)
        )

    def remove_par(self, name: str, rows: pd.DataFrame) -> None:
        frame = self.frames[name]
        gone = frame.set_index(BOUND_KEY).index.isin(rows.set_index(BOUND_KEY).index)
        self.frames[name] = frame[~gone].reset_index(drop=True)


def _run_add_1p5c(
    monkeypatch, source_bounds: pd.DataFrame, own: pd.DataFrame | None = None
) -> BoundScenario:
    """The scenario add_1p5c runs on: the IMO cap from 2090, and `own` rows if any."""
    source_scenario = BoundScenario({"bound_emission": source_bounds})

    def source(platform, model, scenario):
        assert (model, scenario) == (
            workflow._1P5C_SOURCE_MODEL,
            workflow._1P5C_SOURCE_SCENARIO,
        )
        return source_scenario

    monkeypatch.setattr(workflow.message_ix, "Scenario", source)
    frames = [_imo((2090, 2100, 2110))] + ([] if own is None else [own])
    return BoundScenario({"bound_emission": pd.concat(frames, ignore_index=True)})


def _assert_bounds_equal(have: pd.DataFrame, want: pd.DataFrame) -> None:
    """Same rows, values and units; values exactly, so a rounded value fails."""

    def ordered(frame: pd.DataFrame) -> pd.DataFrame:
        frame = frame.sort_values(BOUND_KEY).reset_index(drop=True)
        return frame[BOUND_KEY + ["value", "unit"]]

    pd.testing.assert_frame_equal(ordered(have), ordered(want), check_exact=True)


HELD_YEARS = ["2070", "2080", "2090", "2100", "2110"]


def _expected_after(held: float) -> pd.DataFrame:
    """bound_emission after add_1p5c: copied rows, IMO cap 2070-2110, the held rows."""
    expected = pd.concat(
        [_source_bound_emission(), _imo(map(int, HELD_YEARS))], ignore_index=True
    )
    replaced = _glb(expected) & expected.type_year.isin(HELD_YEARS)
    assert replaced.sum() == 5
    expected.loc[replaced, "value"] = held
    return expected


@pytest.mark.parametrize(
    "options, held, origin",
    [
        ({}, 103.648667, "stored 2060 value"),
        ({"glb_co2_year": 2050}, 101.986969, "stored 2050 value"),
        ({"glb_co2_year": 2055}, 87.941382, "stored 2055 value"),
        ({"glb_co2_value": 150.0}, 150.0, "given value"),
        # The floor itself is accepted
        ({"glb_co2_value": 50.0}, 50.0, "given value"),
    ],
)
def test_add_1p5c_holds_glb_co2_bound(monkeypatch, options, held, origin) -> None:
    scenario = _run_add_1p5c(monkeypatch, _source_bound_emission())

    result = workflow.add_1p5c(SimpleNamespace(), scenario, **options)  # type: ignore[arg-type]

    assert result is scenario
    _assert_bounds_equal(scenario.frames["bound_emission"], _expected_after(held))
    assert scenario.transactions == [
        "Copy bound_emission and tax_emission from donor scenario",
        "Cap R12_GLB CO2_shipping_IMO bunkers bound_emission",
        f"Hold R12_GLB TCE_CO2 bound_emission from 2070 at {held} Mt C/yr ({origin})",
    ]


def test_add_1p5c_glb_co2_bound_over_own_rows(monkeypatch) -> None:
    """Own rows that the source scenario also has are replaced by the copy."""
    own = pd.DataFrame(
        _bound_rows("R12_GLB", "TCE_CO2", "all", {2060: 5.0, 2070: 999.0}, "Mt C/yr")
    )
    scenario = _run_add_1p5c(monkeypatch, _source_bound_emission(), own)

    workflow.add_1p5c(SimpleNamespace(), scenario)  # type: ignore[arg-type]

    _assert_bounds_equal(scenario.frames["bound_emission"], _expected_after(103.648667))


def _glb(frame: pd.DataFrame, year: str | None = None) -> pd.Series:
    where = (
        frame.node.eq("R12_GLB")
        & frame.type_emission.eq("TCE_CO2")
        & frame.type_tec.eq("all")
    )
    return where if year is None else where & frame.type_year.eq(year)


def _drop(year: str):
    def spoil(f: pd.DataFrame) -> pd.DataFrame:
        return f[~_glb(f, year)]

    return spoil


def _drop_all_glb(f: pd.DataFrame) -> pd.DataFrame:
    return f[~_glb(f)]


def _extra_2075(f: pd.DataFrame) -> pd.DataFrame:
    return pd.concat([f, f[_glb(f, "2070")].assign(type_year="2075")])


def _set(year: str, column: str, value: object):
    def spoil(f: pd.DataFrame) -> pd.DataFrame:
        f = f.copy()
        f.loc[_glb(f, year), column] = value
        return f

    return spoil


def _as_is(f: pd.DataFrame) -> pd.DataFrame:
    return f


VALUE_150 = {"glb_co2_value": 150.0}


@pytest.mark.parametrize(
    "spoil, options, match",
    [
        (_drop("2090"), {}, r"rows for years \[2070, 2080, 2100, 2110\]"),
        (_drop("2060"), {}, r"2060: need one positive row, found \[\]"),
        (_drop_all_glb, {}, r"2060: need one positive row, found \[\]"),
        (_set("2060", "value", float("nan")), {}, r"2060: need one positive row"),
        (_set("2060", "value", -5.0), {}, r"2060: need one positive row, found \[-5"),
        (_set("2060", "value", 0.0), {}, r"2060: need one positive row, found \[0.0"),
        (_extra_2075, {}, r"rows for years \[2070, 2075, 2080"),
        (_set("2080", "unit", "Mt CO2/yr"), {}, r"units \['Mt C/yr', 'Mt CO2/yr'\]"),
        (_set("2060", "unit", "Mt CO2/yr"), {}, r"103.648667 is in 'Mt CO2/yr'"),
        (_set("2070", "value", 103.648667), {}, r"tighten the bound in \['2070'\]"),
        (_set("2100", "value", 50.0), {}, r"tighten the bound in \['2100'\]"),
        (_set("2110", "value", float("nan")), {}, r"tighten the bound in \['2110'\]"),
        # Another reference year: no stored row, or a level that loosens 2070
        (_as_is, {"glb_co2_year": 2025}, r"2025: need one positive row, found \[\]"),
        (
            _set("2050", "value", 300.0),
            {"glb_co2_year": 2050},
            r"the 2050 level 300.0 would not tighten the bound in \['2070'\]",
        ),
        # A given value: above a stored bound, or rows in another unit
        (
            _as_is,
            {"glb_co2_value": 250.0},
            r"the given value 250.0 would not tighten the bound in \['2070'\]",
        ),
        (_set("2080", "unit", "Mt CO2/yr"), VALUE_150, r"150.0 is in 'Mt C/yr'"),
        (_drop("2090"), VALUE_150, r"rows for years \[2070, 2080, 2100, 2110\]"),
    ],
)
def test_add_1p5c_glb_co2_bound_refused(monkeypatch, spoil, options, match) -> None:
    scenario = _run_add_1p5c(monkeypatch, spoil(_source_bound_emission()))
    before = scenario.frames["bound_emission"].copy()

    with pytest.raises(ValueError, match=match):
        workflow.add_1p5c(SimpleNamespace(), scenario, **options)  # type: ignore[arg-type]

    # Refused before the copy: the scenario is as add_1p5c found it
    assert scenario.transactions == []
    pd.testing.assert_frame_equal(scenario.frames["bound_emission"], before)


def test_add_1p5c_glb_co2_bound_own_row_refused(monkeypatch) -> None:
    """An own row that the source scenario does not replace is checked too."""
    own = pd.DataFrame(_bound_rows("R12_GLB", "TCE_CO2", "all", {2075: 300.0}, "x"))
    scenario = _run_add_1p5c(monkeypatch, _source_bound_emission(), own)
    before = scenario.frames["bound_emission"].copy()

    with pytest.raises(ValueError, match=r"rows for years \[2070, 2075, 2080"):
        workflow.add_1p5c(SimpleNamespace(), scenario)  # type: ignore[arg-type]

    assert scenario.transactions == []
    pd.testing.assert_frame_equal(scenario.frames["bound_emission"], before)


@pytest.mark.parametrize(
    "options, error, match",
    [
        ({"glb_co2_year": 2050, "glb_co2_value": 150.0}, ValueError, "not both"),
        ({"glb_co2_year": 2060, "glb_co2_value": 150.0}, ValueError, "not both"),
        ({"glb_co2_year": 2070}, ValueError, "before 2070, got 2070"),
        ({"glb_co2_year": 2110}, ValueError, "before 2070, got 2110"),
        ({"glb_co2_year": "2060"}, TypeError, "integer year"),
        ({"glb_co2_year": True}, TypeError, "integer year"),
        ({"glb_co2_value": 0.0}, ValueError, "at least 50.0 Mt C/yr, got 0.0"),
        ({"glb_co2_value": -1.0}, ValueError, "at least 50.0 Mt C/yr, got -1.0"),
        # A slipped decimal: below the floor
        ({"glb_co2_value": 49.99}, ValueError, "at least 50.0 Mt C/yr, got 49.99"),
        ({"glb_co2_value": 10.365}, ValueError, "at least 50.0 Mt C/yr, got 10.365"),
        ({"glb_co2_value": float("nan")}, ValueError, "finite and at least 50.0"),
        ({"glb_co2_value": float("inf")}, ValueError, "finite and at least 50.0"),
        ({"glb_co2_value": "150"}, TypeError, "must be a number"),
        ({"glb_co2_value": True}, TypeError, "must be a number"),
    ],
)
def test_add_1p5c_glb_co2_options_refused_first(
    monkeypatch, options, error, match
) -> None:
    scenario = _run_add_1p5c(monkeypatch, _source_bound_emission())
    before = scenario.frames["bound_emission"].copy()

    with pytest.raises(error, match=match):
        workflow.add_1p5c(SimpleNamespace(), scenario, **options)  # type: ignore[arg-type]

    assert scenario.transactions == []
    pd.testing.assert_frame_equal(scenario.frames["bound_emission"], before)


def test_glb_co2_bound_rows_refuses_two_2060_rows() -> None:
    # Not possible on a platform, which keys the rows, so the helper is called directly
    frame = _source_bound_emission()
    frame = frame[_glb(frame)]
    frame = pd.concat([frame, frame[_glb(frame, "2060")].assign(value=110.0)])

    with pytest.raises(ValueError, match=r"2060: need one positive row, found \[103"):
        workflow._glb_co2_bound_rows(frame, BOUND_YEARS, 2060, None)


@pytest.mark.parametrize(
    "year, value",
    [(2060, None), (2050, None), (None, 150.0)],
)
def test_generate_passes_glb_co2_constants(nh3_context, monkeypatch, year, value):
    monkeypatch.setattr(workflow, "_GLB_CO2_HOLD_YEAR", year)
    monkeypatch.setattr(workflow, "_GLB_CO2_VALUE", value)

    wf = workflow.generate(nh3_context)

    for step in ("nz2060 added", "nz2060_sf added"):
        assert wf.graph[step][0].action is workflow.add_1p5c
        assert wf.graph[step][0].kwargs == {
            "glb_co2_year": year,
            "glb_co2_value": value,
        }


def test_generate_glb_co2_defaults(nh3_context) -> None:
    """Unchanged constants hold the stored 2060 value."""
    wf = workflow.generate(nh3_context)

    for step in ("nz2060 added", "nz2060_sf added"):
        assert wf.graph[step][0].kwargs == {"glb_co2_year": 2060, "glb_co2_value": None}


@pytest.mark.parametrize(
    "year, value, error, match",
    [
        (2060, 150.0, ValueError, "not both"),
        (2070, None, ValueError, "before 2070, got 2070"),
        (None, 0.0, ValueError, "finite and at least 50.0"),
        (None, None, ValueError, "set one of _GLB_CO2_HOLD_YEAR and _GLB_CO2_VALUE"),
    ],
)
def test_generate_glb_co2_constants_refused(
    nh3_context, monkeypatch, year, value, error, match
) -> None:
    monkeypatch.setattr(workflow, "_GLB_CO2_HOLD_YEAR", year)
    monkeypatch.setattr(workflow, "_GLB_CO2_VALUE", value)

    with pytest.raises(error, match=match):
        workflow.generate(nh3_context)


class CostScenario:
    """Holds ``inv_cost`` and ``fix_cost``; ``add_par`` replaces matching rows.

    ``electr_NH3`` holds the SSP2 costs of the EFC cost file, as after ``fix_nh3``;
    the other technologies hold 1000 and 40.
    """

    NODES = ("R12_CHN", "R12_NAM")
    YEARS = (2025, 2030, 2050)

    def __init__(
        self, technologies=("h2_elec_alk", "meth_h2"), name="chn_baseline"
    ) -> None:
        self.scenario = name
        nodes, years = self.NODES, self.YEARS
        inv = [(n, t, v, 1000.0) for n in nodes for t in technologies for v in years]
        fix = [(*row[:3], a, 40.0) for row in inv for a in years if a >= row[2]]
        file = workflow.load_electr_nh3_cost().set_index(["node_loc", "year"])
        for n in nodes:
            for v in years:
                inv.append((n, "electr_NH3", v, file.loc[(n, v), "inv_cost"]))
                fix += [
                    (n, "electr_NH3", v, a, file.loc[(n, a), "fix_cost"])
                    for a in years
                    if a >= v
                ]
        keys = ["node_loc", "technology", "year_vtg"]
        self.frames = {
            "inv_cost": pd.DataFrame(inv, columns=[*keys, "value"]),
            "fix_cost": pd.DataFrame(fix, columns=[*keys, "year_act", "value"]),
        }
        self.transactions: list[tuple[str, bool]] = []
        self.solved = False

    def par(self, name: str, filters: dict[str, list]) -> pd.DataFrame:
        frame = self.frames[name]
        return frame[frame["technology"].isin(filters["technology"])].copy()

    @contextmanager
    def transact(self, message: str, discard_on_error: bool = False):
        self.transactions.append((message, discard_on_error))
        yield

    def add_par(self, name: str, rows: pd.DataFrame) -> None:
        keys = [c for c in rows.columns if c != "value"]
        frame = self.frames[name].merge(rows, on=keys, how="left", suffixes=("", "_"))
        assert frame["value_"].notna().sum() == len(rows)
        frame["value"] = frame.pop("value_").fillna(frame["value"])
        self.frames[name] = frame

    def value(self, name: str, **where: object) -> float:
        frame = self.frames[name]
        for column, wanted in where.items():
            frame = frame[frame[column] == wanted]
        (value,) = frame["value"]
        return value

    def solve(self, model, solve_options) -> None:
        self.solved = True

    def set_as_default(self) -> None:
        pass


def test_load_ssp1_cost_ratio(tmp_path) -> None:
    ratio = workflow.load_ssp1_cost_ratio()

    assert ratio["node_loc"].nunique() == 12
    years = [2030, 2035, 2040, 2045, 2050, 2055, 2060, 2070, 2080, 2090, 2100, 2110]
    assert sorted(ratio["year"].unique()) == years
    assert not ratio.duplicated(["node_loc", "technology", "year"]).any()
    # Left out on purpose, so they keep their SSP2 costs
    assert not ratio["technology"].isin(["meth_h2", "h2_pyro_elec"]).any()
    chn = ratio[ratio["node_loc"] == "R12_CHN"].set_index(["technology", "year"])
    assert chn.loc[("h2_elec_alk", 2050), "ratio"] == pytest.approx(0.510098)
    assert chn.loc[("electr_NH3", 2050), "ratio"] == pytest.approx(0.868408)
    assert chn.loc[("coal_ppl", 2050), "ratio"] == pytest.approx(1.127, abs=1e-3)

    good = pd.DataFrame(
        [("R12_CHN", "a", 0.9, 0.8), ("R12_NAM", "a", 0.9, 0.7)],
        columns=["node_loc", "technology", "2030", "2050"],
    )
    cases = {
        "missing columns": good.drop(columns="technology"),
        "missing values": good.assign(**{"2050": [None, 0.7]}),
        "more than one row": pd.concat([good, good.iloc[[0]]]),
        "must be positive": good.assign(**{"2050": [0.0, 0.7]}),
        "named for a year": good.rename(columns={"2050": "later"}),
        "empty": good.iloc[0:0],
    }
    for match, frame in cases.items():
        path = tmp_path / "bad.csv"
        frame.to_csv(path, index=False)
        with pytest.raises(ValueError, match=match):
            workflow.load_ssp1_cost_ratio(path)
    with pytest.raises(FileNotFoundError):
        workflow.load_ssp1_cost_ratio(tmp_path / "absent.csv")


def _chn_ratio(technology: str, year: int) -> float:
    ratio = workflow.load_ssp1_cost_ratio()
    where = (ratio["node_loc"] == "R12_CHN") & (ratio["technology"] == technology)
    (value,) = ratio[where & (ratio["year"] == year)]["ratio"]
    return value


def test_apply_ssp1_costs() -> None:
    scenario = CostScenario()
    before = {name: frame.copy() for name, frame in scenario.frames.items()}
    r30, r50 = _chn_ratio("h2_elec_alk", 2030), _chn_ratio("h2_elec_alk", 2050)
    assert r50 < r30 < 1
    assert workflow.ssp1_cost_state(scenario) == "ssp2"  # type: ignore[arg-type]

    workflow.apply_ssp1_costs(scenario)  # type: ignore[arg-type]

    assert workflow.ssp1_cost_state(scenario) == "ssp1"  # type: ignore[arg-type]
    alk = dict(node_loc="R12_CHN", technology="h2_elec_alk")
    # inv_cost by vintage; fix_cost by activity year, in old vintages too
    assert scenario.value("inv_cost", **alk, year_vtg=2050) == pytest.approx(1e3 * r50)
    assert scenario.value("inv_cost", **alk, year_vtg=2025) == 1000.0
    assert scenario.value(
        "fix_cost", **alk, year_vtg=2025, year_act=2050
    ) == pytest.approx(40 * r50)
    assert scenario.value(
        "fix_cost", **alk, year_vtg=2030, year_act=2030
    ) == pytest.approx(40 * r30)
    assert scenario.value("fix_cost", **alk, year_vtg=2025, year_act=2025) == 40.0
    # A technology the file does not list, and years before 2030, keep their values
    for name, frame in scenario.frames.items():
        year = frame["year_vtg" if name == "inv_cost" else "year_act"]
        kept = (frame["technology"] == "meth_h2") | (year < 2030)
        assert frame[kept].equals(before[name][kept])
        assert not frame[~kept]["value"].equals(before[name][~kept]["value"])
        assert len(frame) == len(before[name])

    # A second application would scale the costs twice
    after = {name: frame.copy() for name, frame in scenario.frames.items()}
    with pytest.raises(ValueError, match="already holds SSP1 costs"):
        workflow.apply_ssp1_costs(scenario)  # type: ignore[arg-type]
    assert all(scenario.frames[name].equals(after[name]) for name in after)


def test_ssp1_cost_state_refused() -> None:
    # No electr_NH3 costs to read the state from
    scenario = CostScenario()
    for name, frame in scenario.frames.items():
        scenario.frames[name] = frame[frame["technology"] != "electr_NH3"]
    with pytest.raises(ValueError, match="no rows"):
        workflow.apply_ssp1_costs(scenario)  # type: ignore[arg-type]

    # inv_cost on SSP1, fix_cost on SSP2
    scenario, scaled = CostScenario(), CostScenario()
    workflow.apply_ssp1_costs(scaled)  # type: ignore[arg-type]
    scenario.frames["inv_cost"] = scaled.frames["inv_cost"]
    with pytest.raises(ValueError, match="not on the same SSP"):
        workflow.ssp1_cost_state(scenario)  # type: ignore[arg-type]

    # Neither the SSP2 nor the SSP1 costs
    scenario = CostScenario()
    scenario.frames["inv_cost"]["value"] *= 1.01
    with pytest.raises(ValueError, match="hold neither"):
        workflow.ssp1_cost_state(scenario)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "name, scaled, solved",
    [
        ("chn_baseline_sf_growth_mid_cost_ssp1", True, True),
        ("chn_baseline_sf_growth_mid_cost_ssp1", False, False),
        ("chn_baseline_sf_growth_mid_cost_mid", False, True),
        ("chn_baseline", False, True),
    ],
)
def test_solve_checks_ssp1_costs(name, scaled, solved) -> None:
    scenario = CostScenario(name=name)
    if scaled:
        workflow.apply_ssp1_costs(scenario)  # type: ignore[arg-type]

    if solved:
        workflow.solve(SimpleNamespace(), scenario)  # type: ignore[arg-type]
    else:
        with pytest.raises(ValueError, match="named for SSP1 costs but holds SSP2"):
            workflow.solve(SimpleNamespace(), scenario)  # type: ignore[arg-type]
    assert scenario.solved is solved


@pytest.mark.parametrize("cost", ["ssp1", "lo", "mid"])
def test_apply_sensitivity_cost_level(monkeypatch, cost) -> None:
    called: list[str] = []
    monkeypatch.setattr(
        workflow, "apply_ssp1_costs", lambda scenario: called.append("ssp1")
    )
    monkeypatch.setattr(
        workflow, "apply_cost_sensitivity", lambda s, *, cost: called.append(cost)
    )
    scenario = CostScenario()

    workflow.apply_sensitivity(
        SimpleNamespace(),  # type: ignore[arg-type]
        scenario,  # type: ignore[arg-type]
        growth="mid",
        cost=cost,
    )

    assert called == [cost]
    # A failure while writing the SSP1 costs must leave nothing half-written
    assert [discard for _, discard in scenario.transactions] == [cost == "ssp1"]
    with pytest.raises(ValueError, match="cost must be one of"):
        workflow.apply_sensitivity(
            SimpleNamespace(),  # type: ignore[arg-type]
            scenario,  # type: ignore[arg-type]
            cost="ssp2",
        )


def test_generate_cost_ssp1(nh3_context) -> None:
    nh3_context.sens_cost = "ssp1"
    wf = workflow.generate(nh3_context)

    assert wf.graph["sensitivity added"][0].kwargs["cost"] == "ssp1"
    # Scenarios after the sensitivity step carry the level; those before do not
    targets = {
        "sensitivity added": "chn_baseline_growth_mid_cost_ssp1",
        "baseline_sf added": "chn_baseline_sf_growth_mid_cost_ssp1",
        "nz2060_sf added": "chn_nz2060_sf_growth_mid_cost_ssp1",
        "baseline added": "chn_baseline",
        "nz2060 added": "chn_nz2060",
    }
    for step, scenario in targets.items():
        assert wf.guess_target(step, "scenario")[0]["scenario"] == scenario
    assert wf.graph["nz2060 added"][2] == "baseline added"
