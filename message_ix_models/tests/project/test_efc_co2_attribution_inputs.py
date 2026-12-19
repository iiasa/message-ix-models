"""Tests of the input builder of the CO2 attribution on manufactured dumps.

The manufactured system: coal is extracted (0.7 Mt C per GWa), passes coal_t_d
(10 % loss) and is burnt in two vintages of coal_ppl (2.5 and 2.0 GWa coal per
GWa electricity) and in coal_i; electricity passes elec_t_d (10 % loss) to
elec_i. A coal heat plant makes district heat that heat_i takes only in part.
A coal hydrogen plant co-produces electricity and captures CO2 that is stored.
"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

from message_ix_models.project.efc.co2_attribution import attribution
from message_ix_models.project.efc.co2_attribution import build_inputs as B

REGION = "R12_CHN"
E = 0.031536


def check(name: str, ok: bool, detail: str = "") -> None:
    assert ok, f"{name}: {detail}" if detail else name


def raises(name: str, fn, exc: type, needle: str) -> None:
    try:
        fn()
    except exc as err:
        check(name, needle in str(err), f"message {err!r} lacks {needle!r}")
        return
    except Exception as err:  # noqa: BLE001 - a different exception is the failure being reported
        check(name, False, f"raised {type(err).__name__}: {err}")
        return
    check(name, False, f"no {exc.__name__} raised")


# --- manufactured dumps ---------------------------------------------------------


def tech(name, act, inputs=(), outputs=(), co2=0.0, mode="M1", coef_by_vtg=None):
    """act: {vintage: activity}; inputs/outputs: (commodity, level, coefficient); co2: CO2_Emission per activity."""  # noqa: E501
    return {
        "name": name,
        "mode": mode,
        "act": act,
        "inputs": list(inputs),
        "outputs": list(outputs),
        "co2": co2,
        "coef_by_vtg": coef_by_vtg or {},
    }


def write_dump(folder: Path, techs: list[dict], year: int = 2030) -> Path:
    folder.mkdir(parents=True)
    act, inp, out, rel = [], [], [], []
    for t in techs:
        for vtg, lvl in t["act"].items():
            act.append(
                {
                    "node_loc": REGION,
                    "technology": t["name"],
                    "year_vtg": vtg,
                    "year_act": year,
                    "mode": t["mode"],
                    "time": "year",
                    "lvl": lvl,
                    "mrg": 0.0,
                }
            )
            scale = t["coef_by_vtg"].get(vtg, 1.0)
            for c, lv, v in t["inputs"]:
                inp.append(
                    {
                        "node_loc": REGION,
                        "technology": t["name"],
                        "year_vtg": vtg,
                        "year_act": year,
                        "mode": t["mode"],
                        "node_origin": REGION,
                        "commodity": c,
                        "level": lv,
                        "time": "year",
                        "time_origin": "year",
                        "value": v * scale,
                        "unit": "GWa",
                    }
                )
            for c, lv, v in t["outputs"]:
                out.append(
                    {
                        "node_loc": REGION,
                        "technology": t["name"],
                        "year_vtg": vtg,
                        "year_act": year,
                        "mode": t["mode"],
                        "node_dest": REGION,
                        "commodity": c,
                        "level": lv,
                        "time": "year",
                        "time_dest": "year",
                        "value": v,
                        "unit": "GWa",
                    }
                )
        if t["co2"]:
            rel.append(
                {
                    "relation": "CO2_Emission",
                    "node_rel": REGION,
                    "year_rel": year,
                    "node_loc": REGION,
                    "technology": t["name"],
                    "year_act": year,
                    "mode": t["mode"],
                    "value": t["co2"],
                    "unit": "???",
                }
            )
    pd.DataFrame(act).to_parquet(folder / "var_ACT.parquet")
    pd.DataFrame(inp).to_parquet(folder / "par_input.parquet")
    pd.DataFrame(out).to_parquet(folder / "par_output.parquet")
    cols = [
        "relation",
        "node_rel",
        "year_rel",
        "node_loc",
        "technology",
        "year_act",
        "mode",
        "value",
        "unit",
    ]
    pd.DataFrame(rel, columns=cols).to_parquet(folder / "par_relation_activity.parquet")
    return folder


def system(
    coal_i_act: float = 5.0, heat_used: float = 6.0, extra: list[dict] | None = None
) -> list[dict]:
    coal_use = (
        2.5 * 10 + 2.0 * 30 + coal_i_act + 10.0 + 8.0
    )  # coal_ppl vintages, coal_i, coal_hpl, h2 plant
    extracted = coal_use / 0.9
    elec_secondary = 10 + 30 + 1.0  # coal_ppl plus the hydrogen plant's co-product
    techs = [
        tech(
            "coal_extr", {2030: extracted}, outputs=[("coal", "primary", 1.0)], co2=0.7
        ),
        tech(
            "coal_t_d",
            {2030: extracted},
            inputs=[("coal", "primary", 1.0)],
            outputs=[("coal", "final", 0.9)],
        ),
        tech(
            "coal_ppl",
            {2020: 10.0, 2025: 30.0},
            inputs=[("coal", "final", 2.5)],
            outputs=[("electr", "secondary", 1.0)],
            coef_by_vtg={2025: 0.8},
        ),
        tech(
            "coal_i",
            {2030: coal_i_act},
            inputs=[("coal", "final", 1.0)],
            outputs=[("i_therm", "useful", 0.8)],
        ),
        tech(
            "elec_t_d",
            {2030: elec_secondary},
            inputs=[("electr", "secondary", 1.0)],
            outputs=[("electr", "final", 0.9)],
        ),
        tech(
            "elec_i",
            {2030: elec_secondary * 0.9},
            inputs=[("electr", "final", 1.0)],
            outputs=[("i_therm", "useful", 1.0)],
        ),
        tech(
            "coal_hpl",
            {2030: 10.0},
            inputs=[("coal", "final", 1.0)],
            outputs=[("d_heat", "final", 1.0)],
        ),
        tech(
            "heat_i",
            {2030: heat_used},
            inputs=[("d_heat", "final", 1.0)],
            outputs=[("i_therm", "useful", 1.0)],
        ),
        tech(
            "h2_coal_ccs",
            {2030: 1.0},
            inputs=[("coal", "final", 8.0)],
            outputs=[
                ("hydrogen", "final", 3.0),
                ("electr", "secondary", 1.0),
                ("fic_co2", "secondary", 0.5),
            ],
        ),
        tech(
            "h2_i",
            {2030: 3.0},
            inputs=[("hydrogen", "final", 1.0)],
            outputs=[("i_therm", "useful", 1.0)],
        ),
        tech(
            "co2_stor", {2030: 0.5}, inputs=[("fic_co2", "secondary", 1.0)], co2=-0.98
        ),
    ]
    total = 0.7 * extracted - 0.98 * 0.5
    techs.append(tech("CO2_TCE", {2030: total}, co2=-1.0))
    return techs + (extra or [])


def maps() -> dict[str, pd.DataFrame]:
    cols = [
        "technology",
        "mode",
        "role",
        "carrier",
        "service",
        "group",
        "label",
        "source",
        "category",
        "process",
        "serves",
        "line",
        "note",
    ]
    rows = [
        ("coal_extr", ".*", "extract", "coal"),
        ("coal_t_d", ".*", "transfer", "coal"),
        ("coal_ppl", ".*", "power", "", "", "", "", "coal", "unabated fossil"),
        ("coal_i", ".*", "end_use", "", "industrial heat", "coal", "none"),
        ("elec_t_d", ".*", "transfer", "electricity"),
        (
            "elec_i",
            ".*",
            "end_use",
            "",
            "industrial heat",
            "electricity",
            "electrification",
        ),
        ("coal_hpl", ".*", "convert", "district heat"),
        (
            "heat_i",
            ".*",
            "end_use",
            "",
            "industrial heat",
            "district heat",
            "fuel shift: other",
        ),
        (
            "h2_coal_ccs",
            ".*",
            "convert",
            "hydrogen",
            "",
            "",
            "",
            "cogeneration coal with capture",
            "fossil with capture",
        ),
        (
            "h2_i",
            ".*",
            "end_use",
            "",
            "industrial heat",
            "hydrogen",
            "fuel shift: hydrogen",
        ),
        ("co2_stor", ".*", "co2_storage"),
        ("CO2_TCE", ".*", "total"),
    ]
    tech_df = pd.DataFrame(
        [dict(zip(cols, r + ("",) * (len(cols) - len(r)))) for r in rows], columns=cols
    )
    commodities = pd.DataFrame(
        [
            ("coal", "primary|final", "coal", "0.031536", ""),
            ("electr", "secondary|final", "electricity", "0.031536", ""),
            ("d_heat", "final", "district heat", "0.031536", ""),
            ("hydrogen", "final", "hydrogen", "0.031536", ""),
            ("i_therm", "useful", "", "", ""),
            ("fic_co2", "secondary", "", "", ""),
        ],
        columns=["commodity", "level", "carrier", "factor", "note"],
    )
    services = pd.DataFrame(
        [
            (
                "industrial heat",
                "industry",
                "domestic",
                "",
                "",
                "i_therm@useful",
                "GWa",
                "",
            )
        ],
        columns=[
            "service",
            "sector",
            "kind",
            "factor",
            "serves",
            "outputs",
            "unit",
            "note",
        ],
    )
    carriers = pd.DataFrame(
        [
            ("coal", "direct", "", "EJ", "31.7098", "line", ""),
            ("electricity", "produced", "power", "EJ", "31.7098", "line", ""),
            ("district heat", "produced", "other", "EJ", "31.7098", "line", ""),
            ("hydrogen", "produced", "hydrogen", "EJ", "31.7098", "line", ""),
        ],
        columns=["carrier", "kind", "label", "unit", "gwa_per_unit", "surplus", "note"],
    )
    return {
        "technologies": tech_df,
        "commodities": commodities,
        "services": services,
        "carriers": carriers,
    }


def run(
    tmp: Path, base: list[dict], pol: list[dict], m=None, absorb=None, years=(2030,)
):
    if tmp.exists():
        shutil.rmtree(tmp)
    dumps = {
        "base": write_dump(tmp / "base", base),
        "pol": write_dump(tmp / "pol", pol),
    }
    return B.build(dumps, maps=m or maps(), absorb=absorb, years=years)


def row(df, **kw):
    sel = df
    for k, v in kw.items():
        sel = sel[sel[k] == v]
    if len(sel) != 1:
        raise AssertionError(f"{len(sel)} rows for {kw}")
    return sel.iloc[0]


def test_build_inputs() -> None:
    tmp = Path(tempfile.mkdtemp(prefix="test_build_inputs_"))
    try:
        # 1. Happy path: tables pass the calculator's checks and the identity reproduces the model total.  # noqa: E501
        tables, notes, resolved, contents = run(
            tmp / "t1", system(), system(coal_i_act=15.0)
        )
        written = tmp / "tables"
        B.write_tables(tables, written)
        back = B.read_tables(written)
        records = attribution.validate(back, "base", "pol")
        check("happy: calculator input checks pass", True)
        for s, o in (("base", "pol"), ("pol", "base")):
            st, ot = (
                attribution.build_state(records, s, 2030),
                attribution.build_state(records, o, 2030),
            )
            gap = attribution.gap_of(st, ot)
            check(f"happy: gap is zero in {s}", abs(gap) < 1e-9, f"gap {gap}")
        out = attribution.attribute(back, "base", "pol")
        f = out["factors"].groupby("factor")["value"].sum().sum()
        tot = back["totals"].set_index("scenario")["co2"]
        check(
            "happy: factors sum to the reduction",
            abs(f - (tot["base"] - tot["pol"])) < 1e-9,
            f"{f} vs {tot['base'] - tot['pol']}",
        )

        c = tables["carriers"][tables["carriers"]["scenario"] == "base"]
        # 2. Vintage: 10 x 2.5 + 30 x 2.0 = 85 GWa coal, not 40 x mean(2.5, 2.0) = 90.
        ci = tables["carrier_inputs"]
        coal_to_power = row(
            tables["power_inputs"], scenario="base", source="coal", input_carrier="coal"
        )["amount"]
        check(
            "vintage: coal to coal_ppl is activity x coefficient per vintage (85 GWa)",
            abs(coal_to_power - 85 * E) < 1e-12,
            f"{coal_to_power / E} GWa",
        )
        check(
            "vintage: the wrong reading (90 GWa) is not what was built",
            abs(coal_to_power - 90 * E) > 1e-6,
        )

        # 3. Chain counted once: coal delivered is what its users take at final (108 GWa, of which 4 GWa  # noqa: E501
        # made heat nobody used and is removed: 104), not primary + final (228 GWa).
        coal = row(c, carrier="coal")
        users = 85 + 5 + 10 + 8
        check(
            "chain: coal delivered counts the fuel once (104 GWa)",
            abs(coal["delivered"] - (users - 4) * E) < 1e-12,
            f"{coal['delivered'] / E} GWa",
        )
        extracted = users / 0.9
        check(
            "chain: coal direct CO2 is the extraction row less the unused share",
            abs(coal["direct_co2"] - 0.7 * extracted * B.MTC * (users - 4) / users)
            < 1e-9,
        )
        elec = row(c, carrier="electricity")
        own = row(
            ci, scenario="base", carrier="electricity", input_carrier="electricity"
        )["amount"]
        check(
            "chain: electricity's transport loss is taken by electricity (4.1 GWa)",
            abs(own - 4.1 * E) < 1e-12,
            f"{own / E}",
        )
        check(
            "chain: electricity delivered = final use + loss",
            abs(elec["delivered"] - (41 * 0.9 + 4.1) * E) < 1e-12,
        )

        # 4. Co-product split by energy: hydrogen 3, electricity 1 from 8 coal -> 6 and 2.  # noqa: E501
        h2_coal = row(ci, scenario="base", carrier="hydrogen", input_carrier="coal")[
            "amount"
        ]
        cog = row(
            tables["power_inputs"],
            scenario="base",
            source="cogeneration coal with capture",
            input_carrier="coal",
        )["amount"]
        check(
            "co-product: hydrogen takes 6 of 8 coal",
            abs(h2_coal - 6 * E) < 1e-12,
            f"{h2_coal / E}",
        )
        check(
            "co-product: the electricity share is a power source input (2 coal)",
            abs(cog - 2 * E) < 1e-12,
        )
        # 5. Capture credit: 0.98 of 0.5 Mt C stored, split 3:1 between hydrogen and electricity.  # noqa: E501
        h2 = row(c, carrier="hydrogen")
        check(
            "capture: hydrogen direct CO2 is minus its share of the stored CO2",
            abs(h2["direct_co2"] + 0.75 * 0.49 * B.MTC) < 1e-12,
            f"{h2['direct_co2']}",
        )
        check(
            "capture: electricity's share sits on the co-generation source",
            abs(
                row(
                    tables["power_mix"],
                    scenario="base",
                    source="cogeneration coal with capture",
                )["co2"]
                + 0.25 * 0.49 * B.MTC
            )
            < 1e-12,
        )

        # 6. Unused output: heat_i takes 6 of 10 heat; 4/10 of coal_hpl's coal goes to the line.  # noqa: E501
        heat = row(c, carrier="district heat")
        check(
            "unused: heat delivered is what is used (6 GWa)",
            abs(heat["delivered"] - 6 * E) < 1e-12,
        )
        coal_ci = coal["direct_co2"] / coal["delivered"]
        unused = row(tables["lines"], scenario="base", line="unused output")["co2"]
        check(
            "unused: the line is 4 GWa coal at coal intensity",
            abs(unused - 4 * E * coal_ci) < 1e-9,
            f"{unused} vs {4 * E * coal_ci}",
        )
        tables_a, *_ = run(
            tmp / "t6", system(), system(coal_i_act=15.0), absorb={"district heat"}
        )
        ua = row(tables_a["lines"], scenario="base", line="unused output")["co2"]
        heat_a = row(
            tables_a["carrier_inputs"],
            scenario="base",
            carrier="district heat",
            input_carrier="coal",
        )
        check(
            "unused, absorb: no line, all 10 GWa coal charged to the heat used",
            abs(ua) < 1e-12 and abs(heat_a["amount"] - 10 * E) < 1e-12,
        )
        check(
            "unused, absorb: the total does not move",
            abs(
                row(tables_a["totals"], scenario="base")["co2"]
                - row(tables["totals"], scenario="base")["co2"]
            )
            < 1e-12,
        )

        # 7. Contents table: extraction content in Mt CO2 per EJ.
        cc = row(contents, scenario="base", technology="coal_extr")
        check(
            "contents: coal content 0.7 Mt C per GWa",
            abs(cc["content"] - 0.7 * B.MTC / E) < 1e-9,
        )

        # Failure paths.
        raises(
            "unmapped: an active technology without a mapping stops the run",
            lambda: run(
                tmp / "f1", system(extra=[tech("mystery_tech", {2030: 1.0})]), system()
            ),
            ValueError,
            "mystery_tech|M1",
        )
        raises(
            "unmapped commodity stops the run",
            lambda: run(
                tmp / "f2",
                system(
                    extra=[
                        tech(
                            "coal_i",
                            {2030: 1.0},
                            outputs=[("foo", "bar", 1.0)],
                            mode="M2",
                        )
                    ]
                ),
                system(),
            ),
            ValueError,
            "foo@bar",
        )
        m = maps()
        m["technologies"].loc[m["technologies"]["technology"] == "coal_i", "role"] = (
            "end_use"
        )
        booked = system()
        booked[3]["co2"] = 0.1
        raises(
            "a CO2_Emission row no rule consumes stops the run",
            lambda: run(tmp / "f3", booked, system(), m=m),
            ValueError,
            "coal_i|M1",
        )
        gain = system()
        gain[4]["outputs"] = [("electr", "final", 1.1)]
        raises(
            "a transfer that gives out more than it takes stops the run",
            lambda: run(tmp / "f4", gain, system()),
            ValueError,
            "unit factor",
        )
        raises(
            "a missing dump file raises FileNotFoundError",
            lambda: B.load_dump(tmp / "nowhere"),
            FileNotFoundError,
            "var_ACT",
        )
        raises(
            "a scenario-year without flows is an error, not a zero",
            lambda: run(tmp / "f5", system(), system(), years=(2030, 2035)),
            ValueError,
            "no flows",
        )
        raises(
            "absorb naming an unknown carrier stops the run",
            lambda: run(tmp / "f6", system(), system(), absorb={"nonsense"}),
            ValueError,
            "nonsense",
        )
        over = system()
        over[7]["act"] = {2030: 12.0}  # heat_i takes more heat than coal_hpl makes
        raises(
            "a carrier used more than supplied stops the run",
            lambda: run(tmp / "f7", over, system()),
            ValueError,
            "used more than supplied",
        )
        # Boundary: zero activity of a mapped technology is inactive and not an error.
        idle = system(extra=[tech("mystery_tech", {2030: 0.0})])
        try:
            run(tmp / "b1", idle, system())
            check("boundary: an inactive unmapped technology is ignored", True)
        except ValueError as err:
            check(
                "boundary: an inactive unmapped technology is ignored", False, str(err)
            )
        # NaN in a coefficient must not pass silently.
        nan = system()
        nan[3]["inputs"] = [("coal", "final", np.nan)]
        raises(
            "boundary: a NaN coefficient stops the run",
            lambda: run(tmp / "b2", nan, system()),
            ValueError,
            "NaN",
        )
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def _freight(tkm_per_vehicle: float) -> list[dict]:
    """6 coal extracted and 4 imported lose 10 % on the way to 9 of truck output."""
    return [
        tech("coal_extr", {2030: 6.0}, outputs=[("coal", "primary", 1.0)], co2=0.7),
        tech("coal_imp", {2030: 4.0}, outputs=[("coal", "primary", 1.0)], co2=0.6),
        tech(
            "coal_t_d",
            {2030: 10.0},
            inputs=[("coal", "primary", 1.0)],
            outputs=[("coal", "final", 0.9)],
        ),
        tech(
            "truck",
            {2030: 9.0},
            inputs=[("coal", "final", 1.0)],
            outputs=[("veh", "useful", 1.0)],
        ),
        tech(
            "truck usage",
            {2030: 9.0},
            inputs=[("veh", "useful", 1.0)],
            outputs=[("tkm", "useful", tkm_per_vehicle)],
        ),
        tech("CO2_TCE", {2030: 6.0 * 0.7 + 4.0 * 0.6}, co2=-1.0),
    ]


def _freight_maps() -> dict[str, pd.DataFrame]:
    m = maps()
    cols = list(m["technologies"].columns)
    rows = [
        ("coal_extr", ".*", "extract", "coal"),
        ("coal_imp", ".*", "import", "coal"),
        ("coal_t_d", ".*", "transfer", "coal"),
        ("truck", ".*", "end_use", "", "freight", "coal", "none"),
        ("truck usage", ".*", "exclude"),
        ("CO2_TCE", ".*", "total"),
    ]
    m["technologies"] = pd.DataFrame(
        [dict(zip(cols, r + ("",) * (len(cols) - len(r)))) for r in rows], columns=cols
    )
    m["commodities"] = pd.DataFrame(
        [
            ("coal", "primary|final", "coal", "0.031536", ""),
            ("veh", "useful", "", "", ""),
            ("tkm", "useful", "", "", ""),
        ],
        columns=list(m["commodities"].columns),
    )
    m["services"] = pd.DataFrame(
        [("freight", "transport", "domestic", "", "", "veh@useful", "truck usage")],
        columns=["service", "sector", "kind", "factor", "serves", "outputs", "usage"],
    ).assign(unit="tonne-km", note="")
    return m


def test_usage_scale_and_shared_losses(tmp_path) -> None:
    tables, notes, *_ = run(
        tmp_path / "u", _freight(10.0), _freight(40.0), m=_freight_maps()
    )
    eu = tables["end_use"]
    got = (
        row(eu, scenario="base")["service_delivered"],
        row(eu, scenario="pol")["service_delivered"],
    )
    check(
        "usage: 9 units of truck output are 90 and 360 tonne-km",
        np.allclose(got, (90.0, 360.0)),
        str(got),
    )
    # Losses shared: 4 imported arrive as 3.6 with the same carbon, so the domestic
    # unit stays 0.7 / 0.6 times the import content, as at the mine and the border.
    coal = row(tables["carriers"], scenario="base", carrier="coal")
    check(
        "direct fuel imports are counted as what arrives",
        abs(coal["imports"] - 3.6 * E) < 1e-12
        and abs(coal["delivered"] - 9.0 * E) < 1e-12,
        f"{coal['imports']}, {coal['delivered']}",
    )
    domestic_unit = coal["direct_co2"] / (coal["delivered"] - coal["imports"])
    check(
        "domestic and imported coal lose alike",
        abs(domestic_unit / coal["import_content"] - 0.7 / 0.6) < 1e-12,
        f"{domestic_unit / coal['import_content']}",
    )
    no_usage = _freight(10.0)
    no_usage[4]["act"] = {2030: 0.0}
    raises(
        "a service with usage technologies that do not run stops the build",
        lambda: run(tmp_path / "n", no_usage, _freight(40.0), m=_freight_maps()),
        ValueError,
        "no active usage technology",
    )


def test_unused_output_leaves_imports_whole(tmp_path) -> None:
    """Heat: 10 made from coal and 5 imported, 6 used. The 9 unused are domestic."""
    m = maps()
    cols = list(m["technologies"].columns)
    imp = dict(zip(cols, ("heat_imp", ".*", "import", "district heat") + ("",) * 9))
    m["technologies"] = pd.concat(
        [m["technologies"], pd.DataFrame([imp])], ignore_index=True
    )
    extra = [tech("heat_imp", {2030: 5.0}, outputs=[("d_heat", "final", 1.0)])]
    tables, notes, *_ = run(
        tmp_path / "h", system(extra=extra), system(extra=extra), m=m
    )
    heat = row(tables["carriers"], scenario="base", carrier="district heat")
    check(
        "imports of a produced carrier stay whole: 5 of the 6 delivered",
        abs(heat["imports"] - 5.0 * E) < 1e-12
        and abs(heat["delivered"] - 6.0 * E) < 1e-12,
        f"{heat['imports'] / E}, {heat['delivered'] / E}",
    )
    used = row(
        tables["carrier_inputs"],
        scenario="base",
        carrier="district heat",
        input_carrier="coal",
    )["amount"]
    check("one tenth of the heat plant's coal is kept", abs(used - 1.0 * E) < 1e-12)
