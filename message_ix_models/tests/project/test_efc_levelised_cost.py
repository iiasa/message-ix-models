import logging

import pandas as pd
import pytest

from message_ix_models.project.efc.levelised_cost import (
    BOUND_ITEMS,
    NOT_COSTED,
    OLD_VINTAGES,
    _emission_note,
    _merge_identical_modes,
    cost_table,
    crf,
    emission_price,
    levelised_cost,
    load,
    open_readonly,
    order_columns,
    plot,
)

Y = 2030
N = "R12_CHN"
G = "R12_GLB"


def _df(rows: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(rows)


def _data() -> dict[str, pd.DataFrame]:
    """Plant 'a' with two modes; 'trade' has no inv_cost; 'legacy' only old vintages.

    Rows that the cost must ignore: vintage 2025 of 'a', the summer price of gas, gas
    priced at N (the input comes from G), a relation cost at G, a relation in 2035,
    'P' at level 'final' (a by-product, not the product), an inv_cost of 'trade' for
    2025, a tax in 2035, and a bound on 'a' M2 in 2035.
    """
    new = dict(node_loc=N, year_vtg=Y, year_act=Y)
    old = dict(node_loc=N, year_vtg=2025, year_act=Y)
    into = dict(time="year", time_origin="year")
    out = dict(time="year", time_dest="year")
    a1 = dict(technology="a", mode="M1")
    a2 = dict(technology="a", mode="M2")

    def price(node, commodity, level, value, time="year"):
        return dict(
            node=node,
            commodity=commodity,
            level=level,
            year=Y,
            time=time,
            lvl=value,
            mrg=0.0,
        )

    def relation(name, year_rel, node_rel, value, **tech):
        return dict(
            relation=name,
            node_rel=node_rel,
            year_rel=year_rel,
            node_loc=N,
            year_act=Y,
            value=value,
            **tech,
        )

    def emission(type_emission, value, node=N, type_tec="all"):
        return dict(
            node=node,
            type_emission=type_emission,
            type_tec=type_tec,
            year=Y,
            lvl=value,
            mrg=0.0,
        )

    def tax(type_emission, value, node=N, type_tec="all", type_year=str(Y)):
        return dict(
            node=node,
            type_emission=type_emission,
            type_tec=type_tec,
            type_year=type_year,
            value=value,
        )

    data = {
        "inv_cost": _df(
            [
                dict(node_loc=N, technology="a", year_vtg=Y, value=1000.0),
                dict(node_loc=N, technology="a", year_vtg=2025, value=5000.0),
                dict(node_loc=N, technology="trade", year_vtg=2025, value=5.0),
            ]
        ),
        "technical_lifetime": _df(
            [
                dict(node_loc=N, technology="a", year_vtg=Y, value=20.0),
                dict(node_loc=N, technology="a", year_vtg=2025, value=10.0),
            ]
        ),
        "construction_time": _df(
            [
                dict(node_loc=N, technology="a", year_vtg=Y, value=2.0),
                dict(node_loc=N, technology="a", year_vtg=2025, value=9.0),
            ]
        ),
        "fix_cost": _df(
            [
                dict(new, technology="a", value=30.0),
                dict(old, technology="a", value=999.0),
            ]
        ),
        "var_cost": _df(
            [
                dict(new, **a1, time="year", value=5.0),
                dict(old, **a1, time="year", value=77.0),
            ]
        ),
        "capacity_factor": _df(
            [
                dict(new, technology="a", time="year", value=0.9),
                dict(old, technology="a", time="year", value=0.1),
            ]
        ),
        "operation_factor": _df(
            [dict(new, technology="a", value=0.8), dict(old, technology="a", value=0.1)]
        ),
        "input": _df(
            [
                dict(
                    new,
                    **a1,
                    **into,
                    node_origin=G,
                    commodity="gas",
                    level="sec",
                    value=2.0,
                ),
                dict(
                    new,
                    **a2,
                    **into,
                    node_origin=N,
                    commodity="electr",
                    level="sec",
                    value=3.0,
                ),
                dict(
                    old,
                    **a1,
                    **into,
                    node_origin=G,
                    commodity="gas",
                    level="sec",
                    value=99.0,
                ),
                dict(
                    new,
                    technology="trade",
                    mode="M1",
                    **into,
                    node_origin=N,
                    commodity="gas",
                    level="sec",
                    value=1.0,
                ),
            ]
        ),  # fmt: skip
        "output": _df(
            [
                dict(
                    new, **a1, **out, node_dest=N, commodity="P", level="sec", value=2.0
                ),
                dict(
                    new,
                    **a1,
                    **out,
                    node_dest=N,
                    commodity="d_heat",
                    level="sec",
                    value=0.5,
                ),
                dict(
                    new, **a2, **out, node_dest=N, commodity="P", level="sec", value=1.0
                ),
                dict(
                    new,
                    **a2,
                    **out,
                    node_dest=N,
                    commodity="P",
                    level="final",
                    value=0.25,
                ),
                dict(
                    old, **a1, **out, node_dest=N, commodity="P", level="sec", value=7.0
                ),
                dict(
                    new,
                    technology="trade",
                    mode="M1",
                    **out,
                    node_dest=N,
                    commodity="P",
                    level="sec",
                    value=1.0,
                ),
                dict(
                    old,
                    technology="legacy",
                    mode="M1",
                    **out,
                    node_dest=N,
                    commodity="P",
                    level="sec",
                    value=1.0,
                ),
            ]
        ),  # fmt: skip
        "emission_factor": _df(
            [
                dict(new, **a1, emission="CH4_x", value=0.3),
                dict(new, **a2, emission="CO2_book", value=9.0),
                dict(old, **a1, emission="CH4_x", value=50.0),
            ]
        ),
        "relation_activity": _df(
            [
                relation("r_cost", Y, N, 2.0, **a1),
                relation("r_free", Y, N, 4.0, **a1),
                relation("r_bound", 2035, N, 1.0, **a1),
            ]
        ),
        "relation_cost": _df(
            [
                dict(relation="r_cost", node_rel=N, year_rel=Y, value=1.5),
                dict(relation="r_cost", node_rel=G, year_rel=Y, value=100.0),
                dict(relation="r_bound", node_rel=N, year_rel=2035, value=1000.0),
            ]
        ),
        "relation_upper": _df(
            [dict(relation="r_bound", node_rel=N, year_rel=2035, value=5.0)]
        ),
        "relation_lower": pd.DataFrame(
            columns=["relation", "node_rel", "year_rel", "value"]
        ),
        "PRICE_COMMODITY": _df(
            [
                price(G, "gas", "sec", 15.0),
                price(G, "gas", "sec", 1000.0, time="summer"),
                price(N, "gas", "sec", 10.0),
                price(N, "electr", "sec", 20.0),
                price(N, "d_heat", "sec", 4.0),
                price(N, "P", "sec", 60.0),
                price(N, "P", "final", 80.0),
            ]
        ),
        # CH4_x is in a non-CO2 basket (scaling 0.1, taxed 50 at N and 10 at World)
        # and in its own type CH4_TCE: 5 + 1. The stored prices agree with the taxes.
        # CO2_book is in no taxed type.
        "tax_emission": _df(
            [
                tax("nonCO2", 50.0),
                tax("nonCO2", 10.0, node="World"),
                tax("nonCO2", 1000.0, type_year="2035"),
            ]
        ),
        "bound_emission": pd.DataFrame(
            columns=["node", "type_emission", "type_tec", "type_year", "value"]
        ),
        "PRICE_EMISSION": _df(
            [
                emission("nonCO2", 50.0),
                emission("CH4_TCE", 5.0),
                emission("nonCO2", 10.0, node="World"),
                emission("CH4_TCE", 1.0, node="World"),
            ]
        ),
        "emission_scaling": _df(
            [
                dict(type_emission="nonCO2", emission="CH4_x", value=0.1),
                dict(type_emission="CH4_TCE", emission="CH4_x", value=1.0),
            ]
        ),
        "cat_emission": _df(
            [
                dict(type_emission="nonCO2", emission="CH4_x"),
                dict(type_emission="CH4_TCE", emission="CH4_x"),
                dict(type_emission="unpriced", emission="CO2_book"),
            ]
        ),
        "cat_year": _df(
            [
                dict(type_year=str(Y), year=Y),
                dict(type_year="2035", year=2035),
                dict(type_year="cumulative", year=Y),
                dict(type_year="cumulative", year=2035),
            ]
        ),
        # As on the platform: the mapping to type_tec "all" is not stored.
        "cat_tec": _df([dict(type_tec="investment_other", technology="a")]),
        "map_spatial_hierarchy": _df(
            [
                dict(lvl_spatial="region", node=N, node_parent="World"),
                dict(lvl_spatial="global", node="World", node_parent="World"),
            ]
        ),
        "interestrate": _df([dict(year=Y, value=0.05)]),
        "duration_period": _df([dict(year=Y, value=5)]),
        "ACT": _df(
            [
                dict(new, **a1, time="year", lvl=3.0, mrg=0.0),
                dict(new, **a2, time="year", lvl=1.0, mrg=0.0),
                dict(old, **a1, time="year", lvl=0.5, mrg=0.0),
            ]
        ),
        "CAP_NEW": _df(
            [dict(node_loc=N, technology="a", year_vtg=Y, lvl=4.0, mrg=0.0)]
        ),
    }
    for name, dim in BOUND_ITEMS.items():
        data[name] = pd.DataFrame(columns=["node_loc", "technology", dim, "value"])
    data["bound_activity_up"] = _df(
        [
            dict(node_loc=N, **a1, year_act=Y, time="year", value=9.0),
            dict(node_loc=N, **a2, year_act=2035, time="year", value=9.0),
        ]
    )
    data["growth_activity_up"] = _df(
        [dict(node_loc=N, technology="a", year_act=Y, time="year", value=0.05)]
    )
    return data


def _table(data=None) -> pd.DataFrame:
    return levelised_cost(data or _data(), "P", "sec", N, Y)


def _row(table: pd.DataFrame, tech: str, mode: str) -> pd.Series:
    return table.set_index(["technology", "mode"]).loc[(tech, mode)]


CAPITAL = 1000 * 1.05**2 * crf(0.05, 20) / (0.9 * 0.8)
FIX = 30 / (0.9 * 0.8)
#: Present value of paying the investment over a 5-year period, not before it.
DELAY = (1 - 1.05**-5) / (0.05 * 5)


def _bound(data, type_emission, node=N, type_year=str(Y)) -> None:
    data["bound_emission"] = _df(
        [
            dict(
                node=node,
                type_emission=type_emission,
                type_tec="all",
                type_year=type_year,
                value=1.0,
            )
        ]
    )


def test_crf() -> None:
    assert crf(0.05, 20) == pytest.approx(0.0802426, rel=1e-6)
    assert crf(0.0, 20) == pytest.approx(1 / 20)
    with pytest.raises(ValueError, match="rate >= 0"):
        crf(-0.01, 20)
    with pytest.raises(ValueError, match="lifetime > 0"):
        crf(0.05, 0)


def test_levelised_cost() -> None:
    result = _table()
    for tech, note in (("trade", NOT_COSTED), ("legacy", OLD_VINTAGES)):
        row = _row(result, tech, "M1")
        assert row["note"] == note and pd.isna(row["gross"])
    assert _row(result, "legacy", "M1")["activity"] == 0.0

    # M1: 2 units of product per unit of activity, so every term is halved
    m1 = _row(result, "a", "M1")
    assert m1["capital"] == pytest.approx(CAPITAL / 2)
    assert m1["fix"] == pytest.approx(FIX / 2)
    assert m1["var"] == pytest.approx(5 / 2)
    assert m1["in_gas"] == pytest.approx(2 * 15 / 2)  # priced at node_origin G
    assert m1["em_CH4_x"] == pytest.approx(0.3 * (5 + 1) / 2)
    assert m1["relation_cost"] == pytest.approx(2 * 1.5 / 2)
    gross = (CAPITAL + FIX + 5 + 30 + 0.3 * 6 + 3) / 2
    assert m1["gross"] == pytest.approx(gross)
    assert m1["out_d_heat"] == pytest.approx(0.5 * 4 / 2)
    assert m1["net"] == pytest.approx(gross - 1)
    assert m1["capital_model"] == pytest.approx(CAPITAL * DELAY / 2)
    assert m1["net_model"] == pytest.approx(gross - 1 - CAPITAL * (1 - DELAY) / 2)
    assert m1["relations"] == "r_bound@2035, r_cost@2030"
    assert m1["bounds"] == "bound_activity_up, growth_activity_up"
    assert m1["note"] == ""
    assert m1["activity"] == 3.5 and m1["new_capacity"] == 4.0  # all vintages

    # M2: own inputs only, no var_cost row (0), P@final credited as a by-product
    m2 = _row(result, "a", "M2")
    assert pd.isna(m2["in_gas"]) and m2["in_electr"] == pytest.approx(60)
    assert m2["var"] == 0.0 and m2["emissions"] == 0.0
    assert m2["product_per_activity"] == 1.0
    assert m2["gross"] == pytest.approx(CAPITAL + FIX + 60)
    assert m2["out_P"] == pytest.approx(0.25 * 80)
    assert m2["net"] == pytest.approx(m2["gross"] - 20)
    assert m2["bounds"] == "growth_activity_up"
    assert m2["activity"] == 1.0
    assert (result["product_price"] == 60.0).all()


def test_model_defaults() -> None:
    data = _data()
    for name in (
        "fix_cost",
        "capacity_factor",
        "operation_factor",
        "construction_time",
    ):
        data[name] = data[name].iloc[0:0]
    data["interestrate"].loc[0, "value"] = 0.0
    m2 = _row(_table(data), "a", "M2")
    assert m2["capital"] == pytest.approx(1000 / 20)
    assert m2["fix"] == 0.0
    assert m2["capital_model"] == m2["capital"]  # no discounting, no delay


@pytest.mark.parametrize(
    "operation, cf, utilisation", [(1.25, 0.9, 0.9), (0.0, 0.9, 0.9), (0.8, 0.9, 0.72)]
)
def test_utilisation(operation, cf, utilisation) -> None:
    """operation_factor applies only below 1; an explicit 0 of it reads as 1."""
    data = _data()
    data["operation_factor"].loc[0, "value"] = operation
    data["capacity_factor"].loc[0, "value"] = cf
    m2 = _row(_table(data), "a", "M2")
    assert m2["capital"] == pytest.approx(1000 * 1.05**2 * crf(0.05, 20) / utilisation)
    assert m2["fix"] == pytest.approx(30 / utilisation)


def test_capacity_factor_zero() -> None:
    """The model keeps an explicit 0, so the plant cannot run."""
    data = _data()
    data["capacity_factor"].loc[0, "value"] = 0.0
    note = _row(_table(data), "a", "M1")["note"]
    assert note.startswith("not costed") and "capacity_factor 0" in note


def test_emission_price_from_taxes() -> None:
    data = _data()
    assert emission_price(data, "a", N, "CH4_x", Y) == (pytest.approx(6.0), set())
    # A bound on a type without CH4_x, or one not in force in Y, changes nothing
    _bound(data, "unpriced")
    assert emission_price(data, "a", N, "CH4_x", Y) == (pytest.approx(6.0), set())
    _bound(data, "nonCO2", type_year="2035")
    assert emission_price(data, "a", N, "CH4_x", Y) == (pytest.approx(6.0), set())


def test_emission_price_basket() -> None:
    """A basket price overstates a member it does not price.

    TCE = {TCE, CH4 (scaling 6.82)}, TCE_CO2 = {TCE}; only the TCE_CO2 bound is set,
    so CH4's own price is 0 while TCE's price row reads 100.
    """
    data = _data()
    data["cat_emission"] = _df(
        [
            dict(type_emission="TCE", emission="TCE"),
            dict(type_emission="TCE", emission="CH4"),
            dict(type_emission="TCE_CO2", emission="TCE"),
        ]
    )
    data["emission_scaling"] = _df(
        [dict(type_emission="TCE", emission="CH4", value=6.82)]
    )
    data["tax_emission"] = data["tax_emission"].iloc[0:0]
    _bound(data, "TCE_CO2", type_year="cumulative")
    data["PRICE_EMISSION"] = _df(
        [
            dict(node=N, type_emission=t, type_tec="all", year=Y, lvl=100.0, mrg=0.0)
            for t in ("TCE", "TCE_CO2")
        ]
    )
    assert emission_price(data, "a", N, "CH4", Y) == (0.0, set())
    assert emission_price(data, "a", N, "TCE", Y) == (pytest.approx(100.0), {"upper"})


def test_emission_price_under_cap() -> None:
    """Under a cap the smallest reading is used, and the price is flagged."""
    data = _data()
    _bound(data, "nonCO2")
    # World stays exact from its tax (1); at N the readings are 0.1 * 50 and 1 * 5
    assert emission_price(data, "a", N, "CH4_x", Y) == (pytest.approx(6.0), {"upper"})
    # The smaller of 0.1 * 80 and 1 * 7
    data["PRICE_EMISSION"].loc[[0, 1], "lvl"] = [80.0, 7.0]
    assert emission_price(data, "a", N, "CH4_x", Y) == (pytest.approx(8.0), {"upper"})
    # No CH4_TCE row at N and no tax there: CH4_TCE's member marginals are all 0
    no_row = data | {
        "PRICE_EMISSION": data["PRICE_EMISSION"].drop(index=1),
        "tax_emission": data["tax_emission"].query("node != @N"),
    }
    assert emission_price(no_row, "a", N, "CH4_x", Y) == (pytest.approx(1.0), {"upper"})

    m1 = _row(_table(data), "a", "M1")
    assert (
        m1["note"] == "gross and net are upper bounds: emission cap in force on CH4_x"
    )
    assert _row(_table(data), "a", "M2")["note"] == ""

    # A negative factor turns an overstated price into an overstated credit
    data["emission_factor"].loc[0, "value"] = -0.3
    m1 = _row(_table(data), "a", "M1")
    assert m1["note"].startswith("gross and net are lower bounds")
    note = _emission_note({("upper", "x"): 1.0, ("upper", "y"): -1.0})
    assert note.startswith("gross and net are not bounded either way")


def test_emission_scaling() -> None:
    """An explicit 0 for a category member is 1 in the model; negative is refused."""
    data = _data()
    data["emission_scaling"].loc[1, "value"] = 0.0  # CH4_TCE, CH4_x
    tax = dict(data["tax_emission"].iloc[0], type_emission="CH4_TCE", value=7.0)
    data["tax_emission"] = pd.concat([data["tax_emission"], _df([tax])])
    # CH4_x's marginal at N is 0.1 * 50 + 7 = 12: nonCO2 reads 12 / 0.1, CH4_TCE 12
    data["PRICE_EMISSION"].loc[[0, 1], "lvl"] = [120.0, 12.0]
    assert emission_price(data, "a", N, "CH4_x", Y) == (pytest.approx(13.0), set())
    # A zero for a type the emission is not in adds nothing
    zero = dict(type_emission="unpriced", emission="CH4_x", value=0.0)
    data["emission_scaling"] = pd.concat([data["emission_scaling"], _df([zero])])
    assert emission_price(data, "a", N, "CH4_x", Y)[0] == pytest.approx(13.0)
    data["emission_scaling"].loc[0, "value"] = -0.1
    with pytest.raises(ValueError, match="negative emission_scaling"):
        emission_price(data, "a", N, "CH4_x", Y)


def test_emission_price_several_parents() -> None:
    data = _data()
    second = dict(lvl_spatial="sub", node=N, node_parent="ASIA")
    data["map_spatial_hierarchy"] = pd.concat(
        [data["map_spatial_hierarchy"], _df([second])]
    )
    with pytest.raises(ValueError, match="several parents"):
        emission_price(data, "a", N, "CH4_x", Y)

    loop = dict(lvl_spatial="global", node="World", node_parent=N)
    data["map_spatial_hierarchy"] = _df([dict(second, node_parent="World"), loop])
    with pytest.raises(ValueError, match="cycle"):
        emission_price(data, "a", N, "CH4_x", Y)


def test_emission_price_below_tax(caplog) -> None:
    data = _data()
    data["PRICE_EMISSION"].loc[1, "lvl"] = 1.0  # CH4_TCE at N reads 1 < 0.1 * 50
    with caplog.at_level(logging.WARNING):
        price = emission_price(data, "a", N, "CH4_x", Y)
    assert price == (pytest.approx(6.0), {"below tax"})
    assert "below the tax charge" in caplog.text
    note = _row(_table(data), "a", "M1")["note"]
    assert note == "PRICE_EMISSION below the tax charge on CH4_x; charge used"

    # Under a cap the charge is then only a lower bound on the price
    _bound(data, "nonCO2")
    price = emission_price(data, "a", N, "CH4_x", Y)
    assert price == (pytest.approx(6.0), {"below tax", "lower"})
    note = _row(_table(data), "a", "M1")["note"]
    assert note.startswith("gross and net are lower bounds: emission cap in force")
    assert _emission_note({("lower", "x"): -1.0}).startswith("gross and net are upper")


def test_emission_price_negative_tax() -> None:
    data = _data()
    data["tax_emission"].loc[0, "value"] = -1.0
    with pytest.raises(ValueError, match="negative tax_emission"):
        emission_price(data, "a", N, "CH4_x", Y)


def test_emission_price_type_tec() -> None:
    data = _data()
    other = dict(node=N, type_emission="nonCO2", type_tec="other", type_year=str(Y))
    data["tax_emission"] = pd.concat(
        [data["tax_emission"], _df([dict(other, value=20.0)])]
    )
    # 'a' is not in type_tec 'other'
    assert emission_price(data, "a", N, "CH4_x", Y)[0] == pytest.approx(6.0)
    data["cat_tec"] = _df([dict(type_tec="other", technology="a")])
    assert emission_price(data, "a", N, "CH4_x", Y)[0] == pytest.approx(8.0)


def test_emission_price_unpriced() -> None:
    data = _data()
    assert emission_price(data, "a", N, "CO2_book", Y) == (0.0, set())
    assert emission_price(data, "a", N, "not_in_any_type", Y) == (0.0, set())


@pytest.mark.parametrize(
    "item, index, column, value, modes, match",
    [
        ("PRICE_COMMODITY", 0, "commodity", "coal", ["M1"], "gas@sec at R12_GLB"),
        ("input", 0, "time_origin", "summer", ["M1", "M2"], "in input"),
        ("output", 1, "time_dest", "summer", ["M1", "M2"], "in output"),
        ("var_cost", 0, "time", "summer", ["M1", "M2"], "in var_cost"),
        ("capacity_factor", 0, "time", "summer", ["M1", "M2"], "capacity_factor"),
    ],
)
def test_levelised_cost_not_costed(item, index, column, value, modes, match) -> None:
    """A route-level problem gives that route a note; the others are still costed."""
    data = _data()
    data[item].loc[index, column] = value
    result = _table(data)
    for mode in ("M1", "M2"):
        row = _row(result, "a", mode)
        if mode in modes:
            assert row["note"].startswith("not costed") and match in row["note"]
            assert pd.isna(row["gross"])
        else:
            assert row["note"] == "" and pd.notna(row["gross"])


@pytest.mark.parametrize(
    "item, index, column, value, match",
    [
        ("interestrate", 0, "year", 2025, "interestrate"),
        ("output", 0, "value", 0.0, "product output"),
        ("technical_lifetime", 0, "year_vtg", 2020, "technical_lifetime"),
    ],
)
def test_levelised_cost_refuses(item, index, column, value, match) -> None:
    data = _data()
    data[item].loc[index, column] = value
    with pytest.raises(ValueError, match=match):
        _table(data)


def test_levelised_cost_code_error_is_not_a_note() -> None:
    """Only a missing price or time slices become a note; other errors raise."""
    data = _data()
    data["bound_new_capacity_up"] = pd.DataFrame()
    with pytest.raises(KeyError):
        _table(data)


def test_levelised_cost_nothing_produced() -> None:
    with pytest.raises(ValueError, match="no technology outputs"):
        levelised_cost(_data(), "P", "other_level", N, Y)


def test_product_to_another_node() -> None:
    """Product sent elsewhere is a by-product priced there, not product at N."""
    data = _data()
    row = dict(data["output"].iloc[0], node_dest=G, value=1.0)
    data["output"] = pd.concat([data["output"], _df([row])], ignore_index=True)
    data["PRICE_COMMODITY"].loc[len(data["PRICE_COMMODITY"])] = dict(
        node=G, commodity="P", level="sec", year=Y, time="year", lvl=70.0, mrg=0.0
    )
    m1 = _row(_table(data), "a", "M1")
    assert m1["product_per_activity"] == 2.0
    assert m1["out_P"] == pytest.approx(70 / 2)


def test_product_price_missing() -> None:
    data = _data()
    data["PRICE_COMMODITY"] = data["PRICE_COMMODITY"].query("commodity != 'P'")
    with pytest.raises(ValueError, match="product: 0 PRICE_COMMODITY rows"):
        _table(data)


def test_relation_lower_and_mode_all() -> None:
    data = _data()
    data["relation_lower"] = _df(
        [dict(relation="r_free", node_rel=N, year_rel=Y, value=0.0)]
    )
    bound = dict(node_loc=N, technology="a", year_act=Y, mode="all", time="year")
    data["bound_activity_lo"] = _df([dict(bound, value=1.0)])
    table = _table(data)
    m1, m2 = _row(table, "a", "M1"), _row(table, "a", "M2")
    assert m1["relations"] == "r_bound@2035, r_cost@2030, r_free@2030"
    assert m2["bounds"] == "bound_activity_lo, growth_activity_up"


def test_levelised_cost_without_relation_cost() -> None:
    data = _data()
    data["relation_cost"] = data["relation_cost"].iloc[0:0]
    m1 = _row(_table(data), "a", "M1")
    assert m1["relation_cost"] == 0.0
    assert m1["relations"] == "r_bound@2035"


def test_load_refuses_years() -> None:
    class Stub:
        scenario, version, firstmodelyear = "s", 1, 2030

        def set(self, name):
            assert name == "year"
            return pd.Series([2025, 2030, 2035])

    for years in ([2025], [2040]):
        with pytest.raises(ValueError, match="not model periods"):
            load(Stub(), "P", "sec", N, years)


def test_cost_table(monkeypatch) -> None:
    """Years are stacked under one unit; every column is kept once, detail columns
    sit before their total and columns of no group go last."""
    first = _table()
    later = first.assign(year=2035, in_aaa=1.0, em_zzz=2.0, out_zzz=3.0, extra="x")
    by_year = {Y: first, 2035: later}
    monkeypatch.setattr(
        "message_ix_models.project.efc.levelised_cost.levelised_cost",
        lambda data, commodity, level, node, year: by_year[year],
    )
    table = cost_table({}, "P", "sec", N, [Y, 2035], "u")
    assert len(table) == 2 * len(first) and (table["unit"] == "u").all()
    columns = list(table.columns)
    assert len(columns) == len(set(columns))
    assert set(columns) == set(later.columns) | {"unit"}
    assert columns[:6] == ["technology", "mode", "year", "capital", "fix", "var"]
    for parts, total in [
        (["in_aaa", "in_electr", "in_gas"], "inputs"),
        (["em_CH4_x", "em_zzz"], "emissions"),
        (["out_P", "out_d_heat", "out_zzz"], "byproduct_credit"),
    ]:
        at = columns.index(total)
        assert columns[at - len(parts) : at] == parts
    assert columns[-2:] == ["unit", "extra"]
    assert list(first.columns) == list(order_columns(first).columns)


def test_merge_identical_modes() -> None:
    table = _table()
    table = table[table["technology"] == "a"]
    # M1 and M2 differ: one row each
    assert len(_merge_identical_modes(table, ["gross", "net"])) == 2

    same = pd.concat([table.iloc[[1]], table.iloc[[1]].assign(mode="M3", activity=2.0)])
    merged = _merge_identical_modes(same, ["gross", "net"])
    assert merged["label"].tolist() == ["a (2 modes)"]
    assert merged["activity"].iloc[0] == same["activity"].sum()


def test_plot(tmp_path) -> None:
    table = _table()
    path = tmp_path / "lc.png"
    plot(table, "test", "USD/unit", path)
    assert path.stat().st_size > 0

    bad = table.copy()
    bad.loc[bad["technology"] == "a", "gross"] += 1.0
    with pytest.raises(ValueError, match="miss the gross"):
        plot(bad, "test", "USD/unit", tmp_path / "bad.png")
    with pytest.raises(ValueError, match="no costed technology"):
        plot(table[table["technology"] != "a"], "t", "u", tmp_path / "none.png")


def test_cli_on_solved_scenario(
    test_context, mix_models_cli, tmp_path, monkeypatch
) -> None:
    """Open, load, cost and plot a solved scenario through the command line.

    Dantzig's model with a 5-year period and a plant living exactly that period, so
    the model's own price checks ``capital_model``.
    """
    import message_ix
    from message_ix.testing import make_dantzig

    add_horizon = message_ix.Scenario.add_horizon
    monkeypatch.setattr(
        message_ix.Scenario,
        "add_horizon",
        lambda self, **kw: add_horizon(self, year=[1958, 1963], firstmodelyear=1963),
    )
    mp = test_context.get_platform()
    scen = make_dantzig(mp, solve=False).clone(scenario="levelised cost")
    monkeypatch.undo()
    assert scen.par("duration_period", filters={"year": [1963]})["value"].item() == 5
    scen.check_out()
    common = dict(node_loc="seattle", technology="canning_plant", year_vtg=1963)
    scen.add_par("inv_cost", pd.DataFrame([dict(common, value=10.0, unit="USD")]))
    scen.add_par(
        "technical_lifetime",
        pd.DataFrame(
            [
                dict(common, node_loc=n, value=5.0, unit="y")
                for n in ("seattle", "san-diego")
            ]
        ),
    )
    scen.add_par(
        "fix_cost", pd.DataFrame([dict(common, year_act=1963, value=1.0, unit="USD")])
    )
    scen.add_par("interestrate", pd.DataFrame([dict(year=1963, value=0.05, unit="-")]))
    scen.commit("Add capital cost to the canning plant")
    scen.solve(quiet=True)

    url = f"ixmp://{mp.name}/{scen.model}/{scen.scenario}#{scen.version}"
    args = [
        "--url", url, "efc", "levelised-cost", "--commodity", "cases",
        "--level", "supply", "--node", "seattle", "--year", "1963",
        "--year", "1963", "--unit", "USD/case", "--out", str(tmp_path),
    ]  # fmt: skip
    mix_models_cli.assert_exit_0(args)

    stem = f"{scen.model}_{scen.scenario}_v{scen.version}_cases_supply_seattle"
    table = pd.read_csv(tmp_path / f"{stem}.csv")
    assert len(table) == 1  # the repeated --year is costed once
    row = table.iloc[0]
    assert row["capital"] == pytest.approx(10 * crf(0.05, 5))
    assert row["fix"] == pytest.approx(1.0)
    assert row["gross"] == pytest.approx(row["capital"] + 1.0)
    # The plant lives one whole period within the horizon and sets the price: paid
    # over the period, the investment of 10 is 2 a year, not the annuity of 2.31
    assert row["capital_model"] == pytest.approx(2.0)
    assert row["net_model"] == pytest.approx(row["product_price"], rel=1e-9)
    assert row["net"] > row["product_price"]
    assert row["unit"] == "USD/case"
    act = scen.var("ACT", filters={"technology": ["canning_plant"]})
    assert row["activity"] == pytest.approx(
        act.query("node_loc == 'seattle'")["lvl"].sum()
    )
    assert (tmp_path / f"{stem}.png").exists()

    status = mp.scenario_list(model=scen.model, scen=scen.scenario, default=False)
    assert not status["is_locked"].astype(bool).any()

    # In San Diego the plant has no investment cost: the table, but no figure
    at_node = args.index("seattle")
    args[at_node] = "san-diego"
    mix_models_cli.assert_exit_0(args)
    stem = stem.replace("seattle", "san-diego")
    assert pd.read_csv(tmp_path / f"{stem}.csv")["note"].tolist() == [NOT_COSTED]
    assert not (tmp_path / f"{stem}.png").exists()
    args[at_node] = "seattle"

    # A year that is not a model period is refused before any costing
    args[args.index("1963")] = "1962"
    result = mix_models_cli.invoke(args)
    assert result.exit_code != 0 and "not model periods" in str(result.exception)

    # Missing, unsolved and locked versions are refused
    with pytest.raises(ValueError, match="not found"):
        open_readonly(mp, scen.model, scen.scenario, scen.version + 100)
    unsolved = scen.clone(scenario="levelised cost unsolved", keep_solution=False)
    with pytest.raises(ValueError, match="has no solution"):
        open_readonly(mp, unsolved.model, unsolved.scenario, unsolved.version)
    unsolved.check_out()
    try:
        with pytest.raises(RuntimeError, match="is locked by"):
            open_readonly(mp, unsolved.model, unsolved.scenario, unsolved.version)
    finally:
        unsolved.discard_changes()
