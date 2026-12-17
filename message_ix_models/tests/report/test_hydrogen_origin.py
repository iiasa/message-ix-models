"""Numerical invariants for pooled origin attribution; no reporting wiring."""

import numpy as np
import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from message_ix_models.report.hydrogen.origin import (
    BYPASS_INPUT,
    CAPTIVE_CONSUMER,
    CAPTIVE_CONSUMERS,
    CAPTIVE_PRODUCER,
    CAPTIVE_PRODUCERS,
    CONSUMER_MAP,
    CONSUMER_UNITS,
    HVC_LEAVES,
    IAMC_COLUMNS,
    INDIRECT_PREFIX,
    ORIGIN_PREFIX,
    POOL_UNITS,
    PRODUCER_LEAVES,
    PRODUCER_ROUTES,
    TRADE_LEAVES,
    origin_estimates,
    origin_targets,
)
from message_ix_models.report.hydrogen.origin_physical import (
    BRIDGES,
    validate_origin_coefficients,
)


@pytest.fixture
def flows() -> pd.DataFrame:
    rows: list[tuple[str, str, str, str, str, int, float]] = []

    def add(variable: str, unit: str, a: float, b: float) -> None:
        rows.extend(
            ("model", "scenario", region, variable, unit, year, value)
            for year in (1990, 2050)
            for region, value in (("A", a), ("B", b))
        )

    for carrier, leaves in PRODUCER_LEAVES.items():
        for i, leaf in enumerate(leaves):
            add(
                leaf,
                POOL_UNITS[carrier],
                8 if i == 0 else 2 if i == 1 else 0,
                2 if i == 0 else 8 if i == 1 else 0,
            )
        legs = TRADE_LEAVES[carrier]
        for leg, values in (("Exports", (2, 0)), ("Imports", (0, 2)), ("Net", (1, -2))):
            add(legs[leg], POOL_UNITS[carrier], *values)
        # An arbitrarily large native global pool must not affect regional mixes.
        for year in (1990, 2050):
            rows.append(
                ("model", "scenario", "R12_GLB", legs["Bunkers"], "EJ/yr", year, 1000)
            )
            for leaf in leaves:
                rows.append(
                    (
                        "model",
                        "scenario",
                        "R12_GLB",
                        leaf,
                        POOL_UNITS[carrier],
                        year,
                        9999,
                    )
                )
        for tech, consumers in CONSUMER_MAP[carrier].items():
            for leaf in consumers:
                # A running bypass needs a balanced byproduct pool; see below.
                value = 0.0 if leaf == BYPASS_INPUT else 4 / len(consumers)
                add(leaf, CONSUMER_UNITS[carrier][tech], value, value)
    add(CAPTIVE_PRODUCER, "EJ/yr", 9, 9)
    add(CAPTIVE_CONSUMER, "EJ/yr", 3, 3)
    for olefin, leaves in HVC_LEAVES.items():
        olefin_values = (10, 2, 2, 4) if olefin == "ethylene" else (4, 1, 3)
        for leaf, value in zip(leaves, olefin_values):
            add(leaf, "Mt/yr", value, value)
    return pd.DataFrame(rows, columns=IAMC_COLUMNS)


def summed_estimates(estimates: pd.DataFrame) -> pd.DataFrame:
    parsed = []
    for row in estimates.itertuples(index=False):
        suffix = row.variable[len(ORIGIN_PREFIX) :].split("|")
        if suffix[0] == "Non-Additive":
            _, carrier, use, route = suffix
            kind = "Non-Additive"
        else:
            carrier, kind, use, route = suffix
        parsed.append(
            (
                row.model,
                row.scenario,
                row.region,
                carrier,
                kind,
                use,
                row.unit,
                row.year,
                row.value,
            )
        )
    columns = [
        "model",
        "scenario",
        "region",
        "carrier",
        "kind",
        "use",
        "unit",
        "year",
        "value",
    ]
    return (
        pd.DataFrame(parsed, columns=columns)
        .groupby(columns[:-1], as_index=False)
        .value.sum()
    )


def test_route_sums_mixes_and_input_preservation(flows: pd.DataFrame) -> None:
    before = flows.copy(deep=True)
    estimates = origin_estimates(flows)
    assert_frame_equal(flows, before)
    assert not estimates.duplicated(IAMC_COLUMNS[:-1]).any()
    assert np.isfinite(estimates.value).all()
    keys = ["model", "scenario", "region", "carrier", "kind", "use", "unit", "year"]
    totals = summed_estimates(estimates).sort_values(keys).reset_index(drop=True)
    targets = origin_targets(flows).sort_values(keys).reset_index(drop=True)
    assert_frame_equal(totals, targets, check_exact=False, atol=1e-12, rtol=1e-12)
    first = PRODUCER_ROUTES["Hydrogen"][0]
    use = estimates.loc[
        estimates.variable.eq(f"{ORIGIN_PREFIX}Hydrogen|Use|h2_ct|{first}")
    ]
    assert use.loc[use.region.eq("A"), "value"].tolist() == pytest.approx([3.2, 3.2])
    assert use.loc[use.region.eq("B"), "value"].tolist() == pytest.approx([1, 1])
    net = estimates.loc[
        estimates.variable.eq(f"{ORIGIN_PREFIX}Hydrogen|Trade|Net|{first}")
    ]
    assert net.loc[net.region.eq("A"), "value"].tolist() == pytest.approx([0.8, 0.8])
    assert net.loc[net.region.eq("B"), "value"].tolist() == pytest.approx([-1, -1])
    captive = estimates.loc[
        estimates.variable.str.contains("Hydrogen Captive", regex=False)
    ]
    assert captive.value.tolist() == [3, 3, 3, 3]
    hvc = targets.loc[targets.kind.eq("Non-Additive")]
    assert hvc.value.tolist() == [3.5, 3.5, 3.5, 3.5]
    assert estimates.variable.str.startswith(INDIRECT_PREFIX).any()
    assert not estimates.region.isin(["World", "R12_GLB"]).any()


def test_persisted_targets_and_world_sum(flows: pd.DataFrame) -> None:
    estimates = origin_estimates(flows)
    # World production is intentionally misleading; targets must sum regions.
    world = flows.loc[flows.region.eq("A")].assign(region="World", value=99999)
    persisted = pd.concat([flows, world, estimates], ignore_index=True)
    targets = origin_targets(persisted)
    keys = ["model", "scenario", "carrier", "kind", "use", "unit", "year"]
    regional = targets.loc[targets.region.ne("World")].groupby(keys).value.sum()
    global_values = targets.loc[targets.region.eq("World")].set_index(keys).value
    pd.testing.assert_series_equal(regional.sort_index(), global_values.sort_index())
    with pytest.raises(ValueError, match="Existing origin"):
        origin_estimates(persisted)


def test_zero_activity_and_unobserved_year_support(flows: pd.DataFrame) -> None:
    zero = flows.assign(value=0.0)
    assert origin_estimates(zero).value.eq(0).all()
    # Missing whole historical producer/trade leaf-years represent structural zero.
    remove = flows.year.eq(1990) & flows.variable.isin(
        [*PRODUCER_LEAVES["Hydrogen"], *TRADE_LEAVES["Hydrogen"].values()]
    )
    sparse = zero.loc[~remove].copy()
    estimates = origin_estimates(sparse)
    observed = estimates.variable.eq(f"{ORIGIN_PREFIX}Hydrogen|Use|h2_ct|h2_smr")
    assert set(estimates.loc[observed, "year"]) == {1990, 2050}
    assert not (
        (estimates.year == 1990)
        & estimates.variable.str.contains("Hydrogen|Trade", regex=False)
    ).any()


def test_consumer_coordinates_are_not_cartesian(flows: pd.DataFrame) -> None:
    leaf = CONSUMER_MAP["Hydrogen"]["h2_ct"][0]
    sparse = flows.loc[
        ~(flows.variable.eq(leaf) & flows.region.eq("B") & flows.year.eq(1990))
    ]
    targets = origin_targets(sparse)
    assert len(targets.loc[targets.use.eq("h2_ct")]) == 3
    absent = flows.loc[~flows.variable.eq(leaf)]
    assert not origin_targets(absent).use.eq("h2_ct").any()
    assert (
        not origin_estimates(absent).variable.str.contains("|h2_ct|", regex=False).any()
    )


@pytest.mark.parametrize(
    "failure",
    [
        "missing",
        "hole",
        "nonfinite",
        "duplicate",
        "negative",
        "denominator",
        "availability",
        "olefin",
    ],
)
def test_invalid_observations_fail(flows: pd.DataFrame, failure: str) -> None:
    frame = flows.copy()
    producer = PRODUCER_LEAVES["Hydrogen"][0]
    if failure == "missing":
        frame = frame.loc[~frame.variable.eq(producer)]
        match = "Missing required"
    elif failure == "hole":
        frame = frame.loc[
            ~(frame.variable.eq(producer) & frame.region.eq("A") & frame.year.eq(1990))
        ]
        match = "Internal regional hole"
    elif failure == "nonfinite":
        frame.loc[0, "value"] = np.inf
        match = "Nonfinite"
    elif failure == "duplicate":
        frame = pd.concat([frame, frame.iloc[:1]], ignore_index=True)
        match = "Duplicate"
    elif failure == "negative":
        frame.loc[0, "value"] = -1
        match = "Negative"
    elif failure == "denominator":
        frame.loc[frame.variable.isin(PRODUCER_LEAVES["Hydrogen"]), "value"] = 0
        match = "Unusable"
    elif failure == "availability":
        frame.loc[
            frame.variable.eq(TRADE_LEAVES["Hydrogen"]["Exports"])
            & frame.region.eq("A"),
            "value",
        ] = 20
        # Keep nonnegative implied B while forcing negative domestic availability.
        frame.loc[
            frame.variable.eq(TRADE_LEAVES["Hydrogen"]["Net"]) & frame.region.eq("A"),
            "value",
        ] = 19
        match = "negative route availability"
    else:
        frame.loc[frame.variable.isin(HVC_LEAVES["ethylene"][1:]), "value"] = 0
        match = "olefin production denominator"
    with pytest.raises(ValueError, match=match):
        origin_estimates(frame)


def test_optional_annual_dimension(flows):
    annual = flows.assign(subannual="Year")
    estimates = origin_estimates(annual)
    assert estimates.columns.tolist() == annual.columns.tolist()
    assert estimates.subannual.eq("Year").all()
    assert_frame_equal(origin_targets(annual), origin_targets(flows))
    with pytest.raises(ValueError, match="Only subannual=Year"):
        origin_estimates(flows.assign(subannual="Summer"))


def _captive(estimates: pd.DataFrame) -> list[float]:
    rows = estimates.variable.str.contains("Hydrogen Captive", regex=False)
    return estimates.loc[rows, "value"].tolist()


def _byproduct(flows: pd.DataFrame, **values: float) -> pd.DataFrame:
    """Replace the byproduct-pool leaves with the same values in every region-year."""
    leaves = {
        "reforming": CAPTIVE_PRODUCERS["catalytic_reforming_ref"],
        "co_gas": CAPTIVE_PRODUCERS["h2_co_gas"],
        "bypass": BYPASS_INPUT,
        "cracking": CAPTIVE_CONSUMERS["hydro_cracking_ref"],
        "treating": CAPTIVE_CONSUMERS["hydrotreating_ref"],
    }
    frame = flows.loc[~flows.variable.isin(leaves.values())]
    template = flows.loc[flows.variable.eq(CAPTIVE_PRODUCER)]
    added = [
        template.assign(variable=leaves[name], value=value)
        for name, value in values.items()
    ]
    return pd.concat([frame, *added], ignore_index=True)


def _route_totals(estimates: pd.DataFrame, prefix: str) -> pd.Series:
    rows = estimates.loc[estimates.variable.str.startswith(prefix)]
    return rows.groupby(["region", "year"]).value.sum()


@pytest.mark.parametrize(
    "reforming, co_gas, bypass, cracking, treating",
    [
        (1.0, 0.5, 2.0, 2.0, 1.5),  # both producers and the bypass, supply = use
        (1.0, 0.0, 1.0, 1.5, 0.5),
        (0.0, 0.0, 3.0, 2.0, 1.0),  # all byproduct use met by merchant hydrogen
        (9.0, 0.5, 0.0, 2.0, 1.0),  # captive surplus without the bypass
    ],
)
def test_bypass_is_merchant_not_captive(
    flows, reforming, co_gas, bypass, cracking, treating
) -> None:
    frame = _byproduct(
        flows,
        reforming=reforming,
        co_gas=co_gas,
        bypass=bypass,
        cracking=cracking,
        treating=treating,
    )
    estimates = origin_estimates(frame)
    use = cracking + treating
    captive_total = use if bypass == 0 else reforming + co_gas
    captive = _route_totals(estimates, f"{ORIGIN_PREFIX}Hydrogen Captive|")
    assert captive.tolist() == pytest.approx([captive_total] * 4)
    for producer, output in (
        ("catalytic_reforming_ref", reforming),
        ("h2_co_gas", co_gas),
    ):
        rows = estimates.variable.str.startswith(
            f"{ORIGIN_PREFIX}Hydrogen Captive|"
        ) & estimates.variable.str.endswith(f"|{producer}")
        share = output / (reforming + co_gas) if reforming + co_gas else 0.0
        by_year = estimates.loc[rows].groupby(["region", "year"]).value.sum()
        assert by_year.tolist() == pytest.approx([captive_total * share] * 4)
    merchant = _route_totals(
        estimates, f"{ORIGIN_PREFIX}Hydrogen|Use|h2_bypass_byproduct|"
    )
    assert merchant.tolist() == pytest.approx([bypass] * 4)


def test_bypass_absent_keeps_all_byproduct_use_captive(flows) -> None:
    frame = flows.loc[~flows.variable.eq(BYPASS_INPUT)]
    assert _captive(origin_estimates(frame)) == pytest.approx([3.0] * 4)
    frame = frame.assign(
        value=frame.value.where(~frame.variable.eq(CAPTIVE_PRODUCER), 0.0)
    )
    with pytest.raises(ValueError, match="Unusable"):
        origin_estimates(frame)


def test_bypass_surplus_counts_captive_first(flows) -> None:
    # A cost-free bypass can carry surplus into a balance that does not bind.
    frame = _byproduct(flows, reforming=2.0, bypass=1.0, cracking=2.0)
    estimates = origin_estimates(frame)
    assert _route_totals(
        estimates, f"{ORIGIN_PREFIX}Hydrogen Captive|"
    ).tolist() == pytest.approx([2.0] * 4)
    assert _route_totals(
        estimates, f"{ORIGIN_PREFIX}Hydrogen|Use|h2_bypass_byproduct|"
    ).tolist() == pytest.approx([1.0] * 4)


def test_bypass_in_one_region_only(flows) -> None:
    # As in the model: bypass in one region, captive surplus in the other.
    frame = _byproduct(flows, reforming=9.0, bypass=0.0, cracking=3.0)
    bypass = frame.variable.eq(BYPASS_INPUT)
    reforming = frame.variable.eq(CAPTIVE_PRODUCERS["catalytic_reforming_ref"])
    a = frame.region.eq("A")
    frame = frame.assign(
        value=frame.value.mask(bypass & a, 2.0).mask(reforming & a, 1.0)
    )
    captive = _route_totals(
        origin_estimates(frame), f"{ORIGIN_PREFIX}Hydrogen Captive|"
    )
    assert captive.loc["A"].tolist() == pytest.approx([1.0, 1.0])
    assert captive.loc["B"].tolist() == pytest.approx([3.0, 3.0])


@pytest.fixture
def coefficients() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Smallest input/output frames that pass validate_origin_coefficients."""
    ins, outs = [], []

    def row(tech: str, commodity: str, level: str, mode: str, value: float) -> dict:
        return dict(
            technology=tech, commodity=commodity, level=level, mode=mode, value=value
        )

    for tech, ci, li, co, lo, vi, vo, mode in BRIDGES:
        ins.append(row(tech, ci, li, mode, vi))
        outs.append(row(tech, co, lo, mode, vo))
    for tech in PRODUCER_ROUTES["Hydrogen"]:
        outs.append(row(tech, "hydrogen", "secondary", "M1", 1.0))
    for tech in PRODUCER_ROUTES["Methanol"]:
        sources = ("bic", "dac", "fic") if tech == "meth_h2" else ("",)
        for use, level in (("fuel", "primary"), ("feedstock", "primary_material")):
            for source in sources:
                mode = f"{use}_{source}" if source else use
                outs.append(row(tech, "methanol", level, mode, 1.0))
    for tech in (*PRODUCER_ROUTES["Ammonia"], "import_NH3"):
        outs.append(row(tech, "NH3", "secondary_material", "M1", 1.0))
    outs += [
        row("catalytic_reforming_ref", "hydrogen", "byproduct", "M1", 0.045),
        row("h2_co_gas", "hydrogen", "byproduct", "M1", 0.55),
    ]
    ins += [
        row("hydro_cracking_ref", "hydrogen", "byproduct", "cracking_gasoline", 0.1),
        row("hydrotreating_ref", "hydrogen", "byproduct", "diesel", 0.02),
        row("LH2_bunker", "lh2", "final", "M1", 1.3),
    ]
    for olefin, producers in {
        "ethylene": ("MTO_petro", "steam_cracker_petro", "ethanol_to_ethylene_petro"),
        "propylene": ("MTO_petro", "steam_cracker_petro"),
        "BTX": ("steam_cracker_petro",),
    }.items():
        ins.append(row("production_HVC", olefin, "final_material", olefin, 1.0))
        outs.append(row("production_HVC", "HVC", "demand", olefin, 1.0))
        outs += [row(p, olefin, "final_material", "M1", 1.0) for p in producers]
    keys = dict(node_loc="R12_CHN", year_vtg=2030, year_act=2030, time="year")
    return pd.DataFrame(ins).assign(**keys), pd.DataFrame(outs).assign(**keys)


def _with_bypass(
    coefficients: tuple[pd.DataFrame, pd.DataFrame],
    output_level: str = "byproduct",
    value: float = 1.0,
    input_level: str = "secondary",
    input_value: float = 1.0,
    mode: str = "M1",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    inputs, outputs = coefficients
    tech = dict(
        technology="h2_bypass_byproduct",
        commodity="hydrogen",
        mode=mode,
        **inputs.iloc[0][["node_loc", "year_vtg", "year_act", "time"]].to_dict(),
    )
    return (
        pd.concat(
            [inputs, pd.DataFrame([dict(tech, level=input_level, value=input_value)])]
        ),
        pd.concat(
            [outputs, pd.DataFrame([dict(tech, level=output_level, value=value)])]
        ),
    )


def test_origin_basis_accepts_bypass(coefficients) -> None:
    validate_origin_coefficients(*coefficients)
    validate_origin_coefficients(*_with_bypass(coefficients))


@pytest.mark.parametrize(
    "change, match",
    [
        (dict(value=1.2), "coefficient changed for h2_bypass_byproduct output"),
        (dict(output_level="final"), "Unexpected h2_bypass_byproduct output"),
        (dict(input_value=1 / 0.85), "coefficient changed for h2_bypass_byproduct in"),
        (dict(input_level="final"), "Unexpected h2_bypass_byproduct input"),
        (dict(mode="M2"), "Unexpected h2_bypass_byproduct input"),
    ],
)
def test_origin_basis_rejects_changed_bypass(coefficients, change, match) -> None:
    with pytest.raises(ValueError, match=match):
        validate_origin_coefficients(*_with_bypass(coefficients, **change))


def test_origin_basis_rejects_other_byproduct_producer(coefficients) -> None:
    inputs, outputs = coefficients
    other = outputs.iloc[[0]].assign(
        technology="h2_other", commodity="hydrogen", level="byproduct", value=1.0
    )
    outputs = pd.concat([outputs, other])
    with pytest.raises(ValueError, match="Unexpected captive byproduct"):
        validate_origin_coefficients(inputs, outputs)


def test_historical_regional_hole_is_zero(flows: pd.DataFrame) -> None:
    producer = PRODUCER_LEAVES["Hydrogen"][0]
    gap = flows.variable.eq(producer) & flows.region.eq("B") & flows.year.eq(1990)
    holed = flows.loc[~gap]
    zeroed = flows.assign(value=flows.value.where(~gap, 0.0))
    for function in (origin_estimates, origin_targets):
        expected = function(zeroed, first_model_year=2050)
        assert_frame_equal(function(holed, first_model_year=2050), expected)
    # From the first model year on, and without one, the hole stays an error.
    for first_model_year in (None, 1990):
        with pytest.raises(ValueError, match="Internal regional hole"):
            origin_estimates(holed, first_model_year=first_model_year)
