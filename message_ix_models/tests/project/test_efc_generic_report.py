import pandas as pd
import pytest

from message_ix_models.project.efc.generic_report import append_regional_shipping

YEARS = [2030, 2035]
GLB = "R12_GLB"
REGIONS = ["R12_CHN", "R12_WEU"]


def _row(region: str, variable: str, values: list[float]) -> dict:
    ids = dict(model="m", scenario="s", region=region, variable=variable)
    return ids | dict(zip(YEARS, values))


def _flows(loil_tech: str | None = "loil_bunker") -> pd.DataFrame:
    """GLB bunker demand plus regional fuel trade, as from genno_generic."""
    rows = [
        _row(GLB, "in|foil_bunker|shp_oil|fueloil|final", [10.0, 8.0]),
        _row("R12_CHN", "in|foil_exp|M1|fueloil|secondary", [3.0, 3.0]),
        _row("R12_WEU", "in|foil_exp|M1|fueloil|secondary", [1.0, 1.0]),
        _row("R12_CHN", "in|loil_exp|M1|lightoil|secondary", [1.0, 0.0]),
        _row("R12_WEU", "in|loil_exp|M1|lightoil|secondary", [1.0, 2.0]),
        _row("R12_CHN", "in|loil_imp|M1|lightoil|import", [0.0, 1.0]),
    ]
    if loil_tech:
        rows.append(_row(GLB, f"in|{loil_tech}|shp_oil|lightoil|final", [2.0, 3.0]))
    return pd.DataFrame(rows)


def _bunker(df: pd.DataFrame, glb: bool) -> pd.DataFrame:
    is_bunker = df["variable"].str.contains("_bunker|", regex=False)
    return df.loc[is_bunker & ((df["region"] == GLB) == glb)]


@pytest.mark.parametrize("method", ["by_fuel", "uniform_mix"])
@pytest.mark.parametrize("loil_tech", [None, "loil_bunker", "loil_occ_bunker"])
def test_regional_shipping_sums_to_glb(method, loil_tech) -> None:
    result = append_regional_shipping(_flows(loil_tech), method=method)

    regional = _bunker(result, glb=False)
    assert set(regional["region"]) == set(REGIONS)
    pd.testing.assert_series_equal(
        regional[YEARS].sum(),
        _bunker(result, glb=True)[YEARS].sum(),
    )
    if loil_tech:
        assert regional["variable"].str.startswith(f"in|{loil_tech}|").any()


def test_regional_shipping_light_oil_by_fuel() -> None:
    result = append_regional_shipping(_flows(), method="by_fuel")

    loil = result.loc[result["variable"].str.startswith("in|loil_bunker|")]
    loil = loil.set_index("region")[YEARS]
    # Shares of loil_exp: 2030 CHN 1/2, WEU 1/2; 2035 CHN 0, WEU 1. A region
    # whose share is zero in every year gets no row, but none is zero here.
    assert loil.loc[GLB].tolist() == [2.0, 3.0]
    assert loil.loc["R12_CHN"].tolist() == [1.0, 0.0]
    assert loil.loc["R12_WEU"].tolist() == [1.0, 3.0]


def test_regional_shipping_light_oil_uniform_mix() -> None:
    result = append_regional_shipping(_flows(), method="uniform_mix")

    regional = _bunker(result, glb=False)
    is_loil = regional["variable"].str.startswith("in|loil_bunker|")
    by_region = regional.groupby("region")[YEARS].sum()
    loil_share = regional.loc[is_loil].groupby("region")[YEARS].sum() / by_region
    # Every region keeps the GLB fuel mix: light oil is 2/12 and 3/11.
    for region in REGIONS:
        assert loil_share.loc[region].tolist() == pytest.approx([2 / 12, 3 / 11])


@pytest.mark.parametrize("method", ["by_fuel", "uniform_mix"])
def test_regional_shipping_rerun_replaces_light_oil(method) -> None:
    once = append_regional_shipping(_flows(), method=method)
    twice = append_regional_shipping(once, method=method)

    key = ["region", "variable"]
    pd.testing.assert_frame_equal(
        once.sort_values(key).reset_index(drop=True),
        twice.sort_values(key).reset_index(drop=True),
    )


def test_regional_shipping_empty_and_bad_method() -> None:
    empty = pd.DataFrame(columns=["model", "scenario", "region", "variable"])
    assert append_regional_shipping(empty) is empty
    with pytest.raises(ValueError, match="method must be"):
        append_regional_shipping(_flows(), method="by_region")  # type: ignore[arg-type]
