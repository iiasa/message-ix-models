# CO2 attribution to EFC's five factors

These scripts split a difference in China's CO2 into EFC's five factors
(energy efficiency, renewable power decarbonisation, electrification,
non-electric fuel shift, CCS/CDR) and draw the waterfall figures. `method.md`
in this folder describes the method.

There are two comparisons:

| Script | Compares | Answers |
|---|---|---|
| `run_attribution` | baseline and net zero in the same years (2030 to 2060) | what the net-zero target adds beyond the baseline |
| `run_over_time` | one start year (2025) and net zero in 2060 | how China gets from 2025 to net zero |

Nothing here writes to the platform. The dump step reads two scenarios; the
other steps work from the dump files.

## How to run

Run the commands from the root of message-ix-models, in the environment that
runs the EFC workflow. Paths are examples.

### 1. Dump the two scenarios (needs the platform, a few minutes each)

```
python -m message_ix_models.project.efc.co2_attribution.dump \
    --platform message-jdbc-pg --region R12_CHN --out flows \
    --scenario chn_baseline_sf_growth_mid_cost_mid \
    --scenario chn_nz2060_sf_growth_mid_cost_mid
```

This writes one folder per scenario under `flows/` (about 10 MB each). It
takes the default version of each scenario; with a single `--scenario`,
`--version N` picks another one. The folder given to `--out` must not exist
yet. The scenario is opened read-only and without initialisation, so it is not
locked. Do not dump the same scenario from two terminals at once.

### 2. Baseline against net zero

```
python -m message_ix_models.project.efc.co2_attribution.run_attribution \
    --baseline flows/chn_baseline_sf_growth_mid_cost_mid \
    --policy flows/chn_nz2060_sf_growth_mid_cost_mid \
    --out co2_attribution --figures \
    --vintage "baseline v15, net zero v4, 2026-12-14"
```

The text given to `--vintage` is printed on every figure, so write the
scenario versions there. It takes about a minute.

### 3. From 2025 to net zero in 2060

```
python -m message_ix_models.project.efc.co2_attribution.run_over_time \
    --start flows/chn_baseline_sf_growth_mid_cost_mid --start-year 2025 \
    --policy flows/chn_nz2060_sf_growth_mid_cost_mid --end-year 2060 \
    --out co2_attribution_over_time \
    --vintage "baseline v15, net zero v4, 2026-12-14"
```

## What you get

Under the folder given to `--out`:

| File | Content |
|---|---|
| `waterfall_2030_to_2060.png` | from 2030 emissions to net zero in 2060: one grey step for what the baseline already does, then the factors in 2060 |
| `waterfall_2060.png` | the same factors without the grey step: from the 2060 baseline total to the 2060 net-zero total |
| `wedges_2030_2060.png` | the factors for every model year, between the two emission paths |
| `cumulative_2030_2060.png` | CO2 avoided over 2030 to 2060, in Gt |
| `waterfall_2025_to_2060_over_time.png` | (step 3) from 2025 to net zero in 2060; growth in demand goes up, the factors explain the whole drop |
| `results/factors_with_shares.csv` | every factor and part per year, in Mt CO2 and as a share |
| `results/switch_pairs.csv` | every fuel switch: service, fuel left, fuel moved to, Mt CO2 |
| `results/carrier_split.csv` | why each carrier got cleaner: own production, import share, content of imports |
| `results/bars.csv` | the six bars of the method per service |
| `results/carbon_balance.csv` | per scenario and year, the model's total against what the tables book (both scripts write it) |
| `tables/` | the calculator's input tables, the resolved technology mapping and the build notes |

All values are Mt CO2 per year unless the file says Gt.

## Reading the figures

- **Parts of the fuel shift.** "hydrogen", "ammonia" and "methanol" are
  switches to these fuels plus the effect of making them more cleanly.
  "methanol for export" is methanol that China makes more cleanly and then
  exports. "other" is every switch to a fuel that is not electricity,
  hydrogen, ammonia or methanol (see below). "district heat" is district heat
  made with less CO2. "fuel supply" is cleaner oil products and changes in the
  direct fuels themselves, for example less lignite in the coal pool.
- **CCS/CDR.** "captured" is fossil and process CO2 captured at plants.
  "removed by technology" is stored biogenic and air-captured CO2. "land use"
  is the change in the land sink.
- **Trade** is everything that changes China's total because production or
  carbon moves across the border: materials imported instead of made, exports
  that end, fuels imported in a different share, carbon leaving in exported
  fuels. It can be several large numbers of opposite sign that cancel.
- **Unused output** is fuel the model produces that no technology takes (see
  below). `results/factors.csv` splits it into coke and oil products; the
  figures show the sum.
- **Growth in demand** (2025-to-2060 figure only) is the change in each
  service between the two years at 2025 technology. It is a net number:
  buildings, aviation and cars grow, steel and cement fall.
- **Gap** must be zero. The scripts stop if the factors do not add up to the
  difference of the two totals.

Numbers below are for baseline v15 and net zero v4 of 2026-12-14.

### What is in "other" (fuel shift)

Every switch to a fuel that is not electricity, hydrogen, ammonia or methanol.
A switch is valued at what the service emitted per unit on the fuel it left,
less what it emits on the fuel it moved to, so coal to gas counts as well as
coal to biomass. Biomass carries no CO2, as in the model's own accounts.
`results/switch_pairs.csv` lists every switch (label `fuel shift: other`).

| Switch, Mt CO2 | Baseline against net zero, 2060 | 2025 against net zero 2060 |
|---|---|---|
| Industrial heat to biomass | 292 | 240 |
| Cement, aluminium and chemicals furnaces to biomass | 55 | 60 (with coal to gas) |
| Plastics, gas cracker to ethanol-based ethylene | 87 | 70 |
| Cement furnaces, coal to gas | 45 | in the row above |
| Solar heat in buildings and industry | below 1 | 264 |
| Steel, to gas-based direct reduction | 0 | 76 |
| Others | 6 | 26 |
| Total | 485 | 736 |

In the scenario comparison it is mostly biomass in industry. A name such as
"biomass and other fuels" would describe it better; the name is set by the
labels in `technologies.csv` and the part names in `run_attribution.py`.

### What is in "unused output"

Fuel that a technology in China produces and that no technology takes. The
model allows this: supply only has to be at least as large as demand. Its
carbon was counted when the crude oil or coal entered China, so it is part of
China's total although nothing burns it. No user can be charged for it, so it
has a line of its own. `tables/build_notes.csv` lists the amounts.

| Mt CO2 | 2025 | Baseline 2030 | Baseline 2060 | Net zero 2030 | Net zero 2060 |
|---|---|---|---|---|---|
| Oil products | 517 | 330 | 99 | 240 | 21 |
| Coke | 170 | 193 | 120 | 262 | 163 |

- **Oil products**: refinery streams left over inside the refinery. In the
  2025 baseline the refinery makes 694 GWa of products and leaves 202 GWa
  unused: vacuum gasoil 97, kerosene 43, diesel 22, gasoline 16, naphtha from
  the crackers 15, light fuel oil 7, atmospheric gasoil 2.
- **Coke**: the coke oven runs for its gas, which supplies by-product hydrogen
  to refinery hydrotreating. The coke made alongside has no user, in net zero
  because the blast furnace is gone, and partly in the baseline too.

A positive bar means less of this waste, not a removal of CO2, and not that
the material found a user. Both are model artefacts rather than results.

Oil products, GWa, from the China dumps:

| | 2025 | Baseline 2060 | Net zero 2060 |
|---|---|---|---|
| Refinery output (`agg_ref`) | 307 | 163 | 163 |
| Light oil and fuel oil taken in China | 693 | 328 | 176 |
| Exported | 1 | 0 | 19 |
| Streams left unused inside the refinery | 202 | 39 | 9 |

The unused streams are upstream of `agg_ref` and are mostly a matter of 2025:
the refinery there leaves unused two thirds of what it delivers. Whether the
model's 2025 refinery is meant to look like that has not been checked.

Separately, the workflow fixes the activity of `agg_ref` in China to that of
the solved base scenario (`lock_agg_ref_from_act`, called in
`build_other_efc_techs` at the step "baseline added"), with lower bound equal
to upper bound from 2030. Baseline and net zero therefore refine the same
amount. This does not create unused oil products: the output is taken in every
case, and net zero imports less and exports a little instead of refining
less. It may keep the coke oven running, through the refinery's need for
by-product hydrogen; that link has not been verified here.

`--absorb coke` and `--absorb "oil products"` charge the waste to the other
outputs of the plants that make it instead of showing the line. **Do not
present figures made with `--absorb`.** The option adds up and conserves
carbon, but an independent review found that it distorts the bars:

- For coke, once no technology uses coke, all of the coke oven's carbon lands
  on the little coke-oven gas that is used. That gas then looks twenty times
  dirtier than coal, and the error spreads into hydrogen, steel and
  electrification: about 1,100 Mt CO2 moves between bars for a 7 Mt change in
  waste (2025 against 2060).
- For oil products, a 475 Mt drop in waste becomes a fuel-supply gain of 902
  Mt and a trade loss of 457 Mt. Only the sum of the two means anything.

## When a run stops

The builder refuses to guess. The usual messages:

- **`N active technologies without a mapping: name|mode`**. A technology runs
  in a scenario and has no row in
  `message_ix_models/data/efc/co2_attribution/technologies.csv`. Add a row.
  Copy the row of the most similar technology and change the name; the first
  column is a regular expression on the technology name. The columns:

  | Column | Meaning |
  |---|---|
  | `technology`, `mode` | regular expressions; `.*` matches every mode |
  | `role` | what the technology does: `end_use` (delivers a service), `convert` (makes a carrier), `power` (makes electricity), `extract`, `import`, `export`, `transfer` (moves a carrier between levels), `material` and its variants, `exclude` (no carbon, with the reason in `note`) |
  | `carrier` | for `convert`, `import`, `extract`: the carrier it supplies |
  | `service`, `group` | for `end_use`, `export`, `material`: the service it serves and the group within it (usually the fuel) |
  | `label` | which factor a switch to this group counts as: `electrification`, `fuel shift: hydrogen`, `fuel shift: ammonia`, `fuel shift: methanol`, `fuel shift: other`, `trade`, or `none` for a group that can only lose share |
  | `source`, `category` | for `power`: the source name and one of `renewables`, `nuclear`, `fossil with capture`, `unabated fossil` |
  | `line` | for carbon that leaves the identity, e.g. `exported fuels`, `products` |

- **`commodity X@level has no row in the mapping file commodities.csv`**. Add
  the commodity and level to `commodities.csv` with the carrier it belongs to
  and the factor that converts its unit to EJ or Mt.
- **`service 'X' not in the mapping file services.csv`**. Add the service.
- **`a group labelled none gains share`**. A fuel marked as "can only lose
  share" grows. Give its row in `technologies.csv` a `fuel shift: ...` label.

A service that is measured through usage technologies (transport) names them
in the `usage` column of `services.csv`: the vehicles' output is multiplied by
the passenger-km or tonne-km that the usage technologies make from one unit of
it in that scenario and year.

After a change to the mapping, run the tests (below) and rerun.

## Checks to make on every run

- The script printed the factor table and did not stop: the factors add up.
- In `results/carbon_balance.csv`, `identity_minus_tables` and `gap` are zero
  in every row.
- The 2060 net-zero total in the figure is the model's value. For
  `chn_nz2060_sf` it is about -393 Mt CO2, because the scenario's cap for China
  is copied from a global 1.5 °C scenario and is net negative in 2060.

## What is still open

Three independent reviews checked the results on 2026-12-17. What they found
and what was done:

**Fixed in the code**

- Road freight and passenger cars are measured in tonne-km and passenger-km,
  not in vehicle output. The model's tonne-km per unit of truck output changes
  from 10 in 2025 to 40 in 2060, which made freight demand look as if it fell.
- Transport losses of gas fall on domestic and imported gas alike. Before, all
  losses were charged to domestic gas, which made a lower import share look
  about 78 Mt CO2 more costly than it is in 2060.
- When unused refinery output is removed, oil-product imports stay whole.

**Scenario questions, not accounting choices**

- Coke and refinery streams with no user (see "unused output" above).
- The baseline already makes and exports large amounts of bio-methanol.
- Almost half of aviation runs on hydrogen in net zero by 2060. The aviation
  technologies behind this (`conh_ar`, `conm_ar`) were removed from the
  workflow on 2026-12-17, so the hydrogen and methanol parts will change when
  the scenarios are rebuilt.
- In road freight the model's energy use per tonne-km falls by three quarters
  between 2025 and 2060 while half the trucks still burn fuel. About 600 Mt of
  the efficiency bar in the 2025-to-2060 figure rests on this.

**Choices left as they are, to know when reading the bars**

- *Production moved abroad.* When China stops making steel or aluminium, the
  heat and process CO2 of that production go to trade at baseline intensity,
  but its electricity goes through the switch at policy intensity, which is
  almost zero. Valued the same way, trade would be about 210 Mt higher in the
  2025-to-2060 figure, mostly at the expense of renewables. The effect in the
  scenario comparison has not been measured.
- *Carbon in exported bio-methanol* counts as a reduction for China: 110 Mt in
  net zero 2060 against 41 Mt in the baseline. It is spread over "methanol for
  export" and trade.
- *Land use in the 2025-to-2060 figure* is 740 Mt, of which 469 Mt is the land
  sink growing in the baseline as well; 271 Mt comes from the net-zero policy.
- *Electrification in the 2025-to-2060 figure* includes 325 Mt of steel moving
  from blast furnaces to scrap-based electric furnaces, which is recycling.
- *District heat* in the 2025-to-2060 figure (649 Mt) is credited partly on
  district heat that no longer exists in 2060; it is really coal heat replaced
  by biomass, electricity and hydrogen heat.
- *Methanol exports* are valued at the average intensity of the methanol pool
  they are taken from (fuel and feedstock separately). The model has no
  separate exporting plants, so there is no better choice.
- *Steam-cracker gas with no user* (at most 37 Mt) is charged to plastics.
- *Fuels marked `none` that gain a little share* (at most 29 Mt) are
  relabelled `fuel shift: other` automatically; the build notes list them.

**Not checked**

- The years 2035 to 2055 of the scenario comparison bar by bar.
- The split of power into renewables, nuclear and capture.
- Other scenarios and other start years.

## Tests

```
pytest message_ix_models/tests/project/test_efc_co2_attribution.py \
       message_ix_models/tests/project/test_efc_co2_attribution_inputs.py
```

They need no platform and take a few seconds.

## Files

| File | Role |
|---|---|
| `dump.py` | reads one region of a solved scenario to parquet files |
| `build_inputs.py` | turns two dumps and the mapping files into the calculator's input tables |
| `attribution.py` | the calculator; no model, no platform |
| `run_attribution.py` | step 2: builds, calculates, writes tables and figures |
| `run_over_time.py` | step 3 |
| `method.md` | the method, the calculator's contract and its tests |
| `message_ix_models/data/efc/co2_attribution/*.csv` | the mapping of technologies, commodities, services and carriers |

The figures use the `sciviz` style package when it is installed and plain
matplotlib otherwise.
