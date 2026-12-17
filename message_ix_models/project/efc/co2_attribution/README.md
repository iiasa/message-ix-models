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
| `results/carbon_balance.csv` | per scenario and year, the model's total against what the tables book |
| `tables/` | the calculator's input tables, the resolved technology mapping and the build notes |

All values are Mt CO2 per year unless the file says Gt.

## Reading the figures

- **Parts of the fuel shift.** "hydrogen", "ammonia" and "methanol" are
  switches to these fuels plus the effect of making them more cleanly.
  "methanol for export" is methanol that China makes more cleanly and then
  exports. "other" is every switch to a fuel that is not electricity,
  hydrogen, ammonia or methanol: mostly biomass in industrial heat, bio-ethanol
  for plastics, and coal to gas. "fuel supply" is cleaner oil products and
  district heat, and changes in the fuels themselves.
- **CCS/CDR.** "captured" is fossil and process CO2 captured at plants.
  "removed by technology" is stored biogenic and air-captured CO2. "land use"
  is the change in the land sink.
- **Trade** is everything that changes China's total because production or
  carbon moves across the border: materials imported instead of made, fuels
  imported in a different share, carbon leaving in exported fuels. It can be
  several large numbers of opposite sign that cancel.
- **Unused output** is fuel the model produces that no technology takes: coke
  from coke ovens that run for their gas, and refinery streams (vacuum gasoil,
  kerosene, diesel) that are left over. Its carbon is in China's total, so it
  has to appear somewhere. In the baseline of 2026-12-14 it is 497 Mt CO2 of
  oil products and 170 Mt of coke in 2025. The bar is the change in this
  waste, not a removal.
- **Gap** must be zero. The scripts stop if the factors do not add up to the
  difference of the two totals.

### What is in "other" (fuel shift)

Every switch to a fuel that is not electricity, hydrogen, ammonia or methanol.
A switch is valued at what the service emitted per unit on the fuel it left,
less what it emits on the fuel it moved to, so coal to gas counts as well as
coal to biomass. Biomass carries no CO2, as in the model's own accounts.
`results/switch_pairs.csv` lists every switch (label `fuel shift: other`).
For baseline v15 against net zero v4 (2026-12-14) it is 485 Mt CO2 in 2060:

| Switch | Mt CO2 in 2060 |
|---|---|
| Industrial heat, coal to biomass | 219 |
| Industrial heat, gas and oil products to biomass | 73 |
| Cement, aluminium and chemicals furnaces, to biomass | 55 |
| Plastics, gas cracker to ethanol-based ethylene | 87 |
| Cement furnaces, coal to gas | 45 |
| Others, each below 5 | 6 |

So it is mostly biomass in industry. A name such as "biomass and other fuels"
would describe it better; it is set by the labels in `technologies.csv` and
the part names in `run_attribution.py`.

### What is in "unused output"

Fuel that a technology in China produces and that no technology takes. The
model allows this: supply only has to be at least as large as demand. Its
carbon was counted when the crude oil or coal entered China, so it is part of
China's total although nothing burns it. No user can be charged for it, so it
has a line of its own. `tables/build_notes.csv` lists the amounts.

| Mt CO2 | 2025 | Baseline 2060 | Net zero 2060 |
|---|---|---|---|
| Oil products | 497 | 95 | 21 |
| Coke | 170 | 120 | 163 |

- **Oil products**: refinery streams left over inside the refinery. In the
  2025 baseline the refinery makes 694 GWa of products and leaves 202 GWa
  unused: vacuum gasoil 97, kerosene 43, diesel 22, gasoline 16, naphtha from
  the crackers 15, light fuel oil 7, atmospheric gasoil 2.
- **Coke**: the coke oven runs for its gas, which supplies by-product hydrogen
  to refinery hydrotreating, and the coke itself has no user once the blast
  furnace is gone.

A positive bar means less of this waste, not a removal of CO2. Both are model
artefacts rather than results. The choices are to show the line as it is, to
charge the waste to the users of the same fuel (`--absorb coke`,
`--absorb "oil products"`), or to fix the scenarios so that the waste does not
occur. With `--absorb` the used fuel carries the carbon of the wasted fuel, so
the line becomes zero and its amount spreads over the parts that use or
replace that fuel: fuel supply, electrification, hydrogen, other and trade.
Both run scripts accept the option. The absorbed results add up exactly but
have not been checked bar by bar.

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

After a change to the mapping, run the tests (below) and rerun.

## Checks to make on every run

- The script printed the factor table and did not stop: the factors add up.
- In `results/carbon_balance.csv`, `identity_minus_tables` and `gap` are zero
  in every row.
- The 2060 net-zero total in the figure is the model's value. For
  `chn_nz2060_sf` it is about -393 Mt CO2, because the scenario's cap for China
  is copied from a global 1.5 °C scenario and is net negative in 2060.

## What is still open

The figures are a first pass. These choices each move more than 50 Mt CO2 in
some year and have not been decided:

1. **Coke with no user.** Shown as unused output. The alternative,
   `--absorb coke`, charges it to the users of coke-oven gas.
2. **Refinery streams with no user.** Shown as unused output. The alternative
   is `--absorb "oil products"`. Whether the refinery really overproduces this
   much in the model has not been checked.
3. **Gas pipeline losses** are all charged to domestic gas and none to
   imports. Sharing them moves up to about 100 Mt in 2060 between fuel supply
   and trade.
4. **Methanol exports** are valued at the average intensity of all methanol
   made in China, not at the intensity of the plants that export.
5. **Steam-cracker gas with no user** (about 60 Mt).
6. **Fuels marked `none` that gain a little share** are relabelled
   `fuel shift: other` automatically; the build notes list them.

Known limits of the scenarios themselves, not of the method: the baseline
already makes and exports large amounts of bio-methanol, and almost half of
aviation runs on hydrogen in net zero by 2060. Both shape the hydrogen and
methanol parts.

`run_over_time` is newer than the rest: it adds up exactly, but its individual
bars have not been reviewed.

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
