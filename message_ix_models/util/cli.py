import re
from pathlib import Path

import click


@click.command("format-csv")
@click.argument("path", metavar="FILE", type=click.Path(readable=True, path_type=Path))
@click.option("--overwrite", is_flag=True)
def cli(path: Path, overwrite: bool) -> None:
    """Format a CSV file.

    FILE must exist and be valid CSV readable with genno.operator.read_file(). Modified
    CSV data is written to FILE (if --overwrite is given) or FILE.formatted (if not).
    The modified data has:

    - All
    - Header and data rows formatted such that:
      - Columns are aligned vertically, as in a fixed-width format, and
      - There is exactly 1 space between the comma (",") following the longest entry in
        any column and the next column.
    """
    import pandas as pd

    # Determine column widths using pandas
    columns = (
        pd.read_csv(path, comment="#", skipinitialspace=True)
        .astype(str)  # All entries to string
        .apply(lambda s: s.str.len())  # Length of each entry in each column
        .max()  # Maximum length within each column
        .to_dict()
    )

    # Create a template for string formatting
    template = ""
    for i, (col_name, width) in enumerate(columns.items()):
        # Length of the label or of the longest data entry, except on the last column
        last = i + 1 == len(columns)
        width = 0 if last else (max(len(col_name), width) + 2)
        # Format field number `i` with "," and ≥ 1 trailing space
        template += f"{{{i}:<{width}}}"

    # Regular expression for splitting lines: split on a comma followed by 0 or more
    # space characters, but do not capture the comma itself
    pattern = re.compile("(?<=,) *")

    # Target path for output
    target = path.with_suffix(".csv.formatted")

    # Open both input and output files
    with open(path) as f_in, open(target, "w") as f_out:
        # Iterate over lines
        for i, line in enumerate(f_in):
            # Non-data line (comment or blank line): output as-is
            if line[0] in "#\n":
                f_out.write(line)
                continue

            # Data line: split to fields, format using the template, write to f_out
            f_out.write(template.format(*pattern.split(line)))

    print(f"Wrote {i + 1} lines to {target}")

    if overwrite:
        target.move(path)
        print(f"Replaced {path}")
