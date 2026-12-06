"""Execute the overview and cleaning notebooks and compare their output with the CLI."""
import argparse
import os
import tempfile
from pathlib import Path

import nbformat
from nbclient import NotebookClient

from .config import INTERIM, LOGS, PROCESSED, ROOT
from .pipeline import run_comparison, write_json


def run(debug, cli_output, report):
    with tempfile.TemporaryDirectory(prefix="notebook-", dir=PROCESSED) as directory:
        output = Path(directory) / "notebook.parquet"
        os.environ.setdefault("IPYTHONDIR", str(output.parent / "ipython"))
        os.environ.setdefault("JUPYTER_RUNTIME_DIR", str(output.parent / "jupyter-runtime"))
        os.environ["LAB_DEBUG_PARQUET"] = str(debug.resolve())
        os.environ["LAB_NOTEBOOK_OUTPUT"] = str(output.resolve())
        for name in ("01_overview.ipynb", "02_cleaning.ipynb"):
            path = ROOT / "notebooks" / name
            notebook = nbformat.read(path, as_version=4)
            NotebookClient(notebook, timeout=600, kernel_name="python3",
                           resources={"metadata": {"path": str(path.parent)}}).execute()
        if not run_comparison(output, cli_output):
            raise ValueError("Разные значения или порядок строк в блокноте и CLI")
    result = {"notebook_matches_cli": True, "overview_notebook_executed": True,
              "cleaning_notebook_executed": True}
    write_json(report, result)
    print(result, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--debug", type=Path, default=INTERIM / "debug.parquet")
    parser.add_argument("--cli-output", type=Path, default=PROCESSED / "clean_debug.parquet")
    parser.add_argument("--report", type=Path, default=LOGS / "notebook_verification.json")
    args = parser.parse_args()
    PROCESSED.mkdir(parents=True, exist_ok=True)
    run(args.debug, args.cli_output, args.report)


if __name__ == "__main__":
    main()
