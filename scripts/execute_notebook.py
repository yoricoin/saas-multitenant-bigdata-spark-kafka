#!/usr/bin/env python3
"""
Exécute toutes les cellules de code du notebook notebooks/Jalon1_Parties_1_2_3.ipynb
dans l'environnement PySpark (Python 3.11) et enregistre les sorties (stdout) directement
dans les cellules du fichier .ipynb.
"""

import io
import json
import sys
import traceback
from contextlib import redirect_stdout, redirect_stderr

NOTEBOOK_PATH = "notebooks/Jalon1_Parties_1_2_3.ipynb"


def main():
    with open(NOTEBOOK_PATH, "r", encoding="utf-8") as f:
        nb = json.load(f)

    global_ns = {"__name__": "__main__"}
    exec_count = 1

    for idx, cell in enumerate(nb.get("cells", [])):
        if cell.get("cell_type") != "code":
            continue

        source_lines = cell.get("source", [])
        code = "".join(source_lines)
        print(f"=== Exécution de la cellule de code #{exec_count} (index={idx}) ===")

        out_buf = io.StringIO()
        err_buf = io.StringIO()
        cell_outputs = []

        try:
            with redirect_stdout(out_buf), redirect_stderr(err_buf):
                exec(compile(code, f"<cell-{exec_count}>", "exec"), global_ns)
        except Exception:
            tb_str = traceback.format_exc()
            cell_outputs.append({
                "output_type": "error",
                "ename": "ExecutionError",
                "evalue": "Error executing cell",
                "traceback": tb_str.splitlines(True),
            })
            print(tb_str, file=sys.stderr)

        stdout_text = out_buf.getvalue()
        if stdout_text:
            print(stdout_text)
            cell_outputs.insert(0, {
                "name": "stdout",
                "output_type": "stream",
                "text": stdout_text.splitlines(True),
            })

        cell["execution_count"] = exec_count
        cell["outputs"] = cell_outputs
        exec_count += 1

    # Arrêter proprement la SparkSession à la fin
    if "spark" in global_ns:
        try:
            global_ns["spark"].stop()
        except Exception:
            pass

    with open(NOTEBOOK_PATH, "w", encoding="utf-8") as f:
        json.dump(nb, f, indent=1, ensure_ascii=False)

    print(f"[OK] Notebook exécuté et sauvegardé avec toutes ses sorties dans '{NOTEBOOK_PATH}'.")


if __name__ == "__main__":
    main()
