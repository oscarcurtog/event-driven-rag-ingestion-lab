"""Permite ejecutar los scripts con python -m desde la raíz sin instalación editable."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
