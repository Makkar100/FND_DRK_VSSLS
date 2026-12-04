import sys
from pathlib import Path

# Make repo-root scripts importable (fetch_sar_phase2a.py etc.)
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
