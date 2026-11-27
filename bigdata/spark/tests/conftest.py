import sys
from pathlib import Path

SPARK_ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(SPARK_ROOT))
