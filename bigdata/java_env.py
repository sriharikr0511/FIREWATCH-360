import os
import re
import shutil
from pathlib import Path


def configure_java_home() -> str:
    java_home = os.environ.get("JAVA_HOME", "").strip()
    if re.match(r"^[A-Za-z]:[\\/]", java_home):
        java_home = ""
    if not java_home:
        java = shutil.which("java")
        if not java:
            raise RuntimeError("JAVA_HOME is unset and Java was not found on PATH")
        java_path = Path(java).resolve()
        if java_path.parent.name != "bin":
            raise RuntimeError(f"Cannot infer JAVA_HOME from Java executable: {java_path}")
        java_home = str(java_path.parent.parent)
        os.environ["JAVA_HOME"] = java_home
    if not (Path(java_home) / "bin" / "java").is_file():
        raise RuntimeError(f"JAVA_HOME does not point to a Java installation: {java_home}")
    return java_home
