import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from java_env import configure_java_home


def test_java_home_is_inferred_from_path(monkeypatch, tmp_path):
    java = tmp_path / "jdk" / "bin" / "java"
    java.parent.mkdir(parents=True)
    java.touch()
    monkeypatch.delenv("JAVA_HOME", raising=False)
    monkeypatch.setattr("java_env.shutil.which", lambda _: str(java))

    assert configure_java_home() == str(java.parent.parent)
    assert os.environ["JAVA_HOME"] == str(java.parent.parent)


def test_invalid_java_home_is_reported(monkeypatch):
    monkeypatch.setenv("JAVA_HOME", "/missing/java")

    with pytest.raises(RuntimeError, match="JAVA_HOME does not point"):
        configure_java_home()


def test_windows_java_home_is_ignored_in_wsl(monkeypatch, tmp_path):
    java = tmp_path / "jdk" / "bin" / "java"
    java.parent.mkdir(parents=True)
    java.touch()
    monkeypatch.setenv("JAVA_HOME", r"C:\Program Files\Java\jdk-25")
    monkeypatch.setattr("java_env.shutil.which", lambda _: str(java))

    assert configure_java_home() == str(java.parent.parent)
