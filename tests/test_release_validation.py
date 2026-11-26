"""The release must validate both a legacy copy and an already migrated copy."""
import importlib.util
from pathlib import Path
import sqlite3
import pytest
from crypto_pipeline.cycle_migration import migrate
from crypto_pipeline.storage.migrations import apply_migrations


@pytest.mark.parametrize("extended", [False, True])
def test_repeatable_copy_validation(tmp_path, extended):
    script = Path(__file__).resolve().parents[1] / "scripts" / "validate_lifecycle_copy.py"
    spec = importlib.util.spec_from_file_location("copy_validator", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    source = tmp_path / "source.db"
    with sqlite3.connect(source) as conn:
        apply_migrations(conn)
        if extended:
            migrate(conn)
    initial = source.read_bytes()
    report = module.validate(source, tmp_path / "review")
    assert report["versions"] == (4, 2)
    assert report["initial_extension"] == (2 if extended else None)
    assert report["repeatable"] and report["foreign_key_violations"] == 0
    assert bool(report["added_tables"]) != extended
    assert source.read_bytes() == initial
    with pytest.raises(FileExistsError):
        module.validate(source, tmp_path / "review")


def test_importing_package_entrypoint_does_not_start_collection(monkeypatch):
    import importlib
    from crypto_pipeline import cli

    def unexpected_launch():
        pytest.fail("Importing a module must not dispatch collection")

    monkeypatch.setattr(cli, "main", unexpected_launch)
    importlib.import_module("crypto_pipeline.__main__")
