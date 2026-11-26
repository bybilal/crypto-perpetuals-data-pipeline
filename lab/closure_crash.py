"""Inject a process exit during a local-only repair in a disposable test directory."""

import os
import sys
from pathlib import Path
from dataclasses import replace
from phase2_fixture import setup
from crypto_pipeline.parallel.engine import repair

if __name__ == "__main__":
    root, stage, attempt = sys.argv[1:]
    ctx = setup(Path(root))

    def fault(name, task, aid):
        if name == stage:
            os._exit(74)

    repair(replace(ctx, hook=fault), "interrupted-local", attempt=attempt, limit=1)
