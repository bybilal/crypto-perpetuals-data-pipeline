"""Crash only this owned guarded child at a named persistence boundary."""

from pathlib import Path
import sys, os
from phase2_fixture import setup, Task, FOCUS
from crypto_pipeline.parallel.engine import run


def hook(stage, *args):
    if stage == sys.argv[2]:
        os._exit(77)


ctx = setup(Path(sys.argv[1]), hook=hook)
run(ctx, "crash", [Task("SIM-ATLAS", "oi", (FOCUS,))])
