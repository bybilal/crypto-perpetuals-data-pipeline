"""Manual admission for regular collection. Never clears a provider incident."""
import argparse
import json
import os
import shutil
from . import access_breaker as breaker
from .events import logging_run, emit
from .config import PROJECT_ROOT

RESERVE = 4 * 1024**3


def pause_file():
    return breaker.STATE_PATH.with_name('operator-paused')


def reason():
    if pause_file().exists():
        return "Operator paused"
    if shutil.disk_usage(breaker.STATE_PATH.parent).free < RESERVE:
        return "Disk reserve below 4 GiB"
    return None


def control(action):
    with breaker.locked():
        state = breaker.read()
        marker = pause_file()
        if action == 'pause':
            with marker.open('a') as output:
                output.flush()
                os.fsync(output.fileno())
        elif action == 'resume':
            if state['suspended'] or not state.get('cleared_run_id'):
                raise ValueError('Provider clearance required; operator resume cannot clear a provider incident')
            marker.unlink(missing_ok=True)
        if action != 'status':
            directory = os.open(marker.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        result = dict(operator_paused=marker.exists(), provider_suspended=state['suspended'],
                      reason=reason() or (state.get('reason') if state['suspended'] else None))
        emit('regular_control',action,**result)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['pause','resume','status'])
    action = parser.parse_args().action
    if action == 'status':
        print(json.dumps(control(action)))
    else:
        with logging_run(PROJECT_ROOT/'logs', human=True):
            print(json.dumps(control(action)))


if __name__ == '__main__':
    main()
