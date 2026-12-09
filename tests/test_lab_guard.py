import os
from pathlib import Path
import socket
import sqlite3
import pytest

def test_release_lab_denies_egress_and_out_of_root_writes():
    if 'ENGINE_LAB_ROOT' not in os.environ:
        pytest.skip('The lab guard is installed by python scripts/offline.py test')
    root = Path(os.environ['ENGINE_LAB_ROOT'])
    assert os.environ['ENGINE_LAB_GUARDED'] == '1'
    installation = Path(os.environ['CRYPTO_PIPELINE_ROOT'])
    assert installation.is_relative_to(root)
    for name in ('data/raw', 'data/db', 'logs', 'data/state'):
        assert (installation/name).is_dir()
    with socket.socket() as sock, pytest.raises(PermissionError, match='IP networking disabled'):
        sock.connect_ex(('127.0.0.1', 1))
    with pytest.raises(PermissionError, match='DNS disabled'):
        socket.getaddrinfo('reserved.invalid', 80)
    outside = root.parent / (root.name + '-forbidden')
    with pytest.raises(PermissionError, match='Lab writes'):
        outside.write_text('forbidden')
    with pytest.raises(PermissionError, match='Lab writes'):
        sqlite3.connect(outside)
    assert not outside.exists()
