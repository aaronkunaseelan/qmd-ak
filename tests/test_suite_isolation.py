"""The suite runs beside production: its daemons never name the live heavy lease."""

import os
from pathlib import Path

from qmd2 import ingestd

PRODUCTION_LEASE = Path('/run/lock/qmd-batch-heavy.lock')


def test_a_suite_daemon_lease_is_private_to_the_test(tmp_path):
    assert ingestd.LEASE != PRODUCTION_LEASE
    assert os.environ['QMD2_HEAVY_LEASE'] == str(ingestd.LEASE)
    assert tmp_path in ingestd.LEASE.parents
