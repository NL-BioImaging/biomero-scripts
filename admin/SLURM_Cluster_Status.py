#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Copyright 2026 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.
#
"""Check whether the Slurm cluster is reachable and store the answer.

The web plugin starts this script in the background when the stored check is
too old. It builds a light client (no GitHub lookups), runs
``SlurmClient.check_cluster`` within ``[SLURM] cluster_check_timeout`` and
stores the snapshot that every user's status page reads. Storing ends the
claim that started the check.

It takes no inputs, is not admin-only and is harmless to run by hand: the
only effect is a fresh stored check. On success it prints nothing, so a run
leaves a job row and no output files (the script is not dynamic, so OMERO does
not run it an extra time to compute its parameters). Details go to the BIOMERO log only; an
unreachable cluster is a stored result, not an error.
"""

import logging
import logging.handlers
import os

import omero.scripts as omscripts
from biomero import SlurmClient
from biomero.database import (
    EngineHolder, EngineManager, store_cluster_snapshot)

# Version constant for easy version management
VERSION = "2.10.0b11"

logger = logging.getLogger(__name__)


def check_and_store(configfile: str = '') -> None:
    """Check the cluster and store the snapshot.

    The cluster being down is not an error: it is stored as the result. Only
    a problem outside the check (no database URL, a database that cannot be
    written) raises.

    Args:
        configfile (str): Optional path of an extra configuration file.

    Raises:
        ValueError: If no tracking database URL is configured.
    """
    url = SlurmClient.read_tracking_database_url(configfile)
    if not url:
        raise ValueError(
            "No tracking database: set SQLALCHEMY_URL or [ANALYTICS] "
            "sqlalchemy_url to store the cluster check")
    settings = SlurmClient.read_cluster_check_settings(configfile)
    with SlurmClient.from_config(
            configfile=configfile, config_only=True,
            resolve_workflow_images=False) as slurm_client:
        snapshot = slurm_client.check_cluster(settings.timeout)
    holder = EngineHolder()
    EngineManager.acquire(holder, sqlalchemy_url=url)
    try:
        store_cluster_snapshot(EngineManager.get_session(), snapshot)
    finally:
        EngineManager.release(holder)
    logger.info(f"Stored cluster check: reachable={snapshot.reachable}, "
                f"failure={snapshot.failure}")


def runScript() -> None:
    """Main entry point: run one cluster check and store it."""
    client = omscripts.client(
        "SLURM Cluster Status",
        """Checks whether the Slurm cluster is reachable; started
        automatically.

        BIOMERO starts this check itself in the background, so you do not
        need to run it. Running it by hand only refreshes the stored check
        that the Run Workflow page shows.
        """,
        # No dynamic namespace: it can make OMERO run the script once more, as a
        # parameter job, before a run, and that job leaves a stdout and
        # a stderr file (the ParseExit trace) for each check. The script has
        # no inputs to compute, so OMERO parses it once, at upload.
        version=VERSION,
        authors=["Torec Luik"],
        institutions=["Amsterdam UMC"],
        contact="t.t.luik@amsterdamumc.nl",
        authorsInstitutions=[[1]]
    )
    try:
        check_and_store()
    except Exception as e:
        # The log only: a failure is not worth an output file for every
        # check, and OMERO shows the script as failed through the raise.
        logger.error(f"Could not run the cluster check: {e!r}", exc_info=True)
        raise
    finally:
        client.closeSession()


if __name__ == "__main__":
    # Log to the BIOMERO log file only. A stream handler would write to the
    # script's stdout or stderr, and OMERO stores a non-empty one as a file.
    # force=True: basicConfig does nothing when an imported module already
    # put a handler on the root logger, which would then print to the stream.
    OMERODIR = os.environ.get("OMERODIR", "/opt/omero/server/OMERO.server")
    LOGDIR = os.path.join(OMERODIR, "var", "log")
    LOGFORMAT = "%(asctime)s %(levelname)-5.5s [%(name)40s] " \
                "[%(process)d] (%(threadName)-10s) %(message)s"
    logging.basicConfig(level=logging.DEBUG,
                        force=True,
                        format=LOGFORMAT,
                        handlers=[
                            logging.handlers.RotatingFileHandler(
                                os.path.join(LOGDIR, "biomero.log"),
                                maxBytes=500000000, backupCount=9)
                        ])
    # One check runs every interval: keep the library chatter out of the log.
    for noisy in ('omero.gateway.utils', 'omero.gateway', 'omero.client',
                  'paramiko.transport', 'paramiko.sftp', 'urllib3',
                  'requests', 'requests_cache', 'invoke', 'fabric'):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    logging.getLogger('Ice').setLevel(logging.ERROR)
    logging.getLogger('ZeroC').setLevel(logging.ERROR)
    runScript()
