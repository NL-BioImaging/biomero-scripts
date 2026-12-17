#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Original work Copyright (C) 2014 University of Dundee
#                                   & Open Microscopy Environment.
#                    All Rights Reserved.
# Modified work Copyright 2022 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.

"""
BIOMERO SLURM Setup Validation Script (Admin Only)

This administrative script provides comprehensive validation and monitoring
of SLURM cluster setup for BIOMERO workflow execution.

**ADMIN ONLY**: This script requires OMERO administrator privileges.

Key Features:
- Validate SLURM cluster connectivity and configuration
- Check availability of workflow container images
- Monitor pending image downloads and builds
- Verify converter tool availability
- Display available data files on cluster
- Report per-image structured status and log locations

Setup Validation:
- BIOMERO version information
- SLURM connection status
- Available workflow models and versions
- READY, RUNNING, and FAILED image counts with concise failure reasons
- Converter tool availability
- Data file inventory
- Per-image array logs and structured status
- Configured Slurm resources (partition, gres, gpus) of each workflow's CPU
  and GPU run

Administrative Use:
- Initial setup verification after installation
- Troubleshooting connection or configuration issues
- Monitoring workflow image availability
- Checking setup progress during initialization

This script is primarily used by OMERO administrators to verify
and monitor the BIOMERO-SLURM integration setup.

Authors: Torec Luik, OMERO Team
Institution: Amsterdam UMC, University of Dundee
License: GNU GPL version 2 (see LICENSE)
"""

import omero
import omero.gateway
from omero import scripts
from omero.rtypes import rstring, unwrap
from omero.gateway import BlitzGateway
from biomero import SlurmClient, WorkflowTracker, constants
from biomero.detached import detached_mode_enabled
from biomero.maintenance import metadata_refresh_statuses
import logging
import os
import sys
from typing import TYPE_CHECKING, Dict, Tuple
import pkg_resources

# Version constant for easy version management
VERSION = "2.9.0"

if TYPE_CHECKING:
    from biomero.cluster_load import JobResources

logger = logging.getLogger(__name__)
# Ping interval of the OMERO session keepalive; stays well below OMERO's
# default 10-minute session timeout.
SCRIPT_CLIENT_KEEPALIVE_SECONDS = 60


def enable_script_client_keepalive(
    client: omero.client,
    seconds: int = SCRIPT_CLIENT_KEEPALIVE_SECONDS,
) -> None:
    """Keep the OMERO script session alive during long steps.

    OMERO pings the session from a background thread, so the session also
    survives a single step that runs longer than the session timeout.

    Args:
        client (omero.client): The script client that owns the session.
        seconds (int): Interval between keepalive pings.
    """
    client.enableKeepAlive(seconds)
    logger.info(f"Enabled OMERO script-client keepalive every {seconds} seconds")


def format_image_pull_status(status):
    """Format exact READY/RUNNING/FAILED counts and concise failures."""
    counts = status.get("counts", {})
    lines = [
        "Image initialization:",
        f"  READY: {counts.get('READY', 0)}",
        f"  RUNNING: {counts.get('RUNNING', 0)}",
        f"  FAILED: {counts.get('FAILED', 0)}",
    ]
    failed = [
        image for image in status.get("images", [])
        if image.get("state") == "FAILED"
    ]
    if failed:
        lines.append("  Failure details:")
        for image in failed:
            reason = image.get("reason") or "unknown failure"
            exit_code = image.get("exit_code")
            exit_text = (
                f" (exit {exit_code})" if exit_code is not None else "")
            lines.append(
                f"    {image.get('name')}:{image.get('version')} - "
                f"{reason}{exit_text}")
    return "\n".join(lines)


def format_metadata_maintenance_status(requests):
    """Short Activities status; timestamps, scope and backup details in the log."""
    if not requests:
        return 'No metadata maintenance requests.'
    lines = ['Metadata maintenance (active and 5 recent completed/failed requests):']
    for request in requests:
        report = request['report']
        counts = report.get('counts', {})
        outcomes = ', '.join(f'{key}={value}' for key, value in counts.items())
        total = report.get('discovered')
        processed = report.get('processed', sum(counts.values()))
        progress = f'{processed}/{total}' if total is not None else 'awaiting discovery'
        lines.append(f"  {request['request_id']}: {request['status']}; {progress}"
                     + (f'; {outcomes}' if outcomes else ''))
        if request.get('error'):
            lines.append(f"    Failure: {request['error'][:200]}")
        logger.info('Metadata maintenance request %s: %s; %s; %s; created=%s; modified=%s; view=%s; backups=%s',
                    request['request_id'], request['status'], progress, outcomes,
                    request['created_on'], request['modified_on'],
                    request.get('options', {}).get('view_version', 'v0'),
                    report.get('backup_directory') or 'not recorded')
        if request.get('error'):
            logger.warning('Metadata maintenance request %s: %s', request['request_id'], request['error'])
    if not detached_mode_enabled() and any(r['status'] in ('QUEUED', 'RUNNING') for r in requests):
        lines.append('  Detached mode is disabled; unfinished requests cannot progress.')
    lines.append('Detailed progress and outcomes: worker biomero.log, using the request ID.')
    return '\n'.join(lines)


def describe_job_resources(job: "JobResources") -> str:
    """One cell of the resources table: partition, gres and gpus.

    Args:
        job (JobResources): The resources of one run, from
            ``biomero.cluster_load``.

    Returns:
        str: The partition (or the scheduler default), then gres and gpus.
    """
    text = job.partition or "(scheduler default)"
    if job.gres:
        text += f" gres {job.gres}"
    if job.gpus:
        text += f" gpus {job.gpus}"
    return text


def format_workflow_resources(
        resources: "Dict[str, Tuple[JobResources, JobResources]]",
        inject_gpu_flag: bool) -> str:
    """Table of the configured Slurm resources of each workflow's runs.

    Args:
        resources (Dict[str, Tuple[JobResources, JobResources]]): Workflow
            name -> (CPU run, GPU run) as ``biomero.cluster_load.JobResources``.
        inject_gpu_flag (bool): Whether a run's CPU/GPU choice is applied.

    Returns:
        str: One line per workflow, with a note line where a setting
        surprises (a GPU on CPU runs, a run choice without effect).
    """
    lines = ["Resources per workflow, configured (CPU run | GPU run):"]
    for name, (cpu, gpu) in sorted(resources.items()):
        lines.append(f"  {name}: {describe_job_resources(cpu)} | "
                     f"{describe_job_resources(gpu)}")
        if cpu.requests_gpu:
            lines.append("    ! CPU runs also request a GPU")
    if not inject_gpu_flag:
        lines.append("  ! per-run CPU/GPU choice does not change Slurm "
                     "resources (inject_gpu_flag is off); each workflow "
                     "follows its own default")
    return "\n".join(lines)


def workflow_resources_message(slurm_client: SlurmClient) -> str:
    """The resources report; a failure only loses this block of the check.

    Args:
        slurm_client (SlurmClient): The client of the running check.

    Returns:
        str: The report, or a one-line notice when it cannot be resolved.
    """
    try:
        workflow_names = list(slurm_client.slurm_model_paths)
        logger.debug(f"Resolving the resources of {len(workflow_names)} "
                     "workflows")
        resources_per_workflow = {
            name: (slurm_client.get_workflow_resources(name, False),
                   slurm_client.get_workflow_resources(name, True))
            for name in workflow_names}
        report = format_workflow_resources(
            resources_per_workflow, slurm_client.inject_gpu_flag)
        logger.debug(f"Workflow resources report:\n{report}")
        return report
    except Exception:
        logger.exception("Could not resolve the workflow resources")
        return "Resources per workflow: unavailable; see activity log."


def runScript():
    """Main entry point for SLURM setup validation script.
    
    Performs comprehensive validation of BIOMERO-SLURM integration
    including connectivity testing, workflow availability checking,
    converter verification, and structured image initialization status.
    
    Validation includes:
        - BIOMERO version information
        - SLURM cluster connectivity
        - Exact READY, RUNNING, and FAILED image counts
        - Converter tool availability
        - Data file inventory
        - Per-image array log and status location
        - Configured Slurm resources of each workflow's CPU and GPU run
    
    Results are displayed to the user with concise per-image failure reasons.
    """

    client = scripts.client(
        'Slurm Check Setup (Admin Only)',
        '''Check Slurm setup, e.g. available workflows.
        
        **ADMIN ONLY**: Requires OMERO administrator privileges.
        ''',
        scripts.Bool('Check Slurm', default=True,
                     description='Uncheck for metadata maintenance status only, without an HPC connection.'),
        namespaces=[omero.constants.namespaces.NSDYNAMIC],
        version=VERSION,
        authors=["Torec Luik"],
        institutions=["Amsterdam UMC"],
        contact='cellularimaging@amsterdamumc.nl',
        authorsInstitutions=[[1]]
    )

    try:
        # Check if user is admin
        conn = BlitzGateway(client_obj=client)
        user = conn.getUser()
        is_admin = user.isAdmin()
        user_id = conn.getUserId()
        
        logger.info(f"User ID {user_id} admin status: {is_admin}")
        
        if not is_admin:
            logger.warning("Access denied: Admin privileges required")
            client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(
                f"ACCESS DENIED: This administrative script requires OMERO "
                f"administrator privileges. User ID {user_id} is not an admin."
            ))
            return
        
        logger.info("Admin access confirmed, proceeding with setup check")
        enable_script_client_keepalive(client)
        try:
            with WorkflowTracker() as tracker:
                message = format_metadata_maintenance_status(metadata_refresh_statuses(tracker))
        except Exception:
            logger.exception('Could not read metadata maintenance status')
            message = 'Metadata maintenance status unavailable; see activity log for details.'
        check_slurm = unwrap(client.getInput('Check Slurm'))
        if check_slurm is None:
            check_slurm = True
        if not check_slurm:
            client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(message))
            return
        maintenance_message = message
        with SlurmClient.from_config() as slurmClient:
            bio_version = pkg_resources.get_distribution("biomero").version
            message = f"== BIOMERO v{bio_version} =="
            message += f"\nConnected: {slurmClient.validate()}" + \
                    f"\n Slurm: {slurmClient}\n"
            models, data = slurmClient.get_all_image_versions_and_data_files()
            models = {name: versions for name, versions in models.items()
                      if versions}
            image_status = slurmClient.get_image_pull_status()
            message += "\n" + format_image_pull_status(image_status)
            message += f"\n>> Available Models: {models}."
            # Check converters:
            converters = slurmClient.list_available_converter_versions()
            message += f"\n>> Available Converters: {converters}."
            message += f"\n>> Available Data: {data}."
            message += (
                f"\n>> Per-image logs and structured status: "
                f"{slurmClient.slurm_script_path}/image-pulls"
            )
            message += "\n\n" + workflow_resources_message(slurmClient)
            
            logger.info(message)

        client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(str(message) + '\n' + maintenance_message))

    finally:
        client.closeSession()


if __name__ == '__main__':
    # Some defaults from OMERO; don't feel like reading ice files.
    # Retrieve the value of the OMERODIR environment variable
    OMERODIR = os.environ.get('OMERODIR', '/opt/omero/server/OMERO.server')
    LOGDIR = os.path.join(OMERODIR, 'var', 'log')
    LOGFORMAT = "%(asctime)s %(levelname)-5.5s [%(name)40s] " \
                "[%(process)d] (%(threadName)-10s) %(message)s"
    # Added the process id
    LOGSIZE = 500000000
    LOGNUM = 9
    log_filename = 'biomero.log'
    # Create a stream handler with INFO level (for OMERO.web output)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setLevel(logging.INFO)
    # Create DEBUG logging to rotating logfile at var/log
    logging.basicConfig(level=logging.DEBUG,
                        format=LOGFORMAT,
                        handlers=[
                            stream_handler,
                            logging.handlers.RotatingFileHandler(
                                os.path.join(LOGDIR, log_filename),
                                maxBytes=LOGSIZE,
                                backupCount=LOGNUM)
                        ])
       
    # Silence some of the DEBUG - Extended for cleaner BIOMERO logs
    logging.getLogger('omero.gateway.utils').setLevel(logging.WARNING)
    logging.getLogger('omero.gateway').setLevel(logging.WARNING)  # Silences proxy creation spam
    logging.getLogger('omero.client').setLevel(logging.WARNING)
    logging.getLogger('paramiko.transport').setLevel(logging.WARNING)
    logging.getLogger('paramiko.sftp').setLevel(logging.WARNING)
    logging.getLogger('urllib3').setLevel(logging.WARNING)
    logging.getLogger('requests').setLevel(logging.WARNING)
    logging.getLogger('requests_cache').setLevel(logging.WARNING)  # Cache logs
    logging.getLogger('requests-cache').setLevel(logging.WARNING)  # Alt naming
    logging.getLogger('requests_cache.core').setLevel(logging.WARNING)  # Core module
    logging.getLogger('requests_cache.backends').setLevel(logging.WARNING)
    logging.getLogger('requests_cache.backends.base').setLevel(logging.WARNING)
    logging.getLogger('requests_cache.backends.sqlite').setLevel(
        logging.WARNING)
    logging.getLogger('requests_cache.policy').setLevel(logging.WARNING)
    logging.getLogger('requests_cache.policy.actions').setLevel(
        logging.WARNING)
    logging.getLogger('invoke').setLevel(logging.WARNING)
    logging.getLogger('fabric').setLevel(logging.WARNING)  # SSH operations
    logging.getLogger('Ice').setLevel(logging.ERROR)
    logging.getLogger('ZeroC').setLevel(logging.ERROR)

    runScript()
