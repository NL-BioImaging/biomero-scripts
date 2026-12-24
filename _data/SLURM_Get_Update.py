#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Original work Copyright (C) 2014 University of Dundee
#                                   & Open Microscopy Environment.
#                    All Rights Reserved.
# Modified work Copyright 2022 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.

"""
BIOMERO SLURM Job Status and Update Script

This script provides job monitoring and log file retrieval capabilities
for SLURM jobs submitted through the BIOMERO workflow system.

Key Features:
- Monitor status of active SLURM jobs
- Retrieve log files from completed jobs
- Attach log files to OMERO projects as file annotations
- Support for both running and completed job queries
- User-friendly job selection interface
- Comprehensive error handling and status reporting

Job Monitoring Capabilities:
- Active Jobs: Real-time status checking of running workflows
- Completed Jobs: Log file retrieval and attachment to OMERO
- Job History: Access to previously completed jobs
- Error Diagnostics: Log file analysis for troubleshooting

Usage Scenarios:
- Check progress of long-running workflows
- Retrieve detailed execution logs for debugging
- Monitor resource usage and job performance
- Troubleshoot failed or stalled jobs

This script complements the main workflow execution scripts by providing
monitoring and diagnostic capabilities after job submission.

Authors: Torec Luik, OMERO Team
Institution: Amsterdam UMC, University of Dundee
License: GNU GPL version 2 (see LICENSE)
"""

import omero
import omero.gateway
from omero import scripts
import omero.util.script_utils as script_utils
from omero.constants.namespaces import NSCREATED
from omero.gateway import BlitzGateway
from omero.rtypes import rstring, robject, unwrap, wrap
from biomero import SlurmClient, constants
import logging
import os
import sys

# Version constant for easy version management
VERSION = "2.10.0b10"

logger = logging.getLogger(__name__)

SLURM_JOB_ID = constants.results.OUTPUT_SLURM_JOB_ID
SLURM_JOB_ID_OLD = "SLURM Job Id (old)"
RUN_ON_GPU_NS = "GPU"
RUNNING_JOB = "Running Job"
COMPLETED_JOB = constants.results.OUTPUT_COMPLETED_JOB


def getUserProjects():
    """Retrieve list of user's OMERO projects for log file attachment.
    
    Creates temporary OMERO connection to fetch available projects
    that can be used as targets for attaching job log files.
    
    Returns:
        list: Formatted strings of "ID: Name" for each project,
            or error messages if connection fails.
    """
    try:
        client = omero.client()
        client.createSession()
        conn = omero.gateway.BlitzGateway(client_obj=client)
        conn.SERVICE_OPTS.setOmeroGroup(-1)
        objparams = [rstring('%d: %s' % (d.id, d.getName()))
                     for d in conn.getObjects('Project')]
        #  if type(d) == omero.model.ProjectI
        if not objparams:
            objparams = [rstring('<No objects found>')]
        return objparams
    except Exception as e:
        return ['Exception: %s' % e]
    finally:
        client.closeSession()


def runScript() -> None:
    """Main entry point for SLURM job monitoring and update script.
    
    Provides interface for monitoring active SLURM jobs and retrieving
    log files from completed jobs. Handles job status queries, log file
    downloading, and attachment to OMERO projects.
    
    The function manages:
        - Active job status monitoring
        - Completed job log file retrieval
        - OMERO project selection for log attachment
        - User interface for job selection
        - Error handling and status reporting
    """
    with SlurmClient.from_config() as slurmClient:

        _slurmjobs = slurmClient.list_active_jobs()
        _alljobs = slurmClient.list_all_jobs()
        # filters out active jobs, and job arrays (conversion jobs)
        # conversion jobs have different log file name that will fail anyway
        _oldjobs = [job for job in _alljobs if job not in _slurmjobs and ('_' not in job)]
        _projects = getUserProjects()
        client = scripts.client(
            'Slurm Get Update',
            '''Retrieve an update about your SLURM job.

            Will download the logfile if you select a completed job.
            ''',
            scripts.Bool(RUNNING_JOB, optional=True,
                         grouping="01", default=True),
            scripts.String(SLURM_JOB_ID, optional=True, grouping="01.1",
                           values=_slurmjobs),
            scripts.Bool(COMPLETED_JOB, optional=True,
                         default=False, grouping="02"),
            scripts.String(SLURM_JOB_ID_OLD, optional=True, grouping="02.1",
                           values=_oldjobs),
            scripts.List("Project", optional=False, grouping="02.5",
                         description="Project to attach workflow results to",
                         values=_projects),
            namespaces=[omero.constants.namespaces.NSDYNAMIC],
            version=VERSION,
            authors=["Torec Luik"],
            institutions=["Amsterdam UMC"],
            contact='cellularimaging@amsterdamumc.nl',
            authorsInstitutions=[[1]]
        )

        try:
            scriptParams = client.getInputs(unwrap=True)

            message = ""
            logger.info(f"Get Update: {scriptParams}\n")

            # Job id
            slurm_job_id = unwrap(client.getInput(SLURM_JOB_ID))
            slurm_job_id_old = unwrap(
                client.getInput(SLURM_JOB_ID_OLD)).strip()

            # Job State
            if unwrap(client.getInput(RUNNING_JOB)):
                message = check_job(slurmClient, message, slurm_job_id)
            if unwrap(client.getInput(COMPLETED_JOB)):
                message = check_job(slurmClient, message, slurm_job_id_old)

            # Job log
            if unwrap(client.getInput(RUNNING_JOB)):
                try:
                    latest_progress = slurmClient.get_active_job_progress(slurm_job_id)
                    update = f"Progress: {latest_progress}\n"
                    message += update
                except Exception as e:
                    message += f" Tailing logfile failed: {e}\n"

            if unwrap(client.getInput(COMPLETED_JOB)):
                try:
                    # Pull log from Slurm to server
                    tup = slurmClient.get_logfile_from_slurm(
                        slurm_job_id_old)
                    (dir, export_file, result) = tup
                    logger.debug(f"Pulled logfile {result.__dict__}")
                    # Upload logfile to Omero as Original File
                    output_display_name = f"Job logfile '{result.local}'"
                    namespace = NSCREATED + "/SLURM/SLURM_GET_UPDATE"
                    mimetype = 'text/plain'
                    obj = client.upload(export_file, type=mimetype)
                    obj_id = obj.id.val
                    url = f"get_original_file/{obj_id}/"
                    client.setOutput(constants.results.URL_OUTPUT,
                                     wrap({"type": "URL", "href": url}))
                    # Attach logfile (OriginalFile) to Project
                    conn = BlitzGateway(client_obj=client)
                    project_ids = unwrap(client.getInput("Project"))
                    logger.debug(project_ids)
                    project_id = project_ids[0].split(":")[0]
                    logger.debug(project_id)
                    project = conn.getObject("Project", project_id)
                    tup = script_utils.create_link_file_annotation(
                        conn, export_file, project, output=output_display_name,
                        namespace=namespace, mimetype=mimetype)
                    (file_annotation, ann_message) = tup
                    if len(project_ids) > 1:
                        # link to the other given projects too
                        for project_id in project_ids[1:]:
                            project_id = project_id.split(":")[0]
                            project = conn.getObject("Project", project_id)
                            # link it to project.
                            project.linkAnnotation(file_annotation)
                    # Script output
                    message += ann_message
                    client.setOutput(constants.results.FILE_ANNOTATION_OUTPUT,
                                     robject(file_annotation._obj))
                except Exception as e:
                    message += f" Importing logfile failed: {e}\n"

            client.setOutput(constants.results.MESSAGE_OUTPUT,
                             rstring(str(message)))

        finally:
            client.closeSession()


def check_job(slurmClient, message, slurm_job_id):
    try:
        job_status_dict, poll_result = slurmClient.check_job_status(
            slurm_job_ids=[slurm_job_id])
        logger.debug(f"{job_status_dict}, {poll_result.stdout}")
        if not poll_result.ok:
            logger.warning(f"Error checking job status: {poll_result.stderr}")
            message += f"\nError checking job status: {poll_result.stderr}"
        else:
            message += f"\n{job_status_dict}"
    except Exception as e:
        logger.warning(f"Show job failed: {e!r}", exc_info=True)
        message += f" Show job failed: {e!r}"
    return message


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
