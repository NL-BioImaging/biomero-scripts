#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Original work Copyright (C) 2014 University of Dundee
#                                   & Open Microscopy Environment.
#                    All Rights Reserved.
# Modified work Copyright 2022 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.

"""
BIOMERO CellPose Segmentation Workflow Script

This script provides direct access to CellPose segmentation on SLURM clusters
as part of the BIOMERO modular workflow system. Designed for advanced users
who need fine-grained control over the segmentation process.

Key Features:
- Direct CellPose segmentation execution on SLURM
- Configurable workflow parameters from GitHub repository
- Version selection for CellPose Singularity images
- Job time and email notification configuration
- Integration with BIOMERO data transfer pipeline

Workflow Steps (Manual Process):
1. Export data using _SLURM_Image_Transfer script
2. Convert data format using SLURM_Remote_Conversion script
3. Run this CellPose segmentation workflow
4. Import results using SLURM_Get_Results script

Note: For most users, SLURM_Run_Workflow provides automated execution
of this entire pipeline. This script is for advanced usage requiring
specific parameter control or debugging.

Container: torecluik/t_nucleisegmentation-cellpose (Docker Hub)
Requirements: SlurmClient, Fabric, SLURM cluster with CellPose image

Authors: Torec Luik, OMERO Team
Institution: Amsterdam UMC, University of Dundee
License: GNU GPL version 2 (see LICENSE)
"""

from __future__ import print_function
import omero
import os
import sys
from omero.grid import JobParams
from omero.rtypes import rstring, unwrap
from omero.gateway import BlitzGateway
import omero.scripts as omscripts
from biomero import SlurmClient, constants
import logging

# Version constant for easy version management
VERSION = "2.10.0b11"

logger = logging.getLogger(__name__)

_DEFAULT_MAIL = "No"
_DEFAULT_TIME = "00:15:00"


def runScript() -> None:
    """Main entry point for CellPose segmentation workflow on SLURM.
    
    Executes CellPose segmentation algorithm on SLURM cluster using
    pre-exported data. Provides direct access to workflow parameters
    and version selection for advanced users requiring fine control.
    
    The function handles:
        - SLURM client setup and validation
        - CellPose parameter configuration from GitHub
        - Version and data file discovery
        - Job submission with custom time limits
        - Email notification setup
        - Workflow execution monitoring
    """

    with SlurmClient.from_config() as slurmClient:

        params = JobParams()
        params.authors = ["Torec Luik"]
        params.version = VERSION
        params.description = f'''Script to run CellPose on slurm cluster.
        1. First run the {constants.IMAGE_EXPORT_SCRIPT} script to export your data
        to the cluster.
        2. Second, run the {constants.CONVERSION_SCRIPT} script to convert to TIFF.
        3. Third, run this workflow for Cellpose Segmentation.
        4. Finally, retrieve your data with {constants.IMAGE_IMPORT_SCRIPT}.
        **NOTE!** This step is normally handeled automatically by Slurm_Run_Workflow.
            Only use these modular scripts if you have a good reason to do so.
            
        Specifically will run:
        https://hub.docker.com/r/torecluik/t_nucleisegmentation-cellpose

        This runs a script remotely on the Slurm cluster.
        Connection ready? {slurmClient.validate()}
        '''
        params.name = 'Slurm Cellpose Segmentation'
        params.contact = 'cellularimaging@amsterdamumc.nl'
        params.institutions = ["Amsterdam UMC"]
        params.authorsInstitutions = [[1]]

        _versions, _datafiles = slurmClient.get_image_versions_and_data_files(
            'cellpose')
        _all_wf_params = slurmClient.get_workflow_parameters('cellpose')
        _workflow_params = {k: v for k, v in _all_wf_params.items() if not v['file_attachment']}
        logger.debug(_workflow_params)
        name_descr = f"Name of folder where images are stored, as provided\
            with {constants.IMAGE_EXPORT_SCRIPT}"
        dur_descr = "Maximum time the script should run for. \
            Max is 8 hours. Notation is hh:mm:ss"
        email_descr = "Provide an e-mail if you want a mail \
            when your job is done or cancelled."
        input_list = [
            omscripts.String(constants.transfer.FOLDER, grouping="01",
                             description=name_descr,
                             values=_datafiles),
            omscripts.Bool("Slurm Job Parameters",
                           grouping="02", default=True),
            omscripts.String("Duration", grouping="02.2",
                             description=dur_descr,
                             default=_DEFAULT_TIME),
            omscripts.String(constants.workflow.EMAIL, grouping="02.3",
                             description=email_descr,
                             default=_DEFAULT_MAIL)
        ]

        for wf, group, versions, wfparams in [
            ["CellPose",
             "03",
             _versions,
             _workflow_params],
        ]:
            wf_ = omscripts.Bool(wf, grouping=group, default=True)
            input_list.append(wf_)
            version_descr = f"Version of the Singularity Image of {wf}"
            wf_v = omscripts.String(f"{wf}_Version", grouping=f"{group}.0",
                                    description=version_descr,
                                    values=versions)
            input_list.append(wf_v)
            for i, (k, param) in enumerate(wfparams.items()):
                p = slurmClient.convert_param_type_to_omtype(
                    param["type"],
                    param["default"],
                    param["name"],
                    description=param["description"],
                    default=param["default"],
                    grouping=f"03.{i+1}",
                    optional=param['optional']
                )
                input_list.append(p)
        inputs = {
            p._name: p for p in input_list
        }
        params.inputs = inputs
        params.namespaces = [omero.constants.namespaces.NSDYNAMIC]
        client = omscripts.client(params)

        # Unpack script input values
        cellpose_version = unwrap(client.getInput("CellPose_Version"))
        zipfile = unwrap(client.getInput(constants.transfer.FOLDER))
        email = unwrap(client.getInput(constants.workflow.EMAIL))
        if email == _DEFAULT_MAIL:
            email = None
        # Connect to Omero
        conn = BlitzGateway(client_obj=client)
        user = conn.getUserId()
        group = conn.getGroupFromContext().id
        # Start tracking the workflow on a unique ID
        wf_id = slurmClient.workflowTracker.initiate_workflow(
            params.name,
            "\n".join([params.description, params.version]),
            user,
            group
        )
        time = unwrap(client.getInput("Duration"))
        kwargs = {}
        for i, k in enumerate(_workflow_params):
            kwargs[k] = unwrap(client.getInput(k))  # kwarg dict
        logger.debug(kwargs)

        try:
            # 3. Call SLURM (segmentation)
            # Note: Moved unzipping data to transfer script, removed from here
            # Quick git pull on Slurm for latest version of job scripts
            try:
                update_result = slurmClient.update_slurm_scripts()
                logger.debug(update_result.__dict__)
            except Exception as e:
                logger.warning(f"Error updating SLURM scripts:{e}")
            cp_result, slurm_job_id, wf_id, task_id = slurmClient.run_workflow(
                workflow_name='cellpose',
                workflow_version=cellpose_version,
                input_data=zipfile,
                email=email,
                time=time,
                wf_id=wf_id,
                **kwargs
            )
            if not cp_result.ok:
                logger.warning(
                    f"Error running CellPose job: {cp_result.stderr}")
                slurmClient.workflowTracker.fail_workflow(
                    wf_id, "CellPose job submission failed")
                client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(
                    f"Failed to submit job: {cp_result.stderr}"))
            else:
                print_result = f"Submitted to Slurm as batch job {slurm_job_id}."
                # 4. Poll SLURM results
                try:
                    tup = slurmClient.check_job_status(
                        [slurm_job_id])
                    progress = slurmClient.get_active_job_progress(
                        slurm_job_id)
                    (job_status_dict, poll_result) = tup
                    logger.debug(f"{poll_result.stdout},{job_status_dict}")
                    if not poll_result.ok:
                        logger.warning("Error checking job status:",
                                       poll_result.stderr)
                    else:
                        print_result += f"\n{job_status_dict}"
                    job_state = job_status_dict[slurm_job_id]
                    slurmClient.workflowTracker.update_task_status(
                        task_id, job_state)
                    slurmClient.workflowTracker.update_task_progress(
                        task_id, progress)
                except Exception as e:
                    print_result += f" ERROR WITH JOB: {e!r}"
                    logger.warning(print_result)
                    slurmClient.workflowTracker.fail_workflow(
                        wf_id, "Error checking job status")
                    client.setOutput(constants.results.MESSAGE_OUTPUT,
                                     rstring(print_result))

            # 7. Script output
            logger.info(print_result)
            if not 'ERROR' in print_result:
                client.setOutput(constants.results.MESSAGE_OUTPUT,
                                 rstring(print_result))
                slurmClient.workflowTracker.complete_workflow(wf_id)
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
