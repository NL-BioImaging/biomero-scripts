#!/usr/bin/env python
# -*- coding: utf-8 -*-
#
# Original work Copyright (C) 2014 University of Dundee
#                                   & Open Microscopy Environment.
#                    All Rights Reserved.
# Modified work Copyright 2022 Torec Luik, Amsterdam UMC
# Licensed under the GNU General Public License version 2; see LICENSE.
#
# Example OMERO.script to instantiate a 'empty' Slurm connection.

"""
BIOMERO SLURM Environment Initialization Script (Admin Only)

This administrative script sets up the complete SLURM environment for BIOMERO
workflow execution including directory structure, job scripts, converters,
and container images.

**ADMIN ONLY**: This script requires OMERO administrator privileges.

This is typically run once during initial BIOMERO-SLURM setup to prepare
the cluster environment for workflow execution.

Authors: Torec Luik, OMERO Team
Institution: Amsterdam UMC, University of Dundee
License: GNU GPL version 2 (see LICENSE)
"""

import omero
import omero.gateway
from omero import scripts
from omero.rtypes import rstring, unwrap
from omero.gateway import BlitzGateway
from biomero import SlurmClient, constants
import logging
import json
from pathlib import Path
from uuid import UUID, uuid4
from eventsourcing.application import AggregateNotFoundError
from omero.sys import ParametersI
from biomero import WorkflowTracker
from biomero.database import EngineManager, WorkflowProgressView
from biomero.detached import detached_mode_enabled
from biomero.maintenance import queue_metadata_refresh
from biomero.metadata_views import (
    MetadataAnnotation, NAMESPACE, plan_metadata_refresh)
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from queue import Queue, Empty
from time import monotonic
from typing import List, Optional, Tuple
from sqlalchemy import or_
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)
VERSION = "2.9.0"


def mark_cluster_check_stale(reason: str, configfile: str = '') -> None:
    """Mark the stored cluster check stale after a change event.

    The next status read then starts one new check instead of waiting for
    the interval (``[SLURM] cluster_check_interval``). Best effort: it never
    raises, and does nothing when core has no cluster check or no tracking
    database is configured.

    Args:
        reason (str): What changed, for the log.
        configfile (str): Optional path of an extra configuration file.
    """
    try:
        from biomero.database import (
            EngineHolder, EngineManager, mark_cluster_snapshot_stale)
        url = os.getenv(constants.slurm_env.SQLALCHEMY_URL)
        if not url:
            url = SlurmClient.load_config(configfile).get(
                "ANALYTICS", "sqlalchemy_url", fallback=None)
        if not url:
            return
        holder = EngineHolder()
        EngineManager.acquire(holder, sqlalchemy_url=url)
        try:
            mark_cluster_snapshot_stale(EngineManager.get_session())
        finally:
            EngineManager.release(holder)
        logger.info(f"Marked the stored cluster check stale: {reason}")
    except ImportError:
        logger.debug("Core has no cluster check; nothing to mark stale")
    except Exception as error:
        logger.warning(f"Could not mark the cluster check stale "
                       f"({reason}): {error!r}")


# Ping interval of the OMERO session keepalive; stays well below OMERO's
# default 10-minute session timeout.
SCRIPT_CLIENT_KEEPALIVE_SECONDS = 60
FORCE_VIEW_REBUILD_INPUT = "Rebuild Views Even With Unfinished Workflows"
# Unfinished workflows listed in Message; the log lists all of them.
UNFINISHED_WORKFLOWS_IN_MESSAGE = 10


def enable_script_client_keepalive(
    client: omero.client,
    seconds: int = SCRIPT_CLIENT_KEEPALIVE_SECONDS,
) -> None:
    """Keep the OMERO script session alive during long steps.

    OMERO pings the session from a background thread, so the session also
    survives a single step that runs longer than the session timeout, such as
    rebuilding the analytics views on a long history.

    Args:
        client (omero.client): The script client that owns the session.
        seconds (int): Interval between keepalive pings.
    """
    client.enableKeepAlive(seconds)
    logger.info(f"Enabled OMERO script-client keepalive every {seconds} seconds")


@dataclass(frozen=True)
class MetadataRefreshRequest:
    """Validated metadata refresh inputs, read before Init's long steps.

    Attributes:
        view_version (str): Metadata view version to apply.
        dry_run (bool): Preview the changes without writing them.
        workers (int): Number of parallel metadata workers.
        backup_directory (Optional[str]): Absolute worker directory for
            backups, or None for an automatically created one.
        backup_enabled (bool): Save the original metadata before applying.
        workflow_ids (Optional[List[str]]): Workflows to refresh, or None
            for all workflows.
    """
    view_version: str
    dry_run: bool
    workers: int
    backup_directory: Optional[str]
    backup_enabled: bool
    workflow_ids: Optional[List[str]] = None


def format_metadata_summary(report):
    """Summarize result/workflow pairs; detailed plans stay in the worker log."""
    if report.get('queued'):
        return (f"Metadata refresh ({report['view_version']}, apply) queued.\n"
                f"Maintenance request: {report['request_id']}\n"
                "Runs in the background; you can close this browser tab.\n"
                "Status: Slurm Check Setup (uncheck Check Slurm for maintenance only).\n"
                "Detailed progress: biomeroworker biomero.log, using this request ID.")
    counts = report['counts']
    if report['dry_run']:
        planned = [item for item in report['results'] if item['status'] == 'planned']
        changed = sum(item.get('changed', any(a['action'] != 'unchanged'
                      for a in item.get('plan', {}).get('annotations', []))) for item in planned)
        outcomes = f'Would update: {changed}; Unchanged: {len(planned) - changed}'
        mode = 'dry run'
        note = 'No OMERO metadata was changed.'
    else:
        outcomes = f"Updated: {counts.get('updated', 0)}; Unchanged: {counts.get('unchanged', 0)}"
        mode = 'apply'
        directory = report.get('backup_directory')
        note = (f'Backup run directory: {directory}' if directory else
                'Backups were not requested.' if report.get('backup_enabled') is False else
                'See the backup directory for per-target backups and report.json.')
    return (f"Metadata refresh ({report['view_version']}, {mode}): "
            f"{report['discovered']} result/workflow pairs.\n"
            f"{outcomes}; Skipped: {counts.get('skipped', 0)}; Failed: {counts.get('failed', 0)}.\n"
            f"{note}\nProgress and skip/failure details: activity log (i button).")


def format_image_submission(array_job_id, status):
    """Format the scheduler-native image initialization summary."""
    counts = status.get("counts", {})
    if array_job_id is None:
        first_line = "Image pull array ID: none (all images already valid)"
    else:
        first_line = f"Image pull array ID: {array_job_id}"
    return (
        f"{first_line}\n"
        f"Image status — READY: {counts.get('READY', 0)}, "
        f"RUNNING: {counts.get('RUNNING', 0)}, "
        f"FAILED: {counts.get('FAILED', 0)}"
    )


def metadata_pairs(values):
    """Represent list-valued fields using repeated key/value pairs."""
    return [[str(key), str(item)] for key, value in values.items()
            for item in (value if isinstance(value, list) else [value])]


def _read_values(pairs):
    values = {}
    for key, value in pairs:
        if key in values:
            # Input_Data is historically list-valued, unlike identity fields.
            if key != 'Input_Data':
                raise ValueError(f'Duplicate non-list metadata key: {key}')
            if not isinstance(values[key], list):
                values[key] = [values[key]]
            values[key].append(value)
        else:
            values[key] = value
    return values


def refresh_workflow_metadata(conn, tracker, object_type, object_id, workflow_id,
                              *, view_version='v0', dry_run=True, backup_path=None,
                              backup_enabled=True, refresh_storage=False):
    """Refresh existing maps in place; unlink obsolete internal-task maps.

    Default is a dry run. Applying normally saves a new backup file; disabling
    backups is explicit. Applying always requires administrator
    access so cross-group shared links can be checked. No CSV, canonical/shallow
    annotation, image data or event is modified. Shared annotations are refused.
    Writes are not one transaction: errors propagate and the backup remains.
    Quiesce metadata writers for the target during an administrative refresh.
    Explicit refresh_storage asks core to advance only the import-task snapshot
    when new storage evidence has been backfilled. Normal refresh stays pinned.
    """
    if object_type not in ('Image', 'Plate'):
        raise ValueError('Only Image and Plate result targets are supported')
    if not conn.isAdmin():
        raise ValueError('Metadata refresh requires an administrator')
    original_group = conn.SERVICE_OPTS.getOmeroGroup()
    conn.SERVICE_OPTS.setOmeroGroup('-1')
    try:
        target = conn.getObject(object_type, int(object_id))
        if target is None:
            raise ValueError('Result target not found')
        records = []
        rows = []
        for ann in target.listAnnotations():
            ns = ann.getNs() or ''
            if not (ns == NAMESPACE or ns.startswith(NAMESPACE + '/task/')):
                continue
            pairs = ann.getValue()
            workflow_pair = [constants.metadata_keys.WORKFLOW_ID,
                             str(workflow_id)]
            if workflow_pair not in [list(p) for p in pairs]:
                continue
            values = _read_values(pairs)
            rows.append(MetadataAnnotation(ns, values))
            records.append({'annotation_id': ann.getId(), 'namespace': ns,
                            'pairs': [list(p) for p in pairs]})
        repair_options = {'refresh_storage': True} if refresh_storage else {}
        plan = plan_metadata_refresh(tracker, workflow_id, rows,
                                     view_version=view_version,
                                     target_key=f'{object_type}:{object_id}',
                                     **repair_options)
        actions = []
        for record, change in zip(records, plan):
            pairs = metadata_pairs(change.after.values) if change.after else None
            action = ('unlink' if pairs is None else
                      'unchanged' if pairs == record['pairs'] else 'update')
            actions.append({**record, 'action': action, 'new_pairs': pairs})
        summary = {'object_type': object_type, 'object_id': int(object_id),
                   'workflow_id': str(workflow_id), 'view_version': view_version,
                   'dry_run': dry_run,
                   'annotations': [{'id': a['annotation_id'], 'namespace': a['namespace'],
                                    'action': a['action'],
                                    'before': len(a['pairs']),
                                    'after': len(a['new_pairs'] or []),
                                    'before_pairs': a['pairs'],
                                    'after_pairs': a['new_pairs'] or []}
                                   for a in actions]}
        if refresh_storage:
            summary['refresh_storage'] = True
        if dry_run:
            return summary
        if all(action['action'] == 'unchanged' for action in actions):
            return summary
        if backup_enabled and not backup_path:
            raise ValueError('An unused backup_path is required to apply')
        # Preflight all changes before writing any map. Across-group admin
        # visibility prevents accidentally modifying another target's view.
        links = {}
        for action in actions:
            if action['action'] == 'unchanged':
                continue
            aid = action['annotation_id']
            linked = []
            for kind in ('Project', 'Dataset', 'Image', 'Screen', 'Plate',
                         'Well', 'PlateAcquisition', 'Annotation'):
                linked.extend((kind, link) for link in conn.getAnnotationLinks(
                    kind, ann_ids=[aid]))
            if (len(linked) != 1 or linked[0][0] != object_type or
                    linked[0][1].getParent().getId() != int(object_id)):
                raise ValueError(f'Shared or unexpected annotation links: {aid}')
            links[aid] = linked[0][1].getId()
            current = conn.getObject('MapAnnotation', aid)
            if ([list(p) for p in current.getValue()] != action['pairs'] or
                    current.getNs() != action['namespace']):
                raise ValueError(f'Annotation changed during planning: {aid}')
        if backup_enabled:
            with Path(backup_path).open('x', encoding='utf-8') as stream:
                json.dump({**summary, 'actions': actions}, stream, indent=2)
            logger.info('Metadata backup saved: %s', backup_path)
        conn.SERVICE_OPTS.setOmeroGroup(str(target.getDetails().group.id.val))
        # Update retained maps before removing links. No global annotation delete.
        try:
            for action in actions:
                if action['action'] != 'update':
                    continue
                ann = conn.getObject('MapAnnotation', action['annotation_id'])
                if [list(p) for p in ann.getValue()] != action['pairs']:
                    raise ValueError('Annotation changed after preflight')
                ann.setValue(action['new_pairs'])
                ann.save()
            unlink_ids = [links[a['annotation_id']] for a in actions
                          if a['action'] == 'unlink']
            if unlink_ids:
                from omero.cmd import Delete2
                from omero.cmd.graphs import ChildOption
                request = Delete2(
                    targetObjects={object_type + 'AnnotationLink': unlink_ids},
                    childOptions=[ChildOption(excludeType=['MapAnnotation'])])
                handle = conn.c.sf.submit(request, conn.SERVICE_OPTS)
                try:
                    conn._waitOnCmd(handle)
                finally:
                    handle.close()
        except Exception as error:
            # Never classify a failure after writing starts as a safe skip.
            raise RuntimeError('Metadata write failed; target may be partially updated') from error
        return summary
    finally:
        conn.SERVICE_OPTS.setOmeroGroup(original_group)

def discover_metadata_targets(conn):
    """Discover existing workflow views on Images and Plates across groups."""
    if not conn.isAdmin():
        raise ValueError('Metadata refresh requires an administrator')
    original_group = conn.SERVICE_OPTS.getOmeroGroup()
    targets = set()
    conn.SERVICE_OPTS.setOmeroGroup('-1')
    try:
        for kind in ('Image', 'Plate'):
            offset = 0
            while True:
                page = list(conn.getAnnotationLinks(
                    kind, ns=NAMESPACE, params=ParametersI().page(offset, 500)))
                for link in page:
                    for key, value in link.getAnnotation().getValue():
                        if key == constants.metadata_keys.WORKFLOW_ID and value:
                            targets.add((kind, link.getParent().getId(), value))
                if len(page) < 500:
                    break
                offset += len(page)
    finally:
        conn.SERVICE_OPTS.setOmeroGroup(original_group)
    return sorted(targets)


def metadata_refresh_log_diff(kind, ident, workflow_id, plan):
    """Log changed fields only; never dump entire metadata maps as JSON."""
    def fields(pairs):
        result = {}
        for key, value in pairs:
            result.setdefault(key, []).append(value)
        return result

    def display(values):
        text = '; '.join(str(value) for value in values)
        return text if len(text) <= 200 else text[:200] + f' ... ({len(text)} characters)'

    for annotation in plan['annotations']:
        if annotation['action'] == 'unchanged':
            continue
        logger.info('Dry-run diff: %s %s, workflow %s, %s (%s)',
                    kind, ident, workflow_id, annotation['namespace'], annotation['action'])
        if annotation['action'] == 'unlink':
            logger.info('  %s %s | unlink annotation (%s fields); original annotation is retained',
                        kind, ident, len(annotation.get('before_pairs', [])))
            continue
        before = fields(annotation.get('before_pairs', []))
        after = fields(annotation.get('after_pairs', []))
        for key in sorted(before.keys() | after.keys()):
            if before.get(key) == after.get(key):
                continue
            if key not in before:
                logger.info('  %s %s | + %s: %s', kind, ident, key, display(after[key]))
            elif key not in after:
                logger.info('  %s %s | - %s: %s', kind, ident, key, display(before[key]))
            else:
                logger.info('  %s %s | ~ %s: %s -> %s', kind, ident, key,
                            display(before[key]), display(after[key]))


def metadata_refresh_target(conn, tracker, kind, ident, workflow_id, *, view_version,
                            dry_run, backup_path, backup_enabled, detailed):
    """Plan once, preflight and apply once, then discard full bulk metadata."""
    item = {'object_type': kind, 'object_id': ident, 'workflow_id': workflow_id}
    try:
        plan = refresh_workflow_metadata(
            conn, tracker, kind, ident, workflow_id, view_version=view_version,
            dry_run=dry_run, backup_path=backup_path, backup_enabled=backup_enabled)
    except AggregateNotFoundError:
        item.update(status='skipped', reason='missing event-store history')
    except ValueError as error:
        item.update(status='skipped', reason=str(error))
    except Exception as error:
        logger.exception('Metadata refresh failed: %s %s, workflow %s', kind, ident, workflow_id)
        item.update(status='failed', reason=str(error) or type(error).__name__,
                    possibly_partial=not dry_run)
    else:
        changed = any(a['action'] != 'unchanged' for a in plan['annotations'])
        if dry_run:
            item.update(status='planned', changed=changed)
            if detailed:
                metadata_refresh_log_diff(kind, ident, workflow_id, plan)
                item['plan'] = plan
        else:
            item.update(status='updated' if changed else 'unchanged')
        if backup_path and changed and not dry_run:
            item['backup'] = str(backup_path)
    if item['status'] == 'skipped':
        logger.info('Metadata refresh skipped: %s %s, workflow %s: %s',
                    kind, ident, workflow_id, item['reason'])
    return item


@contextmanager
def metadata_refresh_worker(conn, tracker, session_id):
    """Own a gateway and history reader in one lane; never kill the parent session."""
    gateway = conn.clone()
    try:
        if not gateway.connect(sUuid=session_id):
            raise RuntimeError('Metadata worker could not join the script session')
        gateway.c.enableKeepAlive(SCRIPT_CLIENT_KEEPALIVE_SECONDS)
        env = dict(tracker.env)
        # Maintenance only reads existing events; workers must not create tables.
        env['CREATE_TABLE'] = env['WORKFLOWTRACKER_CREATE_TABLE'] = 'no'
        with WorkflowTracker(env=env) as reader:
            try:
                yield gateway, reader
            finally:
                # The SQLAlchemy factory's close() does not dispose its datastore.
                # Remove this thread's scoped session, or dispose its own engine.
                datastore = getattr(reader.factory, 'datastore', None)
                if datastore is not None:
                    if getattr(datastore, 'scoped_session', None) is not None:
                        datastore.scoped_session.remove()
                    elif getattr(datastore, 'engine', None) is not None:
                        datastore.engine.dispose()
    finally:
        gateway.close(hard=False)


def metadata_refresh_lane(chunk, factory, queue, directory, options):
    """Reuse lane-local resources and report every target, including setup failures."""
    completed = 0
    try:
        with factory() as (conn, tracker):
            for index, (kind, ident, workflow_id) in chunk:
                backup = directory / f'{index:06d}-{kind}-{ident}.json' if directory else None
                item = metadata_refresh_target(
                    conn, tracker, kind, ident, workflow_id, backup_path=backup, **options)
                queue.put((index, item))
                completed += 1
    except Exception as error:
        logger.exception('Metadata refresh worker stopped')
        for index, (kind, ident, workflow_id) in chunk[completed:]:
            queue.put((index, {'object_type': kind, 'object_id': ident,
                              'workflow_id': workflow_id, 'status': 'failed',
                              'reason': str(error) or type(error).__name__,
                              'possibly_partial': False}))


def metadata_refresh_outcomes(conn, tracker, targets, directory, options,
                              workers, worker_factory):
    """Keep outstanding jobs bounded to lanes, not one future per OMERO result."""
    if workers == 1:
        for index, (kind, ident, workflow_id) in enumerate(targets):
            backup = directory / f'{index:06d}-{kind}-{ident}.json' if directory else None
            yield index, metadata_refresh_target(
                conn, tracker, kind, ident, workflow_id, backup_path=backup, **options)
        return
    # Serialize multiple workflow views attached to the same object in one lane.
    chunks = [[] for _ in range(workers)]
    object_lanes = {}
    for index, target in enumerate(targets):
        key = target[:2]
        lane = object_lanes.setdefault(key, len(object_lanes) % workers)
        chunks[lane].append((index, target))
    queue = Queue(maxsize=workers * 2)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(metadata_refresh_lane, chunk, worker_factory,
                                   queue, directory, options) for chunk in chunks if chunk]
        for _ in targets:
            while True:
                try:
                    item = queue.get(timeout=1)
                    break
                except Empty:
                    if all(future.done() for future in futures):
                        raise RuntimeError('Metadata workers stopped without reporting every target')
            yield item


def refresh_all_metadata(conn, tracker, *, view_version='v0', dry_run=True,
                         backup_directory=None, workflow_ids=None, backup_enabled=False,
                         workers=1, worker_factory=None, progress_callback=None):
    """Refresh discoverable views, reporting unavailable histories separately."""
    if not conn.isAdmin():
        raise ValueError('Metadata refresh requires an administrator')
    if view_version != 'v0':
        raise ValueError('View_Version must be v0')
    if type(workers) is not int or not 1 <= workers <= 8:
        raise ValueError('Metadata workers must be an integer between 1 and 8')
    if workers > 1 and worker_factory is None:
        raise ValueError('Parallel metadata workers require an isolated worker_factory')
    selected_workflows = {str(UUID(str(value).strip()))
                          for value in (workflow_ids or [])}
    targets = discover_metadata_targets(conn)
    if selected_workflows:
        targets = [target for target in targets if target[2] in selected_workflows]
    directory = None
    if not dry_run and backup_enabled:
        if backup_directory:
            directory = Path(backup_directory)
            if not directory.is_absolute():
                raise ValueError('Metadata Backup Directory must be an absolute worker path')
        else:
            root = Path('/data/biomero-metadata-backups')
            root.mkdir(mode=0o700, parents=True, exist_ok=True)
            directory = root / f'refresh-{uuid4()}'
        # Exclusive directory creation protects previous backups and reports.
        directory.mkdir(mode=0o700, parents=True, exist_ok=False)
        logger.info('Metadata backups and report will be stored in: %s', directory)
    elif not dry_run:
        logger.info('Metadata backups not requested. No on-disk backups will be created.')
    detailed = dry_run and (0 < len(selected_workflows) <= 3 or len(targets) <= 3)
    report = {'view_version': view_version, 'dry_run': dry_run,
              'backup_enabled': backup_enabled,
              'backup_directory': str(directory) if directory else None,
              'discovered': len(targets), 'results': [],
              'counts': dict(planned=0, updated=0, unchanged=0, skipped=0, failed=0)}
    options = dict(view_version=view_version, dry_run=dry_run,
                   backup_enabled=backup_enabled, detailed=detailed)
    results = {}
    would_update = 0
    logger.info('Metadata refresh started: %s result/workflow pairs; workers=%s; mode=%s; field diffs=%s',
                len(targets), workers, 'dry run' if dry_run else 'apply', detailed)
    for index, item in metadata_refresh_outcomes(
            conn, tracker, targets, directory, options, workers, worker_factory):
        results[index] = item
        report['counts'][item['status']] += 1
        if item['status'] == 'planned' and item['changed']:
            would_update += 1
        if len(results) % 25 == 0 or len(results) == len(targets):
            if progress_callback:
                progress_callback({'discovered': len(targets), 'processed': len(results),
                                   'counts': dict(report['counts'])})
            if dry_run:
                logger.info('Metadata refresh progress: %s/%s; would update=%s, unchanged=%s, skipped=%s, failed=%s',
                            len(results), len(targets), would_update,
                            report['counts']['planned'] - would_update,
                            report['counts']['skipped'], report['counts']['failed'])
            else:
                logger.info('Metadata refresh progress: %s/%s; updated=%s, unchanged=%s, skipped=%s, failed=%s',
                            len(results), len(targets), report['counts']['updated'], report['counts']['unchanged'],
                            report['counts']['skipped'], report['counts']['failed'])
    report['results'] = [results[index] for index in sorted(results)]
    if directory:
        with (directory / 'report.json').open('x', encoding='utf-8') as stream:
            json.dump(report, stream, indent=2)
    return report


def read_metadata_refresh_request(client: omero.client,
                                  conn: BlitzGateway) -> Optional[MetadataRefreshRequest]:
    """Read and validate the optional metadata refresh inputs.

    Init reads these before its long steps: a script input read after them
    can fail on a session that a long step let expire.

    Args:
        client (omero.client): The script client holding the inputs.
        conn (BlitzGateway): Connection used for the administrator check.

    Returns:
        Optional[MetadataRefreshRequest]: The validated request, or None when
        no metadata refresh was requested.

    Raises:
        ValueError: If the user is not an administrator or an input is invalid.
    """
    if not unwrap(client.getInput('Refresh OMERO Metadata')):
        logger.debug('Metadata refresh not requested')
        return None
    if not conn.isAdmin():
        raise ValueError('Metadata refresh requires an administrator')
    dry_run = unwrap(client.getInput('Metadata Dry Run'))
    if dry_run is None:
        dry_run = True
    version = unwrap(client.getInput('Metadata View Version')) or 'v0'
    if version != 'v0':
        raise ValueError('View_Version must be v0')
    workers = unwrap(client.getInput('Metadata Workers'))
    if workers is None:
        workers = 4
    if type(workers) is not int or not 1 <= workers <= 8:
        raise ValueError('Metadata workers must be an integer between 1 and 8')
    backup = unwrap(client.getInput('Metadata Backup Directory'))
    backup_enabled = unwrap(client.getInput('Save Metadata Backups'))
    if backup_enabled is None:
        backup_enabled = False
    workflow_ids = None
    if unwrap(client.getInput('Filter Metadata by Workflow UUIDs')):
        selected_workflows = unwrap(client.getInput('Metadata Workflow UUIDs'))
        if not selected_workflows:
            raise ValueError('Select at least one workflow UUID when filtering metadata')
        workflow_ids = [str(UUID(value.strip())) for value in selected_workflows]
        logger.info('Metadata refresh scope: selected workflow UUIDs %s', workflow_ids)
    else:
        logger.info('Metadata refresh scope: all workflows; UUID dropdown values are ignored')
    if backup_enabled and backup and not Path(backup).is_absolute():
        raise ValueError('Metadata Backup Directory must be an absolute worker path')
    return MetadataRefreshRequest(view_version=version, dry_run=dry_run, workers=workers,
                                  backup_directory=backup, backup_enabled=backup_enabled,
                                  workflow_ids=workflow_ids)


def refresh_metadata_from_init(client: omero.client, conn: BlitzGateway,
                               request: Optional[MetadataRefreshRequest]) -> Optional[dict]:
    """Run the optional metadata-only maintenance; no Slurm connection is required.

    Args:
        client (omero.client): The script client; parallel workers join its session.
        conn (BlitzGateway): Administrator connection used for the refresh.
        request (Optional[MetadataRefreshRequest]): The validated inputs from
            read_metadata_refresh_request, or None to skip the refresh.

    Returns:
        Optional[dict]: The refresh report, a queued-request summary in
        detached mode, or None when no refresh was requested.
    """
    if request is None:
        return None
    # Keyword arguments shared by the queued and the in-script refresh.
    selection = {"backup_enabled": request.backup_enabled}
    if request.workflow_ids is not None:
        selection["workflow_ids"] = request.workflow_ids
    with WorkflowTracker() as tracker:
        if detached_mode_enabled() and not request.dry_run:
            options = dict(selection, view_version=request.view_version, dry_run=False,
                           backup_directory=request.backup_directory, workers=request.workers)
            request_id = queue_metadata_refresh(
                tracker, conn.getUserId(), conn.getGroupFromContext().getId(), options)
            logger.info('Metadata refresh queued for the processor: request %s; version=%s, workers=%s, backups=%s',
                        request_id, request.view_version, request.workers, request.backup_enabled)
            return {'queued': True, 'request_id': str(request_id), 'view_version': request.view_version}
        if request.workers > 1:
            selection.update(workers=request.workers, worker_factory=partial(
                metadata_refresh_worker, conn, tracker, client.getSessionId()))
        return refresh_all_metadata(conn, tracker, view_version=request.view_version,
                                    dry_run=request.dry_run, backup_directory=request.backup_directory,
                                    **selection)


def format_duration(seconds: float) -> str:
    """Format a duration as whole minutes and seconds, such as '34 min 2 s'.

    Args:
        seconds (float): The duration in seconds.

    Returns:
        str: The duration in minutes and seconds.
    """
    minutes, remaining_seconds = divmod(round(seconds), 60)
    return f"{minutes} min {remaining_seconds} s"


def initialize_analytics_views(slurm_client: SlurmClient, reset_view_tables: bool) -> str:
    """Start the analytics views, rebuilding them when asked, and report it.

    A rebuild drops the view tables and replays the whole event history, which
    can take longer than the OMERO session timeout on a long history. Without
    a rebuild, the views keep their content and catch up at the next workflow
    event.

    Args:
        slurm_client (SlurmClient): The connected Slurm client.
        reset_view_tables (bool): Drop and rebuild the views.

    Returns:
        str: One line for the script's Message.
    """
    if not reset_view_tables:
        logger.info("Keeping the analytics views; they catch up at the next workflow event")
        slurm_client.initialize_analytics_system(reset_tables=False)
        return "Analytics views kept; they catch up at the next workflow event."
    logger.info("Rebuilding the analytics views from the event history; "
                "this can take a long time on a long history")
    started = monotonic()
    slurm_client.initialize_analytics_system(reset_tables=True)
    duration = format_duration(monotonic() - started)
    logger.info(f"Analytics views rebuilt in {duration}")
    return f"Analytics views rebuilt in {duration}."


def find_unfinished_workflows(session: Session) -> list:
    """Find the workflows that have not reached a final state.

    Args:
        session (Session): SQLAlchemy session on the analytics database.

    Returns:
        list: Rows with workflow_id, name, status and user, oldest first.
    """
    # A workflow without a status yet is still starting.
    unfinished = or_(WorkflowProgressView.status.is_(None),
                     WorkflowProgressView.status.notin_(constants.workflow_status.FINAL))
    return session.query(
        WorkflowProgressView.workflow_id, WorkflowProgressView.name,
        WorkflowProgressView.status, WorkflowProgressView.user,
    ).filter(unfinished).order_by(WorkflowProgressView.start_time).all()


def format_unfinished_workflows(workflows: list, limit: Optional[int] = None) -> str:
    """List unfinished workflows, one per line.

    Args:
        workflows (list): Rows from find_unfinished_workflows.
        limit (Optional[int]): Most workflows to list; None lists all.

    Returns:
        str: One line per workflow, and a count of the ones left out.
    """
    shown = workflows if limit is None else workflows[:limit]
    lines = [f"- {workflow.workflow_id} ({workflow.name}, {workflow.status or 'starting'}, user {workflow.user})"
             for workflow in shown]
    if len(workflows) > len(shown):
        lines.append(f"- and {len(workflows) - len(shown)} more; see the activity log")
    return "\n".join(lines)


def choose_view_reset(slurm_client: SlurmClient, reset_requested: bool,
                      force_rebuild: bool) -> Tuple[bool, str]:
    """Decide whether Init may drop and rebuild the analytics views.

    Running workflows write to the views that a rebuild drops, so Init skips
    the rebuild while any workflow is unfinished, unless the admin forces it.

    Args:
        slurm_client (SlurmClient): The connected Slurm client.
        reset_requested (bool): The admin asked for a rebuild.
        force_rebuild (bool): Rebuild even when workflows are unfinished.

    Returns:
        Tuple[bool, str]: Whether to drop and rebuild the views, and a note
        for Message (empty when there is nothing to report).
    """
    if not reset_requested:
        logger.debug("Analytics view rebuild not requested")
        return False, ""
    if not slurm_client.track_workflows:
        logger.debug("Workflow tracking is off; no unfinished workflows to check")
        return True, ""
    with EngineManager.get_session() as session:
        unfinished = find_unfinished_workflows(session)
    if not unfinished:
        logger.info("No unfinished workflows; rebuilding the analytics views")
        return True, ""
    count = len(unfinished)
    if force_rebuild:
        logger.warning(f"Rebuilding the analytics views although {count} workflows are unfinished, "
                       f"because '{FORCE_VIEW_REBUILD_INPUT}' is ticked:\n"
                       f"{format_unfinished_workflows(unfinished)}")
        return True, f"\nRebuilt although {count} workflows were unfinished (forced)."
    logger.warning(f"Skipping the analytics view rebuild: {count} workflows are unfinished:\n"
                   f"{format_unfinished_workflows(unfinished)}")
    return False, (f"\nAnalytics view rebuild skipped: {count} workflows are unfinished. "
                   "A workflow whose process stopped, or a view left by an interrupted rebuild, "
                   "can show as unfinished: check the list, and if none of them still runs, "
                   f"tick '{FORCE_VIEW_REBUILD_INPUT}'. Otherwise rerun Slurm Init when they have finished.\n"
                   f"{format_unfinished_workflows(unfinished, UNFINISHED_WORKFLOWS_IN_MESSAGE)}")


def get_metadata_workflow_choices():
    """Populate the native script selector from existing workflow metadata."""
    client = None
    try:
        client = omero.client()
        client.createSession()
        conn = BlitzGateway(client_obj=client)
        # Discovery checks administrator access before querying across groups.
        workflow_ids = set()
        for _, _, value in discover_metadata_targets(conn):
            try:
                workflow_ids.add(str(UUID(str(value).strip())))
            except ValueError:
                continue
        return [rstring(value) for value in sorted(workflow_ids)]
    except Exception:
        logger.warning('Could not load metadata workflow UUID choices', exc_info=True)
        return []
    finally:
        if client is not None:
            client.closeSession()


def runScript():
    """Main entry point for SLURM environment initialization script.
    
    Sets up the complete SLURM environment for BIOMERO workflow execution
    including directory structure, job scripts, converters, and container
    images. This is typically run once during initial setup.
    """

    extra_config_name = "Extra Config file (optional!)"
    init_slurm_name = "Init Slurm"
    rebuild_analytics_name = "Rebuild Analytics Views (skip if only adding new workflows!)"
    rebuild_days_ago_name = "Rebuild From Days Ago"
    rebuild_from_date_name = "Rebuild From Date"
    client = scripts.client(
        'Slurm Init (Admin Only)',
        '''Will initiate the Slurm environment for workflow execution.

        **ADMIN ONLY**: Requires OMERO administrator privileges.

        You can provide a config file location, 
        and/or it will look for default locations:
        /etc/slurm-config.ini
        ~/slurm-config.ini
        ''',
        scripts.Bool(init_slurm_name, grouping="01", default=True),
        scripts.String(extra_config_name, optional=True, grouping="01.1",
                       description="The path to your configuration file on the server. Optional."),
        scripts.Bool(rebuild_analytics_name, grouping="01.2", default=True,
                     description="Drop and rebuild analytics view tables from scratch. "
                                 "Required after BIOMERO upgrades or schema changes. "
                                 "Only safe to uncheck when solely adding new workflow containers "
                                 "to an existing installation with no BIOMERO version change."),
        scripts.Bool(FORCE_VIEW_REBUILD_INPUT, grouping="01.2.1", default=False,
                     description="Rebuild the analytics views even when workflows are unfinished. "
                                 "Without this, Init skips the rebuild while workflows run and "
                                 "lists them; everything else still runs."),
        scripts.Int(rebuild_days_ago_name, optional=True, grouping="01.3",
                    description="Advanced opt-in: limit analytics view rebuild to the last N days of events. "
                                "Only use this if your event history is very large and full rebuilds are too slow. "
                                "Warning: jobs older than this cutoff will not appear in analytics views. "
                                "Leave empty to use whatever is configured in slurm-config.ini or env vars (or full rebuild if nothing is set)."),
        scripts.String(rebuild_from_date_name, optional=True, grouping="01.4",
                       description="Advanced opt-in: limit analytics view rebuild to events from this date onward (YYYY-MM-DD). "
                                   "Only use this if your event history is very large and full rebuilds are too slow. "
                                   "Warning: jobs before this date will not appear in analytics views. "
                                   "Ignored when 'Rebuild From Days Ago' is also set. "
                                   "Leave empty to use whatever is configured in slurm-config.ini or env vars (or full rebuild if nothing is set)."),
        scripts.Bool('Refresh OMERO Metadata', grouping='02', default=False,
                     description='Refresh existing Image and Plate workflow metadata across groups. Independent of Init Slurm.'),
        scripts.Bool('Metadata Dry Run', grouping='02.1', default=True,
                     description='Preview changes without writing. Inspect the report before disabling.'),
        scripts.String('Metadata View Version', grouping='02.2', default='v0',
                       values=[rstring('v0')]),
        scripts.Int('Metadata Workers', grouping='02.2.1', default=4,
                    description='Parallel metadata workers (1-8). Each worker owns its connection and history reader. Use 1 for sequential maintenance.'),
        scripts.Bool('Save Metadata Backups', grouping='02.3', default=False,
                     description='Optionally save original metadata before applying. These are manual-recovery snapshots; no automated restore is provided.'),
        scripts.String('Metadata Backup Directory', optional=True, grouping='02.3.1',
                       description='Optional new absolute worker directory. Leave empty for an automatically created run directory under /data/biomero-metadata-backups. The activity log reports the exact location.'),
        scripts.Bool('Filter Metadata by Workflow UUIDs', grouping='02.4', default=False,
                     description='Restrict the refresh to selected workflows. Leave unchecked for all workflows, regardless of the prefilled UUID dropdown.'),
        scripts.List('Metadata Workflow UUIDs', optional=True, grouping='02.4.1',
                     values=get_metadata_workflow_choices(),
                     description='Used only when Filter Metadata by Workflow UUIDs is checked. Select existing workflows; use [+]/[-] to add/remove selectors and type to search.').ofType(rstring('')),
        namespaces=[omero.constants.namespaces.NSDYNAMIC],
        version=VERSION,
        authors=["Torec Luik"],
        institutions=["Amsterdam UMC"],
        contact='cellularimaging@amsterdamumc.nl',
        authorsInstitutions=[[1]]
    )

    try:
        conn = BlitzGateway(client_obj=client)
        
        # Check if user is admin
        user = conn.getUser()
        is_admin = user.isAdmin()
        user_id = conn.getUserId()
        
        logger.info(f"User ID {user_id} admin status: {is_admin}")
        
        if not is_admin:
            logger.warning("Access denied: Admin privileges required")
            client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(
                f"ACCESS DENIED: This initialization script requires OMERO "
                f"administrator privileges. User ID {user_id} is not an admin."
            ))
            return
        
        logger.info("Admin access confirmed, proceeding with initialization")
        # Before any long step: building the Slurm client or rebuilding the
        # views can outlast the session timeout.
        enable_script_client_keepalive(client)
        message = ""
        init_slurm = unwrap(client.getInput(init_slurm_name))
        reset_view_tables = unwrap(client.getInput(rebuild_analytics_name))
        if reset_view_tables is None:
            reset_view_tables = True  # default: full reset
        force_view_rebuild = bool(unwrap(client.getInput(FORCE_VIEW_REBUILD_INPUT)))
        rebuild_days_ago = unwrap(client.getInput(rebuild_days_ago_name))
        rebuild_from_date = unwrap(client.getInput(rebuild_from_date_name))
        configfile = unwrap(client.getInput(extra_config_name)) or ''
        metadata_request = read_metadata_refresh_request(client, conn)
        if init_slurm:
            with SlurmClient.from_config(configfile=configfile) as slurmClient:
                image_array_id = None
                # Override analytics rebuild window if provided via UI
                if rebuild_days_ago is not None:
                    slurmClient.analytics_rebuild_days_ago = int(rebuild_days_ago)
                elif rebuild_from_date:
                    slurmClient.analytics_rebuild_start_time = rebuild_from_date
                analytics_message = ''
                if slurmClient.validate():
                    # 1. Create directories
                    slurmClient.setup_directories()

                    # 2. Clone git
                    slurmClient.setup_job_scripts()

                    # 3. Stage converters. Their images are submitted together
                    # with workflow images so one concurrency limit covers all
                    # container builds.
                    converter_specs = slurmClient.prepare_converters()
                    importer_enabled = (
                        os.getenv("IMPORTER_ENABLED", "false").lower() == "true")
                    shallow_zarr_enabled = (
                        os.getenv(constants.slurm_env.BIOMERO_SHALLOW_ZARR,
                                  "false").lower() == "true")
                    if (importer_enabled
                            and shallow_zarr_enabled
                            and slurmClient.remote_shallow_zarr):
                        from biomero.remote_shallower import (
                            image_spec, resolve_helper_image)
                        # The installed shallower names its own helper image,
                        # so the image on Slurm always matches this package.
                        # Init runs these steps itself, not core's
                        # setup_slurm, so it adds the helper image to the
                        # image array itself.
                        shallower_image = resolve_helper_image()
                        if shallower_image:
                            converter_specs.append(
                                image_spec(slurmClient, shallower_image))
                            logger.info("Staging the remote shallower image "
                                        f"{shallower_image}")
                    else:
                        logger.debug(
                            "Remote shallower image not staged: "
                            f"IMPORTER_ENABLED={importer_enabled}, "
                            f"BIOMERO_SHALLOW_ZARR={shallow_zarr_enabled}, "
                            "remote_shallow_zarr="
                            f"{slurmClient.remote_shallow_zarr}")

                    # 4. Submit one bounded workflow + converter image array.
                    image_array_id = slurmClient.setup_container_images(
                        extra_image_specs=converter_specs)
                    # The installed workflow versions are about to change:
                    # the stored cluster check must show them soon.
                    mark_cluster_check_stale(
                        "Slurm Init submitted the workflow images",
                        configfile)

                    # 5. Start the analytics views, rebuilding them when allowed
                    reset_tables, rebuild_note = choose_view_reset(
                        slurmClient, reset_view_tables, force_view_rebuild)
                    analytics_message = '\n' + initialize_analytics_views(
                        slurmClient, reset_tables) + rebuild_note
                image_status = slurmClient.get_image_pull_status()
                message = (
                    "Slurm directories and scripts are set up.\n" +
                    format_image_submission(image_array_id, image_status) +
                    "\nUse 'SLURM check setup' for per-image failures and "
                    "updated state." + analytics_message
                )
                models, _ = slurmClient.get_all_image_versions_and_data_files()
                filtered_models = {
                    key: value for key, value in models.items() if value}
                logger.info('Validated workflow versions currently available: %s', filtered_models)
                message += f'\nWorkflows with available versions: {len(filtered_models)}.'

        metadata_report = refresh_metadata_from_init(client, conn, metadata_request)
        if metadata_report is not None:
            message += '\n' + format_metadata_summary(metadata_report)
        logger.info('%s', message)
        client.setOutput(constants.results.MESSAGE_OUTPUT, rstring(str(message)))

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
    # OMERO captures stdout as the activity log behind the i button.
    # The separate Message output contains the concise activity result.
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
