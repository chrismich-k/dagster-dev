import logging
import os
import sys
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING

from dagster_shared.record import copy, record

import dagster._check as check
from dagster import DagsterEventType
from dagster._core.definitions.metadata import MetadataValue
from dagster._core.events import EngineEventData
from dagster._core.instance import DagsterInstance
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus, RunRecord, RunsFilter
from dagster._core.workspace.context import IWorkspaceProcessContext
from dagster._daemon.auto_run_reexecution.auto_run_reexecution import (
    consume_new_runs_for_automatic_reexecution,
)
from dagster._daemon.daemon import IntervalDaemon
from dagster._daemon.utils import DaemonErrorCapture
from dagster._time import get_current_timestamp

if TYPE_CHECKING:
    from dagster._core.events.log import EventLogEntry

_INTERVAL_SECONDS = int(os.environ.get("DAGSTER_EVENT_LOG_CONSUMER_DAEMON_INTERVAL_SECONDS", "5"))
_EVENT_LOG_FETCH_LIMIT = int(os.environ.get("DAGSTER_EVENT_LOG_CONSUMER_DAEMON_FETCH_LIMIT", "500"))

DAGSTER_EVENT_TYPES = [DagsterEventType.RUN_FAILURE, DagsterEventType.RUN_SUCCESS]

# The run worker stores a RUN_FAILURE event before it updates the run status to FAILURE. The daemon
# waits at most this long for the run status to be updated before handling the run anyway, so that
# a run that never reaches FAILURE cannot block the handling of later RUN_FAILURE events. This is
# only an emergency brake: normally the status is updated within milliseconds.
#
# The wait is measured from when the daemon first sees the event, using only the daemon's own clock,
# so the daemon always checks the run status again at least once (on its next iteration), however
# small the value. 0 disables the wait.
_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS_ENV_VAR = (
    "DAGSTER_EVENT_LOG_CONSUMER_DAEMON_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS"
)
_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS = float(
    os.environ.get(_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS_ENV_VAR, "30")
)


@record
class _WaitingForRunFailureStatus:
    """The RUN_FAILURE event the daemon is holding back until the run status is FAILURE."""

    storage_id: int
    run_id: str
    first_seen_timestamp: float
    # number of daemon iterations in which the event was held back
    iterations: int
    # most later RUN_FAILURE events fetched in one iteration and held back along with this one
    later_events_held_back: int


class EventLogConsumerDaemon(IntervalDaemon):
    def __init__(
        self,
        interval_seconds: int = _INTERVAL_SECONDS,
        event_log_fetch_limit: int = _EVENT_LOG_FETCH_LIMIT,
    ):
        super().__init__(interval_seconds=interval_seconds)
        self._event_log_fetch_limit = event_log_fetch_limit
        # Only kept in memory: after a restart the wait starts again, which only delays the event.
        self._waiting_for_run_failure_status: _WaitingForRunFailureStatus | None = None

    @classmethod
    def daemon_type(cls) -> str:
        return "EVENT_LOG_CONSUMER"

    @property
    def handle_updated_runs_fns(
        self,
    ) -> Sequence[
        Callable[[IWorkspaceProcessContext, Sequence[RunRecord], logging.Logger], Iterator]
    ]:
        """List of functions that will be called with the list of run records that have new events."""
        return [consume_new_runs_for_automatic_reexecution]

    def run_iteration(self, workspace_process_context: IWorkspaceProcessContext):
        instance = workspace_process_context.instance
        # get the persisted cursor for each event type
        persisted_cursors = _fetch_persisted_cursors(instance, DAGSTER_EVENT_TYPES, self._logger)

        # Fetch overall max only if needed to initialize a missing cursor. After initialization,
        # cursors are advanced based solely on observed events, so this value is not needed.
        overall_max_event_id: int | None = None

        events: list[EventLogEntry] = []
        new_cursors: dict[
            DagsterEventType, int
        ] = {}  # keep these in memory until we handle the events
        for event_type in DAGSTER_EVENT_TYPES:
            yield

            cursor = persisted_cursors[event_type]
            if cursor is None:
                # if we don't have a cursor for this event type, start at the top of the event log and ignore older events. Otherwise enabling the daemon would result in retrying all old runs.
                if overall_max_event_id is None:
                    overall_max_event_id = instance.event_log_storage.get_maximum_record_id() or 0
                cursor = overall_max_event_id

            events_by_log_id_for_type = instance.event_log_storage.get_logs_for_all_runs_by_log_id(
                after_cursor=cursor,
                dagster_event_type={event_type},
                limit=self._event_log_fetch_limit,
            )

            if event_type == DagsterEventType.RUN_FAILURE:
                events_by_log_id_for_type = self._get_run_failure_events_ready_to_handle(
                    instance, events_by_log_id_for_type
                )

            events.extend(events_by_log_id_for_type.values())

            # calculate the new cursor for this event type
            new_cursors[event_type] = get_new_cursor(
                cursor,
                list(events_by_log_id_for_type.keys()),
            )

        if events:
            run_ids = list({event.run_id for event in events})
            run_records = instance.get_run_records(filters=RunsFilter(run_ids=run_ids))

            # call each handler with the list of runs that have events
            for fn in self.handle_updated_runs_fns:
                try:
                    yield from fn(workspace_process_context, run_records, self._logger)
                except Exception:
                    DaemonErrorCapture.process_exception(
                        sys.exc_info(),
                        logger=self._logger,
                        log_message=f"Error calling event event log consumer handler: {fn.__name__}",  # ty: ignore[unresolved-attribute]
                    )

        # persist cursors now that we've processed all the events through the handlers
        _persist_cursors(instance, new_cursors)

    def _get_run_failure_events_ready_to_handle(
        self,
        instance: DagsterInstance,
        events_by_log_id: Mapping[int, "EventLogEntry"],
    ) -> Mapping[int, "EventLogEntry"]:
        """Return the RUN_FAILURE events up to (excluding) the first one whose run status has not
        been updated to FAILURE yet.

        The run worker stores the RUN_FAILURE event before it updates the run status and adds the
        WILL_RETRY_TAG. A run read in between looks like it was not failed and would be skipped,
        while the cursor moves past its event, so it would never be retried. Stopping at that event
        keeps the cursor before it, so the run is handled in a later iteration.

        Since processing stops at the first such event, the daemon waits on at most one event at a
        time. The wait is measured from when the daemon first sees that event, not from the event's
        timestamp, so that neither a lagging daemon nor clock skew between the host that wrote the
        event and the daemon host shortens it.
        """
        if not events_by_log_id:
            return events_by_log_id

        run_ids = list({event.run_id for event in events_by_log_id.values()})
        run_by_id = {
            record.dagster_run.run_id: record.dagster_run
            for record in instance.get_run_records(filters=RunsFilter(run_ids=run_ids))
        }
        now = get_current_timestamp()

        ready_events_by_log_id: dict[int, EventLogEntry] = {}
        sorted_storage_ids = sorted(events_by_log_id.keys())
        for index, storage_id in enumerate(sorted_storage_ids):
            event = events_by_log_id[storage_id]
            run = run_by_id.get(event.run_id)
            waiting = self._waiting_for_run_failure_status
            if waiting is not None and waiting.storage_id != storage_id:
                waiting = None

            if run is not None and run.status != DagsterRunStatus.FAILURE:
                if waiting is None:
                    waiting = _WaitingForRunFailureStatus(
                        storage_id=storage_id,
                        run_id=run.run_id,
                        first_seen_timestamp=now,
                        iterations=0,
                        later_events_held_back=0,
                    )
                waited_seconds = now - waiting.first_seen_timestamp
                if waited_seconds < _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS:
                    held_back = len(sorted_storage_ids) - index - 1
                    waiting = copy(
                        waiting,
                        iterations=waiting.iterations + 1,
                        later_events_held_back=max(waiting.later_events_held_back, held_back),
                    )
                    self._waiting_for_run_failure_status = waiting
                    self._logger.info(
                        f"Run {run.run_id} has a run failure event (storage id {storage_id}), but"
                        f" its status is still {run.status.value}. Waiting for the status to be"
                        f" updated (iteration {waiting.iterations}, waited"
                        f" {waited_seconds:.1f} of at most"
                        f" {_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS:g} seconds). Holding back"
                        f" {held_back} later run failure event(s) fetched in this iteration."
                    )
                    break
                self._report_run_failure_status_wait_expired(
                    instance, run, event, storage_id, waiting, waited_seconds, now
                )
            elif waiting is not None:
                self._report_run_failure_status_wait_succeeded(
                    instance, run, storage_id, waiting, now
                )

            if waiting is not None:
                self._waiting_for_run_failure_status = None
            ready_events_by_log_id[storage_id] = event

        return ready_events_by_log_id

    def _report_run_failure_status_wait_expired(
        self,
        instance: DagsterInstance,
        run: DagsterRun,
        event: "EventLogEntry",
        storage_id: int,
        waiting: _WaitingForRunFailureStatus,
        waited_seconds: float,
        now: float,
    ) -> None:
        """The worst case: the daemon waited, but the run status was not updated in time, so the
        run is handled anyway and will most likely not be retried even if it should be.
        """
        message = (
            f"Run has a run failure event, but its status is still {run.status.value} after the"
            f" EventLogConsumerDaemon held the event back for {waited_seconds:.1f} seconds over"
            f" {waiting.iterations} iteration(s) (at most"
            f" {_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS:g} seconds, set via"
            f" {_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS_ENV_VAR}). Handling it anyway."
            f"{_held_back_sentence(waiting)}"
        )
        self._logger.warning(f"Run {run.run_id}: {message}")
        instance.report_engine_event(
            message,
            run,
            engine_event_data=EngineEventData(
                {
                    "run status": MetadataValue.text(run.status.value),
                    "waited seconds": MetadataValue.float(waited_seconds),
                    "daemon iterations waited": MetadataValue.int(waiting.iterations),
                    "max wait seconds": MetadataValue.float(
                        _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS
                    ),
                    "max wait env var": MetadataValue.text(
                        _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS_ENV_VAR
                    ),
                    "later run failure events held back": MetadataValue.int(
                        waiting.later_events_held_back
                    ),
                    "run failure event storage id": MetadataValue.int(storage_id),
                    # measured against the clock of the host that wrote the event
                    "run failure event age seconds": MetadataValue.float(now - event.timestamp),
                }
            ),
        )

    def _report_run_failure_status_wait_succeeded(
        self,
        instance: DagsterInstance,
        run: DagsterRun | None,
        storage_id: int,
        waiting: _WaitingForRunFailureStatus,
        now: float,
    ) -> None:
        """The run status was updated while the daemon held the event back, so the run is handled
        with its final status and tags. Without waiting, its retry could have been skipped.

        After a single iteration this is the expected behavior of the wait (the daemon read the
        event in the few milliseconds before the status update), so it is only logged by the
        daemon. Waiting longer is unusual and delays the retry noticeably, so it is also reported
        to the run.
        """
        waited_seconds = now - waiting.first_seen_timestamp
        if run is None:
            self._logger.info(
                f"Run {waiting.run_id} was deleted while its run failure event (storage id"
                f" {storage_id}) was held back for {waited_seconds:.1f} seconds over"
                f" {waiting.iterations} iteration(s)."
            )
            return

        message = (
            f"Run status was updated to {run.status.value} after the EventLogConsumerDaemon held"
            f" the run failure event back for {waited_seconds:.1f} seconds over"
            f" {waiting.iterations} iteration(s). Without waiting, the automatic retry of this run"
            f" could have been skipped.{_held_back_sentence(waiting)}"
        )
        if waiting.iterations <= 1:
            self._logger.info(f"Run {run.run_id}: {message}")
            return

        self._logger.warning(f"Run {run.run_id}: {message}")
        instance.report_engine_event(
            message,
            run,
            engine_event_data=EngineEventData(
                {
                    "waited seconds": MetadataValue.float(waited_seconds),
                    "daemon iterations waited": MetadataValue.int(waiting.iterations),
                    "later run failure events held back": MetadataValue.int(
                        waiting.later_events_held_back
                    ),
                    "run failure event storage id": MetadataValue.int(storage_id),
                }
            ),
        )


def _held_back_sentence(waiting: _WaitingForRunFailureStatus) -> str:
    if not waiting.later_events_held_back:
        return ""
    return f" {waiting.later_events_held_back} later run failure event(s) were held back as well."


def _create_cursor_key(event_type: DagsterEventType) -> str:
    check.inst_param(event_type, "event_type", DagsterEventType)

    return f"EVENT_LOG_CONSUMER_CURSOR-{event_type.value}"


def _fetch_persisted_cursors(
    instance: DagsterInstance, event_types: Sequence[DagsterEventType], logger: logging.Logger
) -> dict[DagsterEventType, int | None]:
    check.inst_param(instance, "instance", DagsterInstance)
    check.sequence_param(event_types, "event_types", of_type=DagsterEventType)

    # get the persisted cursor for each event type
    persisted_cursors = instance.daemon_cursor_storage.get_cursor_values(
        {_create_cursor_key(event_type) for event_type in event_types}
    )

    fetched_cursors: dict[DagsterEventType, int | None] = {}
    for event_type in event_types:
        raw_cursor_value = persisted_cursors.get(_create_cursor_key(event_type))

        if raw_cursor_value is None:
            logger.warn(f"No cursor for event type {event_type}, ignoring older events")
            fetched_cursors[event_type] = None
        else:
            try:
                cursor_value = int(raw_cursor_value)
            except ValueError:
                logger.exception(f"Invalid cursor for event_type {event_type}: {raw_cursor_value}")
                raise
            fetched_cursors[event_type] = cursor_value

    return fetched_cursors


def _persist_cursors(instance: DagsterInstance, cursors: Mapping[DagsterEventType, int]) -> None:
    check.inst_param(instance, "instance", DagsterInstance)
    check.mapping_param(cursors, "cursors", key_type=DagsterEventType, value_type=int)

    if cursors:
        instance.daemon_cursor_storage.set_cursor_values(
            {
                _create_cursor_key(event_type): str(cursor_value)
                for event_type, cursor_value in cursors.items()
            }
        )


def get_new_cursor(
    persisted_cursor: int,
    new_event_ids: Sequence[int],
) -> int:
    """Return the new cursor value for an event type.

    The cursor advances to the maximum id of any newly fetched events, or stays at the current
    value if no new events were found.
    """
    check.int_param(persisted_cursor, "persisted_cursor")
    check.sequence_param(new_event_ids, "new_event_ids", of_type=int)

    if new_event_ids:
        # these should be ordered, but we won't assume
        max_new_event_id = max(new_event_ids)

        check.invariant(
            max_new_event_id > persisted_cursor,
            f"The new cursor {max_new_event_id} should be greater than the previous {persisted_cursor}",
        )

        return max_new_event_id
    else:
        return persisted_cursor
