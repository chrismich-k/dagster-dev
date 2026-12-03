import logging
import time

from dagster import DagsterEvent, DagsterEventType, EventLogEntry
from dagster._core.instance import DagsterInstance
from dagster._core.storage.dagster_run import DagsterRunStatus
from dagster._core.test_utils import create_run_for_test, freeze_time
from dagster._daemon.auto_run_reexecution import event_log_consumer
from dagster._daemon.auto_run_reexecution.event_log_consumer import (
    _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS,
    _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS_ENV_VAR,
    EventLogConsumerDaemon,
    get_new_cursor,
)
from dagster._time import get_current_timestamp

TEST_EVENT_LOG_FETCH_LIMIT = 10


class MockEventLogConsumerDaemon(EventLogConsumerDaemon):
    """Override the actual handlers so that we can just test which run records they receive."""

    def __init__(self):
        super().__init__(event_log_fetch_limit=TEST_EVENT_LOG_FETCH_LIMIT)
        self.run_records = []

    @property
    def handle_updated_runs_fns(self):
        def stash_run_records(_ctx, run_records, _logger):
            self.run_records = run_records
            yield

        return [stash_run_records]


def _create_success_event(instance, run):
    dagster_event = DagsterEvent(
        event_type_value=DagsterEventType.RUN_SUCCESS.value,
        job_name="foo",
        message="yay success",
    )
    event_record = EventLogEntry(
        user_message="",
        level=logging.INFO,
        job_name="foo",
        run_id=run.run_id,
        error_info=None,
        timestamp=time.time(),
        dagster_event=dagster_event,
    )

    instance.handle_new_event(event_record)


def _store_run_failure_event(instance, run, timestamp: float | None = None) -> EventLogEntry:
    """Store a RUN_FAILURE event without updating the run status, like the run worker does right
    before it updates the run status to FAILURE.
    """
    dagster_event = DagsterEvent(
        event_type_value=DagsterEventType.RUN_FAILURE.value,
        job_name="foo",
        message="run failed",
    )
    event_record = EventLogEntry(
        user_message="",
        level=logging.ERROR,
        job_name="foo",
        run_id=run.run_id,
        error_info=None,
        timestamp=get_current_timestamp() if timestamp is None else timestamp,
        dagster_event=dagster_event,
    )
    instance.event_log_storage.store_event(event_record)
    return event_record


def _engine_events(instance, run_id) -> list[tuple[str, dict]]:
    """Return (message, metadata values) of the engine events of a run."""
    records = instance.get_records_for_run(run_id, of_type=DagsterEventType.ENGINE_EVENT).records
    return [
        (
            record.event_log_entry.message,
            {
                label: value.value
                for label, value in record.event_log_entry.get_dagster_event().event_specific_data.metadata.items()
            },
        )
        for record in records
    ]


def test_daemon(instance: DagsterInstance, empty_workspace_context):
    daemon = MockEventLogConsumerDaemon()

    list(daemon.run_iteration(empty_workspace_context))
    assert daemon.run_records == []

    run = create_run_for_test(instance, "test_job")
    instance.report_run_failed(run)

    list(daemon.run_iteration(empty_workspace_context))
    assert [record.dagster_run.run_id for record in daemon.run_records] == [run.run_id]

    # not called again for same event
    daemon.run_records = []  # reset this since it will keep the value from the last call
    list(daemon.run_iteration(empty_workspace_context))
    assert daemon.run_records == []


def test_events_exceed_limit(instance: DagsterInstance, empty_workspace_context):
    daemon = MockEventLogConsumerDaemon()
    list(daemon.run_iteration(empty_workspace_context))

    for _ in range(TEST_EVENT_LOG_FETCH_LIMIT + 1):
        run = create_run_for_test(instance, "test_job")
        instance.report_run_failed(run)

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == TEST_EVENT_LOG_FETCH_LIMIT

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == 1


def test_success_and_failure_events(instance: DagsterInstance, empty_workspace_context):
    daemon = MockEventLogConsumerDaemon()
    list(daemon.run_iteration(empty_workspace_context))

    for _ in range(TEST_EVENT_LOG_FETCH_LIMIT + 1):
        run = create_run_for_test(instance, "foo")
        instance.report_run_failed(run)

        run = create_run_for_test(instance, "foo")
        _create_success_event(instance, run)

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == TEST_EVENT_LOG_FETCH_LIMIT * 2

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == 2


FAILURE_KEY = "EVENT_LOG_CONSUMER_CURSOR-PIPELINE_FAILURE"
SUCCESS_KEY = "EVENT_LOG_CONSUMER_CURSOR-PIPELINE_SUCCESS"


def test_cursors(instance: DagsterInstance, empty_workspace_context):
    assert instance.run_storage.get_cursor_values({FAILURE_KEY, SUCCESS_KEY}) == {}

    daemon = MockEventLogConsumerDaemon()
    list(daemon.run_iteration(empty_workspace_context))

    assert instance.run_storage.get_cursor_values({FAILURE_KEY, SUCCESS_KEY}) == {
        FAILURE_KEY: str(0),
        SUCCESS_KEY: str(0),
    }

    run1 = create_run_for_test(instance, "foo")
    run2 = create_run_for_test(instance, "foo")

    instance.report_run_failed(run1)
    instance.report_run_failed(run2)

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == 2

    cursors = instance.run_storage.get_cursor_values({FAILURE_KEY, SUCCESS_KEY})

    list(daemon.run_iteration(empty_workspace_context))
    assert instance.run_storage.get_cursor_values({FAILURE_KEY, SUCCESS_KEY}) == cursors

    for _ in range(5):
        instance.report_engine_event("foo", run1)
        instance.report_engine_event("foo", run2)

    list(daemon.run_iteration(empty_workspace_context))
    # Cursors are per-type, so engine events (which are neither RUN_FAILURE nor RUN_SUCCESS)
    # do not advance the cursor. The cursor stays at the last seen event of the relevant type.
    assert instance.run_storage.get_cursor_values({FAILURE_KEY, SUCCESS_KEY}) == cursors

    run3 = create_run_for_test(instance, "foo")
    run4 = create_run_for_test(instance, "foo")

    instance.report_run_failed(run3)
    instance.report_run_failed(run4)

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == 2


def test_cursor_init(instance: DagsterInstance, empty_workspace_context):
    instance.run_storage.wipe()
    daemon = MockEventLogConsumerDaemon()

    run1 = create_run_for_test(instance, "foo")
    run2 = create_run_for_test(instance, "foo")

    instance.report_run_failed(run1)
    instance.report_run_failed(run2)

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == 0, "Cursors init to latest event"

    run3 = create_run_for_test(instance, "foo")
    instance.report_run_failed(run3)

    list(daemon.run_iteration(empty_workspace_context))
    assert len(daemon.run_records) == 1


def test_run_failure_event_before_run_status_update(
    instance: DagsterInstance, empty_workspace_context
):
    # freeze time so that the max wait for the run status is never exceeded, even on slow workers
    with freeze_time(get_current_timestamp()):
        daemon = MockEventLogConsumerDaemon()
        list(daemon.run_iteration(empty_workspace_context))

        run1 = create_run_for_test(instance, "foo", status=DagsterRunStatus.STARTED)
        run2 = create_run_for_test(instance, "foo", status=DagsterRunStatus.STARTED)
        run3 = create_run_for_test(instance, "foo", status=DagsterRunStatus.STARTED)

        instance.report_run_failed(run1)
        run2_failure = _store_run_failure_event(instance, run2)  # run status not updated yet
        instance.report_run_failed(run3)

        # stops at the failure event of run2, run3 is handled after run2
        list(daemon.run_iteration(empty_workspace_context))
        assert [record.dagster_run.run_id for record in daemon.run_records] == [run1.run_id]
        cursors = instance.run_storage.get_cursor_values({FAILURE_KEY, SUCCESS_KEY})

        # still waiting for the run status of run2 to be updated
        daemon.run_records = []
        list(daemon.run_iteration(empty_workspace_context))
        assert daemon.run_records == []
        assert instance.run_storage.get_cursor_values({FAILURE_KEY, SUCCESS_KEY}) == cursors

        instance.handle_run_event(run2.run_id, run2_failure.get_dagster_event())

        list(daemon.run_iteration(empty_workspace_context))
        assert {record.dagster_run.run_id for record in daemon.run_records} == {
            run2.run_id,
            run3.run_id,
        }

        # not called again for the same events
        daemon.run_records = []
        list(daemon.run_iteration(empty_workspace_context))
        assert daemon.run_records == []

    [(message, metadata)] = _engine_events(instance, run2.run_id)
    assert "Without waiting, the automatic retry of this run could have been skipped" in message
    assert metadata["daemon iterations waited"] == 2
    assert metadata["waited seconds"] == 0
    # the failure event of run3 was held back along with the one of run2
    assert "1 later run failure event(s) were held back as well" in message
    assert metadata["later run failure events held back"] == 1
    assert not _engine_events(instance, run1.run_id)
    assert not _engine_events(instance, run3.run_id)


def test_run_failure_event_without_run_status_update_after_max_wait(
    instance: DagsterInstance, empty_workspace_context
):
    start = get_current_timestamp()
    with freeze_time(start):
        daemon = MockEventLogConsumerDaemon()
        list(daemon.run_iteration(empty_workspace_context))

        run1 = create_run_for_test(instance, "foo", status=DagsterRunStatus.STARTED)
        run2 = create_run_for_test(instance, "foo", status=DagsterRunStatus.STARTED)

        # the run status of run1 is never updated, so it must not block the handling of run2
        _store_run_failure_event(instance, run1)
        instance.report_run_failed(run2)

        # waiting for the run status of run1 to be updated
        list(daemon.run_iteration(empty_workspace_context))
        assert daemon.run_records == []

    with freeze_time(start + _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS - 1):
        list(daemon.run_iteration(empty_workspace_context))
        assert daemon.run_records == []

    with freeze_time(start + _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS + 1):
        list(daemon.run_iteration(empty_workspace_context))
    assert {record.dagster_run.run_id for record in daemon.run_records} == {
        run1.run_id,
        run2.run_id,
    }

    [(message, metadata)] = _engine_events(instance, run1.run_id)
    assert "Handling it anyway" in message
    assert _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS_ENV_VAR in message
    assert metadata["daemon iterations waited"] == 2
    assert metadata["waited seconds"] == _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS + 1
    assert metadata["max wait seconds"] == _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS
    assert metadata["max wait env var"] == _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS_ENV_VAR
    assert message.endswith(
        "Handling it anyway. 1 later run failure event(s) were held back as well."
    )
    assert metadata["later run failure events held back"] == 1
    assert not _engine_events(instance, run2.run_id)


def test_run_failure_event_wait_measured_from_first_seen(
    instance: DagsterInstance, empty_workspace_context
):
    # the event is already older than the max wait when the daemon first sees it (e.g. a lagging
    # daemon or clock skew between hosts); the daemon must still wait for the run status
    start = get_current_timestamp()
    with freeze_time(start):
        daemon = MockEventLogConsumerDaemon()
        list(daemon.run_iteration(empty_workspace_context))

        run = create_run_for_test(instance, "foo", status=DagsterRunStatus.STARTED)
        run_failure = _store_run_failure_event(
            instance, run, timestamp=start - _MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS - 8
        )

        list(daemon.run_iteration(empty_workspace_context))
        assert daemon.run_records == []

    with freeze_time(start + daemon.interval_seconds):
        list(daemon.run_iteration(empty_workspace_context))
        assert daemon.run_records == []

        instance.handle_run_event(run.run_id, run_failure.get_dagster_event())

        list(daemon.run_iteration(empty_workspace_context))
        assert [record.dagster_run.run_id for record in daemon.run_records] == [run.run_id]

    [(message, metadata)] = _engine_events(instance, run.run_id)
    assert "Handling it anyway" not in message
    assert metadata["daemon iterations waited"] == 2
    assert metadata["waited seconds"] == daemon.interval_seconds
    assert "held back as well" not in message
    assert metadata["later run failure events held back"] == 0


def test_run_failure_event_checked_again_at_least_once(
    instance: DagsterInstance, empty_workspace_context, monkeypatch
):
    # however small the max wait, the daemon checks the run status again on its next iteration
    monkeypatch.setattr(event_log_consumer, "_MAX_WAIT_FOR_RUN_FAILURE_STATUS_SECONDS", 0.001)
    start = get_current_timestamp()
    with freeze_time(start):
        daemon = MockEventLogConsumerDaemon()
        list(daemon.run_iteration(empty_workspace_context))

        run = create_run_for_test(instance, "foo", status=DagsterRunStatus.STARTED)
        run_failure = _store_run_failure_event(instance, run)

        list(daemon.run_iteration(empty_workspace_context))
        assert daemon.run_records == []

        instance.handle_run_event(run.run_id, run_failure.get_dagster_event())

    with freeze_time(start + daemon.interval_seconds):
        list(daemon.run_iteration(empty_workspace_context))
    assert [record.dagster_run.run_id for record in daemon.run_records] == [run.run_id]
    # waiting a single iteration is the expected case and is only logged by the daemon
    assert not _engine_events(instance, run.run_id)


def test_get_new_cursor():
    # new events: advances to max
    assert get_new_cursor(0, [3, 4, 5, 6, 7, 8, 9, 10]) == 10

    # no new events: stays at persisted cursor
    assert get_new_cursor(0, []) == 0
    assert get_new_cursor(10, []) == 10
