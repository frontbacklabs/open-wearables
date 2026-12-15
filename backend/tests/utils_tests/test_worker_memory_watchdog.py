from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from celery.platforms import EX_OK
from pytest_mock import MockerFixture

from app.integrations.celery import memory_watchdog as watchdog


def test_disabled_by_default(mocker: MockerFixture) -> None:
    thread = mocker.patch.object(watchdog, "Thread")
    watchdog.start_memory_watchdog(Mock())
    thread.assert_not_called()


def test_worker_ready_starts_daemon_with_one_limit(mocker: MockerFixture) -> None:
    mocker.patch.object(watchdog.settings, "worker_memory_hard_limit_mb", 200)
    thread = mocker.patch.object(watchdog, "Thread")
    consumer = Mock()
    watchdog.start_memory_watchdog(consumer)
    assert thread.call_args.kwargs["daemon"]
    assert thread.call_args.kwargs["args"] == (consumer,)
    thread.return_value.start.assert_called_once_with()


def test_drains_once_then_exits_even_after_failed_sample(mocker: MockerFixture) -> None:
    mocker.patch.object(watchdog.settings, "worker_memory_soft_limit_mb", 100)
    mocker.patch.object(watchdog.settings, "worker_memory_hard_limit_mb", 200)
    mocker.patch.object(watchdog, "time", return_value=150)
    mocker.patch.object(watchdog, "sleep", side_effect=[None] * 5)
    mocker.patch.object(watchdog, "_memory_mb", side_effect=[99, 100, OSError(), 150, 200])
    logger = mocker.patch.object(watchdog, "logger")
    state = mocker.patch.object(watchdog, "state")
    shutdown = mocker.PropertyMock()
    type(state).should_stop = shutdown
    state.active_requests = [SimpleNamespace(name="sync", id="abc", time_start=125, args=["private"])]
    exit_process = mocker.patch.object(watchdog, "os")._exit
    exit_process.side_effect = SystemExit
    consumer = Mock()
    consumer.call_soon.side_effect = lambda callback: callback()

    with pytest.raises(SystemExit):
        watchdog._watch_memory(consumer)

    logger.error.assert_called_once_with(
        "Worker memory soft limit reached",
        current_mb=100,
        limit_mb=100,
        active_tasks=[{"name": "sync", "id": "abc", "runtime_seconds": 25}],
    )
    consumer.task_consumer.cancel.assert_called_once_with()
    shutdown.assert_called_once_with(EX_OK)
    logger.warning.assert_called_once()
    logger.critical.assert_called_once_with("Worker memory hard limit reached", current_mb=200, limit_mb=200)
    exit_process.assert_called_once_with(1)


def test_hard_limit_takes_priority(mocker: MockerFixture) -> None:
    mocker.patch.object(watchdog.settings, "worker_memory_soft_limit_mb", 100)
    mocker.patch.object(watchdog.settings, "worker_memory_hard_limit_mb", 200)
    mocker.patch.object(watchdog, "sleep", side_effect=[None])
    mocker.patch.object(watchdog, "_memory_mb", return_value=205)
    logger = mocker.patch.object(watchdog, "logger")
    exit_process = mocker.patch.object(watchdog, "os")._exit
    exit_process.side_effect = SystemExit
    with pytest.raises(SystemExit):
        watchdog._watch_memory(Mock())
    logger.error.assert_not_called()
    exit_process.assert_called_once_with(1)


def test_reads_cgroup_first(mocker: MockerFixture) -> None:
    read = mocker.patch.object(watchdog.Path, "read_text", autospec=True, return_value="3145728\n")
    assert watchdog._memory_mb() == 3
    read.assert_called_once_with(watchdog.Path("/sys/fs/cgroup/memory.current"))


@pytest.mark.parametrize("failure", [FileNotFoundError(), "invalid"])
def test_falls_back_to_rss(mocker: MockerFixture, failure: Exception | str) -> None:
    mocker.patch.object(watchdog.Path, "read_text", side_effect=[failure, "VmSize: 99999 kB\nVmRSS: 4096 kB\n"])
    assert watchdog._memory_mb() == 4
