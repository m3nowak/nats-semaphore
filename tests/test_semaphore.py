import asyncio

import pytest
from nats import connect
from nats.aio.client import Client as NATS
from nats.js import JetStreamContext
from nats.js.errors import KeyNotFoundError
from nats.js.kv import KeyValue

from nats_semaphore import NatsSemaphoreContext, NatsSemaphoreLock, SemaphoreBucketConfig


@pytest.mark.asyncio
async def test_basic_setup_0(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    with pytest.raises(ValueError):
        context.semaphore(name="test_semaphore", slot_count=0)


@pytest.mark.asyncio
async def test_basic_setup_1(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock is not None
    with pytest.raises(asyncio.TimeoutError):
        await semaphore.acquire(timeout=1.0)
    await lock.release()


@pytest.mark.asyncio
async def test_basic_setup_2(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=2)

    lock1 = await semaphore.acquire(timeout=5.0)
    assert lock1 is not None
    lock2 = await semaphore.acquire(timeout=5.0)
    assert lock2 is not None
    with pytest.raises(asyncio.TimeoutError):
        await semaphore.acquire(timeout=1.0)
    await lock1.release()
    await lock2.release()


@pytest.mark.asyncio
async def test_acquire_release(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock is not None
    await lock.release()

    lock2 = await semaphore.acquire(timeout=5.0)
    assert lock2 is not None
    await lock2.release()


@pytest.mark.asyncio
async def test_acquire_retries_disappearing_slot_without_watcher_update(
    nats_client: NATS, monkeypatch: pytest.MonkeyPatch
):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)
    create = KeyValue.create
    attempts = 0

    async def create_with_conflict(kv: KeyValue, key: str, value: bytes) -> int:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise KeyNotFoundError
        return await create(kv, key, value)

    async def updates_without_notification(watcher: KeyValue.KeyWatcher, timeout: float):
        await asyncio.wait_for(asyncio.Event().wait(), timeout)

    monkeypatch.setattr(KeyValue, "create", create_with_conflict)
    monkeypatch.setattr(KeyValue.KeyWatcher, "updates", updates_without_notification)
    subscriptions_before = len(nats_client._subs)

    async with semaphore.lock(timeout=0.5, renew_interval=0):
        assert attempts == 2
        assert len(nats_client._subs) == subscriptions_before


@pytest.mark.asyncio
async def test_context_manager(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    async with semaphore.lock(timeout=5.0) as lock:
        with pytest.raises(asyncio.TimeoutError):
            await semaphore.acquire(timeout=1.0)
        assert lock is not None


@pytest.mark.asyncio
async def test_lock_expiration(nats_client: NATS):
    config = SemaphoreBucketConfig(
        bucket="TEST_KV_BUCKET",
        ttl=1,  # Set a TTL for the keys
    )

    context = NatsSemaphoreContext(nats_client, bucket=config)
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock is not None

    # Wait for the lock to expire
    await asyncio.sleep(1.1)

    # Now we should be able to acquire the lock again
    lock2 = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock2 is not None

    await lock2.release()


@pytest.mark.asyncio
async def test_multiple_semaphores(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))

    semaphore1 = context.semaphore(name="semaphore_1", slot_count=1)
    semaphore2 = context.semaphore(name="semaphore_2", slot_count=1)

    lock1 = await semaphore1.acquire(timeout=5.0)
    assert lock1 is not None

    lock2 = await semaphore2.acquire(timeout=5.0)
    assert lock2 is not None

    await lock1.release()
    await lock2.release()


@pytest.mark.asyncio
async def test_semaphore_reuse(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    for _ in range(3):
        lock = await semaphore.acquire(timeout=5.0)
        assert lock is not None
        await lock.release()


@pytest.mark.asyncio
async def test_acquire_timeout(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)
    subscriptions_before = len(nats_client._subs)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock is not None
    assert len(nats_client._subs) == subscriptions_before

    with pytest.raises(asyncio.TimeoutError):
        await semaphore.acquire(timeout=1.0)

    assert len(nats_client._subs) == subscriptions_before
    await lock.release()


@pytest.mark.asyncio
async def test_acquire_closes_watcher_after_create_error(nats_client: NATS, monkeypatch: pytest.MonkeyPatch):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    async def fail_create(kv: KeyValue, key: str, value: bytes) -> int:
        raise RuntimeError("create failed")

    monkeypatch.setattr(KeyValue, "create", fail_create)
    subscriptions_before = len(nats_client._subs)

    with pytest.raises(RuntimeError, match="create failed"):
        await semaphore.acquire()

    assert len(nats_client._subs) == subscriptions_before


@pytest.mark.asyncio
async def test_acquire_closes_watcher_when_cancelled_while_waiting(nats_client: NATS, monkeypatch: pytest.MonkeyPatch):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)
    waiting = asyncio.Event()

    async def wait_for_update(watcher: KeyValue.KeyWatcher, timeout: float):
        waiting.set()
        await asyncio.Future()

    async with semaphore.lock(renew_interval=0):
        subscriptions_before = len(nats_client._subs)
        monkeypatch.setattr(KeyValue.KeyWatcher, "updates", wait_for_update)
        attempt = asyncio.create_task(semaphore.acquire())
        try:
            await asyncio.wait_for(waiting.wait(), timeout=2)
        finally:
            attempt.cancel()
        with pytest.raises(asyncio.CancelledError):
            await attempt

        assert len(nats_client._subs) == subscriptions_before


@pytest.mark.asyncio
async def test_acquire_closes_watcher_when_cancelled_during_initialization(
    nats_client: NATS, monkeypatch: pytest.MonkeyPatch
):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)
    subscriptions_before = len(nats_client._subs)
    initializing = asyncio.Event()
    resume = asyncio.Event()
    consumer_info = JetStreamContext.PushSubscription.consumer_info

    async def pause_consumer_info(subscription: JetStreamContext.PushSubscription):
        initializing.set()
        await resume.wait()
        return await consumer_info(subscription)

    monkeypatch.setattr(JetStreamContext.PushSubscription, "consumer_info", pause_consumer_info)
    attempt = asyncio.create_task(semaphore.acquire())
    try:
        await asyncio.wait_for(initializing.wait(), timeout=2)
        assert len(nats_client._subs) == subscriptions_before + 1
        attempt.cancel()
        await asyncio.sleep(0)  # Deliver cancellation before watchall can return its watcher.
    finally:
        attempt.cancel()
        resume.set()

    with pytest.raises(asyncio.CancelledError):
        await attempt

    assert len(nats_client._subs) == subscriptions_before


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["stop_error", "cancelled", "timeout"])
async def test_acquire_releases_claim_if_watcher_cleanup_is_interrupted(
    nats_client: NATS, monkeypatch: pytest.MonkeyPatch, failure: str
):
    config = SemaphoreBucketConfig(bucket="TEST_KV_BUCKET", ttl=None)
    semaphore = NatsSemaphoreContext(nats_client, bucket=config).semaphore(name="test_semaphore", slot_count=1)
    subscriptions_before = len(nats_client._subs)
    stopping = asyncio.Event()
    resume = asyncio.Event()
    stop = KeyValue.KeyWatcher.stop
    timeout = 0.5

    async def pause_stop(watcher: KeyValue.KeyWatcher):
        stopping.set()
        await resume.wait()
        await stop(watcher)
        if failure == "stop_error":
            raise RuntimeError("stop failed")

    with monkeypatch.context() as patch:
        patch.setattr(KeyValue.KeyWatcher, "stop", pause_stop)
        attempt = asyncio.create_task(semaphore.acquire(timeout=timeout if failure == "timeout" else 5))
        try:
            await asyncio.wait_for(stopping.wait(), timeout=2)
            if failure == "cancelled":
                attempt.cancel()
                await asyncio.sleep(0)  # Cancel while stop is still blocked.
            elif failure == "timeout":
                await asyncio.sleep(timeout)
        finally:
            resume.set()

        expected_error = {
            "stop_error": RuntimeError,
            "cancelled": asyncio.CancelledError,
            "timeout": asyncio.TimeoutError,
        }
        with pytest.raises(expected_error[failure]):
            await attempt

    assert len(nats_client._subs) == subscriptions_before
    assert await semaphore.current_free_count() == 1
    assert not any(
        getattr(task.get_coro(), "__qualname__", None) == NatsSemaphoreLock._auto_renew.__qualname__
        for task in asyncio.all_tasks()
    )


@pytest.mark.asyncio
async def test_free_count(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=3)

    free_count = await semaphore.current_free_count()
    assert free_count == 3

    lock1 = await semaphore.acquire(timeout=5.0)
    free_count = await semaphore.current_free_count()
    assert free_count == 2

    lock2 = await semaphore.acquire(timeout=5.0)
    free_count = await semaphore.current_free_count()
    assert free_count == 1

    await lock1.release()
    free_count = await semaphore.current_free_count()
    assert free_count == 2

    await lock2.release()
    free_count = await semaphore.current_free_count()
    assert free_count == 3


@pytest.mark.asyncio
async def test_renew_lock(nats_client: NATS):
    config = SemaphoreBucketConfig(
        bucket="TEST_KV_BUCKET",
        ttl=2,
    )

    context = NatsSemaphoreContext(nats_client, bucket=config)
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock is not None

    await asyncio.sleep(1.2)

    # Renew
    await lock.renew()

    # The original entry would now be expired, but the renewed entry is current.
    await asyncio.sleep(1.2)

    # Should still be locked.
    with pytest.raises(asyncio.TimeoutError):
        await semaphore.acquire(timeout=0.5, renew_interval=0)

    await lock.release()


@pytest.mark.asyncio
async def test_auto_renew_lock(nats_client: NATS):
    config = SemaphoreBucketConfig(
        bucket="TEST_KV_BUCKET",
        ttl=1,
    )

    context = NatsSemaphoreContext(nats_client, bucket=config)
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0.4)
    assert lock is not None

    await asyncio.sleep(1.3)

    with pytest.raises(asyncio.TimeoutError):
        await semaphore.acquire(timeout=0.5, renew_interval=0)

    await lock.release()


@pytest.mark.asyncio
async def test_auto_renew_disabled(nats_client: NATS):
    config = SemaphoreBucketConfig(
        bucket="TEST_KV_BUCKET",
        ttl=1,
    )

    context = NatsSemaphoreContext(nats_client, bucket=config)
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock is not None

    await asyncio.sleep(1.1)

    lock2 = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock2 is not None
    await lock2.release()


@pytest.mark.asyncio
async def test_auto_renew_interval_validation(nats_client: NATS):
    context = NatsSemaphoreContext(nats_client, bucket=SemaphoreBucketConfig(bucket="TEST_KV_BUCKET"))
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    with pytest.raises(ValueError):
        await semaphore.acquire(renew_interval=-1)


@pytest.mark.asyncio
async def test_renew_lost_lock(nats_client: NATS):
    from nats.js.errors import KeyWrongLastSequenceError

    config = SemaphoreBucketConfig(
        bucket="TEST_KV_BUCKET",
        ttl=1,  # 1 second TTL
    )

    context = NatsSemaphoreContext(nats_client, bucket=config)
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock = await semaphore.acquire(timeout=5.0, renew_interval=0)

    # Wait for expiration
    await asyncio.sleep(2.0)

    # Renew should fail
    with pytest.raises(KeyWrongLastSequenceError):
        await lock.renew()


@pytest.mark.asyncio
async def test_auto_renew_lost_lock_release(nats_client: NATS):
    config = SemaphoreBucketConfig(
        bucket="TEST_KV_BUCKET",
        ttl=1,
    )

    context = NatsSemaphoreContext(nats_client, bucket=config)
    semaphore = context.semaphore(name="test_semaphore", slot_count=1)

    lock1 = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock1 is not None

    # Let the first lock expire before another holder claims its slot.
    await asyncio.sleep(1.1)

    # Another lock should now be acquirable
    lock2 = await semaphore.acquire(timeout=5.0, renew_interval=0)
    assert lock2 is not None

    # Releasing the lost lock should not delete the current lock
    await lock1.release()

    # A third lock should fail because lock2 is still held
    with pytest.raises(asyncio.TimeoutError):
        await semaphore.acquire(timeout=0.5, renew_interval=0)

    await lock2.release()


@pytest.mark.asyncio
async def test_separate_clients_share_slot_limit(nats_client: NATS, nats_server: str):
    config = SemaphoreBucketConfig(bucket="TEST_KV_BUCKET")
    other_client = await connect(servers=[nats_server])
    try:
        context1 = NatsSemaphoreContext(nats_client, bucket=config)
        context2 = NatsSemaphoreContext(other_client, bucket=config)
        semaphore1 = context1.semaphore(name="test_semaphore", slot_count=1)
        semaphore2 = context2.semaphore(name="test_semaphore", slot_count=1)

        results = await asyncio.gather(
            semaphore1.acquire(timeout=1, renew_interval=0),
            semaphore2.acquire(timeout=1, renew_interval=0),
            return_exceptions=True,
        )
        locks = [result for result in results if isinstance(result, NatsSemaphoreLock)]
        try:
            assert len(locks) == 1
            assert sum(isinstance(result, asyncio.TimeoutError) for result in results) == 1
        finally:
            for lock in locks:
                await lock.release()
    finally:
        await other_client.close()
