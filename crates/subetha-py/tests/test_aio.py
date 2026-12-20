"""Awaiting SubEtha from asyncio.

What these check is that a wait really does leave the event loop free.
A test that only checked the value came back would pass just as well if
the call blocked the loop outright, which is the one thing this module
exists to avoid.
"""

import asyncio
import time

import pytest

import subetha
from subetha import aio


@pytest.fixture
def scratch(tmp_path):
    return lambda name: str(tmp_path / name)


def test_waiting_for_an_item_leaves_the_loop_running(scratch):
    chan = subetha.Channel(scratch("chan"), capacity=64)

    async def main():
        ticks = 0

        async def tick():
            nonlocal ticks
            while True:
                ticks += 1
                await asyncio.sleep(0.01)

        async def send_shortly():
            await asyncio.sleep(0.15)
            chan.send(b"late")

        ticker = asyncio.create_task(tick())
        sender = asyncio.create_task(send_shortly())
        got = await aio.recv(chan, timeout=10)
        ticker.cancel()
        await sender
        return got, ticks

    got, ticks = asyncio.run(main())
    assert got == b"late"
    assert ticks > 2, "the loop must keep running while the wait is in progress"


def test_waiting_for_nothing_answers_none(scratch):
    chan = subetha.Channel(scratch("chan"), capacity=64)

    async def main():
        started = time.monotonic()
        got = await aio.recv(chan, timeout=0.2)
        return got, time.monotonic() - started

    got, took = asyncio.run(main())
    assert got is None, "a timeout answers None"
    assert took >= 0.1, "and it really waited"


def test_sending_answers_true_when_it_goes(scratch):
    chan = subetha.Channel(scratch("chan"), capacity=64)

    async def main():
        return await aio.send(chan, b"item", timeout=5)

    assert asyncio.run(main()) is True
    assert chan.recv() == b"item"


def test_a_wait_can_be_cancelled(scratch):
    chan = subetha.Channel(scratch("chan"), capacity=64)

    async def main():
        waiting = asyncio.create_task(aio.recv(chan))
        await asyncio.sleep(0.05)
        waiting.cancel()
        try:
            await waiting
        except asyncio.CancelledError:
            return "canceled"
        return "finished"

    assert asyncio.run(main()) == "canceled"


def test_polling_a_link_answers_when_something_arrives(scratch):
    reader = subetha.SensReceiver(("127.0.0.1", 0), max_item_size=64)
    writer = subetha.SensSender(("127.0.0.1", 0), reader.local_addr, max_item_size=64)

    async def main():
        async def send_shortly():
            await asyncio.sleep(0.05)
            writer.send(b"across")

        sender = asyncio.create_task(send_shortly())
        taken = await aio.poll(reader, timeout=10)
        await sender
        return taken

    taken = asyncio.run(main())
    assert taken == [b"across"]


def test_polling_a_quiet_link_answers_empty(scratch):
    reader = subetha.SensReceiver(("127.0.0.1", 0), max_item_size=64)

    async def main():
        return await aio.poll(reader, timeout=0.2)

    assert asyncio.run(main()) == []


def test_waiting_on_a_notifier_leaves_the_loop_running(scratch):
    """The signal arrives, and it is sent only after the loop has ticked
    three times while the wait was awaited, so a wait that blocked the loop
    never sees it and answers False after its timeout.
    """
    notifiers = subetha.NotifierSet(scratch("notify"))
    waiter = notifiers.attach()

    async def main():
        ticks = 0

        async def tick():
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1

        async def signal_after_three_ticks():
            while ticks < 3:
                await asyncio.sleep(0.01)
            notifiers.signal()

        ticker = asyncio.create_task(tick())
        sender = asyncio.create_task(signal_after_three_ticks())
        arrived = await aio.wait(waiter, timeout=10)
        await sender
        ticker.cancel()
        return arrived, ticks

    arrived, ticks = asyncio.run(main())
    assert arrived is True, "the signal sent after three ticks of the loop never arrived"
    assert ticks >= 3, "the loop must have run other work while waiting"


def test_waiting_on_a_quiet_notifier_answers_false(scratch):
    notifiers = subetha.NotifierSet(scratch("notify"))
    waiter = notifiers.attach()

    async def main():
        began = time.monotonic()
        arrived = await aio.wait(waiter, timeout=0.2)
        return arrived, time.monotonic() - began

    arrived, took = asyncio.run(main())
    assert arrived is False
    assert took >= 0.15, "it must have waited rather than answered at once"


def test_a_notifier_wait_leaves_the_signal_for_the_caller_to_drain(scratch):
    """The awaited form matches the blocking one: neither consumes it.

    A notifier stays readable until somebody drains it, so waiting twice
    without draining answers at once the second time. That is the
    behavior the blocking `Notifier.wait` has, and the two must not
    disagree.
    """
    notifiers = subetha.NotifierSet(scratch("notify"))
    waiter = notifiers.attach()
    notifiers.signal()

    async def main():
        first = await aio.wait(waiter, timeout=5)
        again = await aio.wait(waiter, timeout=5)
        waiter.drain()
        after = await aio.wait(waiter, timeout=0.2)
        return first, again, after

    first, again, after = asyncio.run(main())
    assert first is True
    assert again is True, "an undrained signal is still there"
    assert after is False, "and draining it clears it"


def test_a_notifier_wait_refuses_a_negative_timeout(scratch):
    notifiers = subetha.NotifierSet(scratch("notify"))
    waiter = notifiers.attach()

    async def main():
        with pytest.raises(ValueError):
            await aio.wait(waiter, timeout=-1)

    asyncio.run(main())
