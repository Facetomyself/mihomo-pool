"""完全离线：内存协程、标准输入输出子进程与命令行 mock。"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from mihomo_pool import Pool, PoolError, Response, call, batch


def _stub():
    if "-fail-start" in sys.argv:
        return
    # 握手前写满传统管道缓冲，验证客户端持续读取 stderr。
    sys.stderr.write("x" * 200000)
    sys.stderr.flush()
    print(json.dumps({"kind": "hello", "data": {"protocol": 1}}), flush=True)
    for line in sys.stdin:
        req = json.loads(line)
        if req.get("op") == "close" or req.get("url") == "exit":
            return
        if req.get("url") == "never":
            continue
        print(json.dumps({"id": req["id"], "ok": True, "tag": "X" * 80000}), flush=True)


class TestWindow(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.pool = Pool(binary=__file__, workers=3)

    async def test_imap_bounded_completion_and_close(self):
        seen = []
        active = set()
        gates = [asyncio.Event() for _ in range(4)]

        def source():
            for i in range(1000000):
                seen.append(i)
                yield str(i)

        async def get(url):
            active.add(url)
            try:
                await gates[int(url)].wait()
                return Response(True, tag=url)
            finally:
                active.remove(url)

        self.pool.get = get
        it = self.pool.imap(source())
        gates[2].set()
        first = await asyncio.wait_for(it.__anext__(), 1)
        self.assertEqual(first.tag, "2")
        self.assertEqual(seen, [0, 1, 2])
        gates[3].set()
        second = await asyncio.wait_for(it.__anext__(), 1)
        self.assertEqual(second.tag, "3")
        self.assertEqual(len(seen), 4)
        await it.aclose()
        self.assertFalse(active)

    async def test_async_source_does_not_stall_output(self):
        stopped = asyncio.Event()

        async def source():
            yield "first"
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()

        async def get(url):
            return Response(True, tag=url)

        self.pool.get = get
        it = self.pool.imap(source())
        self.assertEqual((await asyncio.wait_for(it.__anext__(), 1)).tag, "first")
        await it.aclose()
        self.assertTrue(stopped.is_set())

    async def test_map_order_and_window(self):
        active = high = started = 0
        release = asyncio.Event()

        async def get(url):
            nonlocal active, high, started
            started += 1
            active += 1
            high = max(high, active)
            try:
                if url == "0":
                    await release.wait()
                else:
                    await asyncio.sleep(0)
                    release.set()
                return Response(True, tag=url)
            finally:
                active -= 1

        def source():
            for i in range(100):
                self.assertLess(i - started, 4)
                yield str(i)

        self.pool.get = get
        results = await self.pool.map(source(), concurrency=4)
        self.assertEqual([x.tag for x in results], list(map(str, range(100))))
        self.assertEqual(high, 4)
        self.assertEqual(await self.pool.map([]), [])

    async def test_gather_exceptions_and_source_failure(self):
        async def error():
            raise ValueError("stop")

        result = await self.pool.gather([error()], return_exceptions=True)
        self.assertIsInstance(result[0], ValueError)

        def source():
            yield "never"
            raise ValueError("source failed")

        async def get(url):
            await asyncio.Event().wait()

        self.pool.get = get
        with self.assertRaisesRegex(ValueError, "source failed"):
            await self.pool.map(source())

    async def test_cancel_or_timeout_during_send(self):
        entered = asyncio.Event()

        async def send(_):
            entered.set()
            await asyncio.Event().wait()

        self.pool._send = send
        task = asyncio.create_task(self.pool.get("x"))
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.pool._pending)
        with self.assertRaisesRegex(PoolError, "超时"):
            await self.pool._call({}, timeout=0.01)
        self.assertFalse(self.pool._pending)


class TestPipe(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_cancel_exit_and_large_frames(self):
        async with Pool(binary=__file__, startup_timeout=3) as pool:
            with self.assertRaisesRegex(PoolError, "超时"):
                await pool._call({"url": "never"}, timeout=0.02)
            self.assertFalse(pool._pending)
            self.assertEqual(len((await pool.get("ok")).tag), 80000)
            task = asyncio.create_task(pool.map(["never"] * 10, concurrency=2))
            for _ in range(100):
                if len(pool._pending) == 2:
                    break
                await asyncio.sleep(0)
            self.assertEqual(len(pool._pending), 2)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertFalse(pool._pending)
            errors = await asyncio.wait_for(pool.gather(
                [pool.get("never"), pool.get("exit")], return_exceptions=True), 2)
            self.assertTrue(all(isinstance(err, PoolError) for err in errors))
            self.assertFalse(pool._pending)
            with self.assertRaises(PoolError):
                await asyncio.wait_for(pool.get("again"), 1)
            self.assertFalse(pool._pending)

    async def test_exit_before_hello(self):
        pool = Pool(binary=__file__, extra_args=["-fail-start"])
        with self.assertRaisesRegex(PoolError, "退出"):
            await asyncio.wait_for(pool.start(), 2)
        self.assertFalse(pool._pending)
        self.assertIsNone(pool._proc)

    async def test_close_pending(self):
        pool = await Pool(binary=__file__).start()
        task = asyncio.create_task(pool.get("never"))
        await asyncio.sleep(0)
        await pool.aclose()
        with self.assertRaises(PoolError):
            await task
        self.assertFalse(pool._pending)


class TestFileOptions(unittest.TestCase):
    def test_paths_only(self):
        opts = dict(binary=__file__, ready_file="a b", sub_file="b", secret_file="c")
        commands = [Pool(**opts)._build_cmd()]
        with patch("mihomo_pool.client.subprocess.run") as run:
            run.return_value.stdout = b'{"ok":true}'
            call("url", **opts)
            commands.append(run.call_args.args[0])
            run.return_value.stdout = b'[{"ok":true}]'
            batch([{"url": "url"}], **opts)
            commands.append(run.call_args.args[0])
            run.return_value.stdout = b'{"ok":false,"error":"invalid file"}'
            with self.assertRaisesRegex(PoolError, "invalid file"):
                batch([], **opts)
        for cmd in commands:
            for flag, path in (("-ready-file", "a b"), ("-secret-file", "c"), ("-sub-file", "b")):
                self.assertEqual(cmd[cmd.index(flag) + 1], path)
            self.assertNotIn("-secret", cmd)
            self.assertNotIn("-sub", cmd)
        with self.assertRaises(PoolError):
            Pool(**opts, subscription="conflict")

    def test_sync_context(self):
        with Pool(binary=__file__) as pool:
            self.assertTrue(pool.get_sync("ok").ok)


if __name__ == "__main__":
    if "serve" in sys.argv:
        _stub()
    else:
        unittest.main()
