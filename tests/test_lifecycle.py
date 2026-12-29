import asyncio
import signal
import sys
import unittest
from unittest.mock import patch

from app.lifecycle import termination_event


class LifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_handler_requests_shutdown_and_is_removed(self):
        loop = asyncio.get_running_loop()
        previous = signal.getsignal(signal.SIGTERM)
        with patch.object(loop, "add_signal_handler") as register, patch.object(loop, "remove_signal_handler") as remove:
            with termination_event() as stopped:
                self.assertFalse(stopped.is_set())
                register.call_args.args[1]()
                self.assertTrue(stopped.is_set())
            remove.assert_called_once_with(signal.SIGTERM)
        self.assertEqual(signal.getsignal(signal.SIGTERM), previous)

    async def test_windows_fallback_and_exception_restore_previous_handler(self):
        loop = asyncio.get_running_loop()
        previous = signal.getsignal(signal.SIGTERM)
        with patch.object(loop, "add_signal_handler", side_effect=NotImplementedError):
            with self.assertRaisesRegex(RuntimeError, "simulado"):
                with termination_event() as stopped:
                    handler = signal.getsignal(signal.SIGTERM)
                    handler(signal.SIGTERM, None)
                    await asyncio.wait_for(stopped.wait(), timeout=1)
                    raise RuntimeError("simulado")
        self.assertEqual(signal.getsignal(signal.SIGTERM), previous)

    @unittest.skipIf(sys.platform == "win32", "SIGTERM real de proceso se comprueba en el runner Linux")
    async def test_process_handles_sigterm_without_abrupt_termination(self):
        code = """import asyncio
from app.lifecycle import termination_event
async def main():
    with termination_event() as stop:
        print('READY', flush=True)
        await stop.wait()
        print('CLOSED', flush=True)
asyncio.run(main())
"""
        process = await asyncio.create_subprocess_exec(sys.executable, "-B", "-c", code,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            self.assertEqual(await asyncio.wait_for(process.stdout.readline(), timeout=10), b"READY\n")
            process.send_signal(signal.SIGTERM)
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=10)
            self.assertEqual(process.returncode, 0, stderr.decode())
            self.assertIn(b"CLOSED", stdout)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
