import asyncio
import signal
from collections.abc import Iterator
from contextlib import contextmanager

# Convierte SIGTERM en una petición de cierre y restaura el manejador al salir
@contextmanager
def termination_event() -> Iterator[asyncio.Event]:
    loop = asyncio.get_running_loop()
    stopped = asyncio.Event()
    previous = signal.getsignal(signal.SIGTERM)
    native = False
    try:
        loop.add_signal_handler(signal.SIGTERM, stopped.set)
        native = True
    except NotImplementedError:
        # Windows no implementa add_signal_handler en su event loop
        signal.signal(signal.SIGTERM, lambda signum, frame: loop.call_soon_threadsafe(stopped.set))
    try:
        yield stopped
    finally:
        if native:
            loop.remove_signal_handler(signal.SIGTERM)
        signal.signal(signal.SIGTERM, previous)
