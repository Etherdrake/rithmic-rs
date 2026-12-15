# rithmic-rs-python

PyO3/maturin bindings for [`rithmic-rs`](../), kept in a separate crate so
the core library stays free of Python dependencies and `unsafe` glue.

```sh
cd rithmic-rs-python
maturin develop --release
```

The Python package is importable as `rithmic_rs`:

```python
import asyncio
import rithmic_rs

async def main():
    client = rithmic_rs.RithmicClient.from_env("demo")
    client.register_callback("ticker", print)
    client.register_callback("order", print)
    await client.login()
    await client.subscribe("ESZ6", "CME", rithmic_rs.MarketData.LAST_TRADE | rithmic_rs.MarketData.BBO)
    positions = await client.list_positions()
    print(positions)
    await client.disconnect()

asyncio.run(main())
```

The Rust extension exposes blocking methods that release the GIL; the Python
shim in `python/rithmic_rs/__init__.py` wraps them with `asyncio.to_thread` so
the same client is safe to call from an asyncio application without blocking
the event loop. Callbacks are delivered through
`loop.call_soon_threadsafe` when an event loop is bound (the wrapper binds the
running loop automatically).
