# Batched catalog reads

In one asyncio loop, callers `submit(key)` and receive distinct futures. The loop owner calls `dispatch()` to look up at most the configured number of distinct live keys through a synchronous backend and resolve each participating future independently. Cancellation drops that caller without cancelling a duplicate's lookup. Backend omissions return `None`, and backend errors fail only futures selected for that batch. Pending keys keep first-submission order. No result is retained across dispatches.

`SQLiteCatalog` provides a real local keyed backend via one SELECT per dispatch. Set the configured key ceiling within the backend's bind limit. Dispatch executes the synchronous fetch on the loop thread, intended for bounded local reads. The demo uses synthetic catalog entries and a temporary database.

Python 3.9+ using the standard library. Run locally with:

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -m unittest -v
.venv/bin/python demo.py
```

```text
Backend batch: ('image', 'absent')
Caller results: [b'bytes', b'bytes', None]
```
