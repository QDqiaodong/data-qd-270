import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from batch_read import BatchReader, SQLiteCatalog


async def main():
    with TemporaryDirectory() as tmp:
        backend = SQLiteCatalog(Path(tmp) / 'catalog.sqlite')
        backend.put('image', b'bytes')
        reader = BatchReader(backend.fetch, max_keys=2)
        requests = [reader.submit(key) for key in ('image', 'image', 'absent')]
        print('Backend batch:', reader.dispatch())
        print('Caller results:', await asyncio.gather(*requests))


if __name__ == '__main__':
    asyncio.run(main())
