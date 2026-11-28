"""Local validation Pod: scrape the last finished run and delay sink responses on demand."""

import asyncio
from pathlib import Path

RESULT = Path("/tmp/validation.prom")
DELAY = Path("/tmp/insert-delay")


async def metrics(reader, writer):
    await reader.readuntil(b"\r\n\r\n")
    body = RESULT.read_bytes() if RESULT.exists() else b""
    writer.write(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nConnection: close\r\n\r\n"
        + body
    )
    await writer.drain()
    writer.close()


async def pipe(reader, writer, downstream):
    while data := await reader.read(65536):
        if downstream and DELAY.exists():
            await asyncio.sleep(2)
        writer.write(data)
        await writer.drain()


async def proxy(reader, client):
    remote = None
    tasks = []
    try:
        upstream, remote = await asyncio.open_connection("clickhouse", 8123)
        tasks = [
            asyncio.create_task(pipe(reader, remote, False)),
            asyncio.create_task(pipe(upstream, client, True)),
        ]
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        client.close()
        if remote:
            remote.close()


async def main():
    scrape = await asyncio.start_server(metrics, "0.0.0.0", 9100)
    sink = await asyncio.start_server(proxy, "0.0.0.0", 8123)
    async with scrape, sink:
        await asyncio.gather(scrape.serve_forever(), sink.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
