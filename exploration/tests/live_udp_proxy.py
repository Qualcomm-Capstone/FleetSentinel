"""Test-only UDP forwarding hop; tc shapes only traffic destined for MediaMTX."""
import asyncio
import sys


class Reply(asyncio.DatagramProtocol):
    def __init__(self, listener, client):
        self.listener, self.client = listener, client

    def datagram_received(self, data, address):
        self.listener.sendto(data, self.client)


class Forward(asyncio.DatagramProtocol):
    def __init__(self, destination):
        self.destination = destination
        self.peers = {}
        self.pending = {}

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, address):
        if address in self.peers:
            self.peers[address].sendto(data)
        elif address in self.pending:
            self.pending[address].append(data)
        else:
            self.pending[address] = [data]
            asyncio.create_task(self.connect(address))

    async def connect(self, address):
        transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: Reply(self.transport, address), remote_addr=self.destination)
        self.peers[address] = transport
        for data in self.pending.pop(address):
            transport.sendto(data)


async def main():
    port, destination = int(sys.argv[1]), sys.argv[2]
    await asyncio.get_running_loop().create_datagram_endpoint(
        lambda: Forward((destination, port)), local_addr=('0.0.0.0', port))
    await asyncio.Event().wait()


if __name__ == '__main__':
    asyncio.run(main())
