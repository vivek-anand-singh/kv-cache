"""
Async TCP Server Module (Task 3)

This module implements the asynchronous TCP server for KV-Cache.

Students must implement:
- handle_client(): Handle a single client connection
- start(): Start the server and accept connections

Key asyncio concepts needed:
- asyncio.start_server(): Create a TCP server
- StreamReader.readline(): Read a line from client
- StreamWriter.write() / drain(): Send data to client
- Proper connection cleanup with writer.close() / wait_closed()
"""

import asyncio
import logging
from asyncio import StreamReader, StreamWriter
from typing import Optional

from ..cache.store import KVStore
from ..config.settings import settings
from ..protocol.commands import CommandType, Response
from ..protocol.parser import ProtocolParser
from ..cluster.hashing import get_primary_node, is_local_key, get_replica_node
from ..cluster.forwarder import forward_request

# Configure logging
logging.basicConfig(
    level=logging.DEBUG if settings.DEBUG else logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class KVServer:
    """
    Asynchronous TCP server for the KV-Cache service.

    This server handles multiple concurrent clients using asyncio.
    Each client connection is handled in a separate coroutine,
    allowing for high concurrency without threading.

    Features:
    - Non-blocking I/O with asyncio
    - Persistent connections (multiple commands per connection)
    - Graceful error handling and connection cleanup
    - Shared KVStore across all connections

    Usage:
        server = KVServer(host='0.0.0.0', port=7171)
        await server.start()  # Runs forever

    Attributes:
        host: Server bind address (e.g., '0.0.0.0')
        port: Server port number (e.g., 7171)
        store: The KVStore instance shared by all connections
        parser: The ProtocolParser for parsing commands
    """

    def __init__(
            self,
            host: str = None,
            port: int = None,
            store: KVStore = None,
    ):
        """
        Initialize the server.

        Args:
            host: Bind address (default from settings)
            port: Port number (default from settings)
            store: KVStore instance (creates new one if not provided)
        """
        # Get default host and port from cluster config
        default_host, default_port = settings.CLUSTER_NODES[settings.NODE_ID]
        
        self.host = host if host is not None else default_host
        self.port = port if port is not None else default_port
        self.store = store if store is not None else KVStore()
        self.parser = ProtocolParser()

        # Server state
        self._server: Optional[asyncio.Server] = None
        self._running = False
        self._connection_count = 0
        self._total_requests = 0

    async def handle_client(
            self,
            reader: StreamReader,
            writer: StreamWriter
    ) -> None:
        """
        Handle a single client connection.

        This coroutine is called for each new client connection.
        It reads commands from the client, processes them, and sends
        responses until the client disconnects or sends QUIT.

        Args:
            reader: StreamReader for reading from the client
            writer: StreamWriter for writing to the client

        Protocol flow:
            1. Read a line (command) from the client
            2. Parse the command using ProtocolParser
            3. Execute the command on the KVStore
            4. Format and send the response
            5. Repeat until QUIT or client disconnects

        Implementation requirements:
        - Get client address for logging (writer.get_extra_info('peername'))
        - Loop reading lines until empty data (disconnect) or QUIT
        - Handle decode errors gracefully
        - Always close the writer in a finally block
        - Handle ConnectionResetError and other exceptions
        """
        # === TODO START: Implement handle_client ===
        addr = writer.get_extra_info('peername')
        logger.info(f"Connection from {addr}")
        self._connection_count += 1
        
        try:
            while True:
                data = await reader.readline()
                
                if not data:
                    break
                
                try:
                    command_str = data.decode()
                except Exception as e:
                    response = Response.error("error decoding command")
                    writer.write(self.parser.format_response(response).encode())
                    await writer.drain()
                    break

                # Check for internal replication request (marked with _REPLICATE prefix)
                if command_str.startswith("_REPLICATE "):
                    actual_command_str = command_str[11:]  # Remove "_REPLICATE " prefix
                    command = self.parser.parse_request(actual_command_str)
                    self._total_requests += 1
                    await self._handle_as_replica(command, writer)
                    continue

                command = self.parser.parse_request(command_str)
                self._total_requests += 1

                if command.type == CommandType.QUIT:
                    break

                # Route to appropriate handler
                is_primary = command.key and is_local_key(command.key)

                if is_primary:
                    await self._handle_as_primary(command, command_str, writer)
                elif command.key:
                    # Not primary - always forward to primary node
                    await self._forward_to_primary(command, command_str, writer)
                else:
                    # No key (e.g., invalid command)
                    response = self._execute_command(command)
                    writer.write(self.parser.format_response(response).encode())
                    await writer.drain()

        except Exception as e:
            logger.error(f"Error handling client {addr}: {e}")
        finally:
            writer.close()
            await writer.wait_closed()
            logger.info(f"Connection closed: {addr}")

    async def _forward_to_primary(self, command, command_str: str, writer: StreamWriter) -> None:
        """Forward request to the primary node."""
        target_node = get_primary_node(command.key)
        logger.debug(f"Forwarding key '{command.key}' to node {target_node}")
        response_str = await forward_request(target_node, command_str)
        writer.write((response_str + '\n').encode())
        await writer.drain()

    async def _handle_as_primary(self, command, command_str: str, writer: StreamWriter) -> None:
        """Handle request as primary (with replication for writes)."""
        logger.debug(f"PRIMARY: key '{command.key}' on node {settings.NODE_ID}")
        response = self._execute_command(command)

        # Replicate writes to replica
        if command.type in (CommandType.PUT, CommandType.DELETE):
            replica_node = get_replica_node(command.key)
            logger.debug(f"Replicating {command.type.name} to replica node {replica_node}")
            # Mark as internal replication request with _REPLICATE prefix
            replica_command = f"_REPLICATE {command_str}"
            replica_response = await forward_request(replica_node, replica_command)
            logger.debug(f"Replica response: {replica_response}")

            if not replica_response.startswith("OK"):
                response = Response.error(f"replication failed: {replica_response}")

        writer.write(self.parser.format_response(response).encode())
        await writer.drain()

    async def _handle_as_replica(self, command, writer: StreamWriter) -> None:
        """Handle request as replica (no further replication)."""
        logger.debug(f"REPLICA: key '{command.key}' on node {settings.NODE_ID}")
        response = self._execute_command(command)
        writer.write(self.parser.format_response(response).encode())
        await writer.drain()

    def _execute_command(self, command) -> Response:
        """
        Execute a parsed command on the store.

        This is a helper method that routes commands to the appropriate
        KVStore method and returns the formatted response.

        Args:
            command: The Command object to execute

        Returns:
            Response object with the result
        """
        # === TODO START: Implement _execute_command ===
        if command.type == CommandType.GET:
            value = self.store.get(command.key)
            if value is not None:
                return Response.value_response(value)
            else:
                return Response.key_not_found()
        elif command.type == CommandType.PUT:
            self.store.put(command.key, command.value, command.ttl)
            return Response.stored()
        elif command.type == CommandType.DELETE:
            success = self.store.delete(command.key)
            if success:
                return Response.deleted()
            else:
                return Response.key_not_found()
        elif command.type == CommandType.EXISTS:
            exists = self.store.exists(command.key)
            return Response.exists_response(exists)
        else:
            return Response.error("unknown command")
        # === TODO END ===

    async def start(self) -> None:
        """
        Start the server and begin accepting connections.

        This method creates the asyncio server and runs forever
        (or until cancelled). It should be called from asyncio.run()
        or within an existing event loop.

        Implementation:
        - Use asyncio.start_server() with self.handle_client as callback
        - Log the server address when started
        - Use server.serve_forever() to run indefinitely

        Example:
            server = KVServer(port=7171)
            asyncio.run(server.start())
        """
        # === TODO START: Implement start ===
        self._server = await asyncio.start_server(
            self.handle_client,
            host=self.host,
            port=self.port
        )
        self._running = True
        addr = self._server.sockets[0].getsockname()

        logger.info(f'Serving on {addr}')

        try:
            await self._server.serve_forever()
        except asyncio.CancelledError:
            logger.info("Server is shutting down")
        finally:
            self._running = False
            self._server.close()
            await self._server.wait_closed()
        # === TODO END ===

    async def stop(self) -> None:
        """
        Stop the server gracefully.

        Closes the server and waits for it to fully shut down.
        """
        # === TODO START: Implement stop ===
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._running = False
            logger.info("Server has been stopped")
        # === TODO END ===

    def is_running(self) -> bool:
        """Check if the server is currently running."""
        return self._running

    def get_stats(self) -> dict:
        """
        Get server statistics.

        Returns:
            Dictionary with server stats including connection counts,
            request counts, and store statistics.
        """
        return {
            "running": self._running,
            "host": self.host,
            "port": self.port,
            "total_connections": self._connection_count,
            "total_requests": self._total_requests,
            "store_stats": self.store.get_stats(),
        }


async def run_server(host: str = None, port: int = None) -> None:
    """
    Convenience function to create and run the server.

    Args:
        host: Bind address (default from settings)
        port: Port number (default from settings)

    Usage:
        asyncio.run(run_server(port=7171))
    """
    server = KVServer(host=host, port=port)

    try:
        await server.start()
    except asyncio.CancelledError:
        logger.info("Server shutdown requested")
    finally:
        await server.stop()
