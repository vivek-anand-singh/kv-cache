"""
Request Forwarder Module

Forwards requests to other nodes in the cluster when the current node
is not the primary for a given key.
"""

import asyncio
import logging
from typing import Optional

from ..config.settings import settings

logger = logging.getLogger(__name__)


async def forward_request(node_id: int, command: str) -> str:
    """
    Forward a command to another node and return the response.

    Args:
        node_id: The target node ID to forward to
        command: The raw command string (e.g., "PUT key value\n")

    Returns:
        The response string from the target node
    """
    # Get target node address
    host, port = settings.CLUSTER_NODES[node_id]

    logger.debug(f"Forwarding to node {node_id} at {host}:{port}: {command.strip()}")

    try:
        # Connect to target node
        reader, writer = await asyncio.open_connection(host, port)

        try:
            # Send the command (ensure it ends with newline)
            if not command.endswith('\n'):
                command += '\n'
            writer.write(command.encode())
            await writer.drain()

            # Read the response
            response = await reader.readline()
            response_str = response.decode().strip()

            logger.debug(f"Response from node {node_id}: {response_str}")
            return response_str

        finally:
            # Close the connection
            writer.close()
            await writer.wait_closed()

    except ConnectionRefusedError:
        logger.error(f"Connection refused to node {node_id} at {host}:{port}")
        return "ERROR connection refused"
    except asyncio.TimeoutError:
        logger.error(f"Timeout connecting to node {node_id} at {host}:{port}")
        return "ERROR timeout"
    except Exception as e:
        logger.error(f"Error forwarding to node {node_id}: {e}")
        return f"ERROR {str(e)}"
