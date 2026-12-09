"""The address the web server and the gateway answer on."""
import os
from pathlib import Path
from typing import Optional

LOOPBACK = 'localhost'
# Tornado binds every IPv4 and IPv6 address for an empty address.
EVERY_INTERFACE = ''
ADDRESS_ENV_VAR = 'MAGE_LISTEN_ADDRESS'
# Set by the MageML image; the files are Docker's and Podman's.
CONTAINER_ENV_VAR = 'MAGE_CONTAINER'
CONTAINER_MARKERS = ('/.dockerenv', '/run/.containerenv')


def in_container() -> bool:
    return (
        os.getenv(CONTAINER_ENV_VAR) == '1'
        or bool(os.getenv('KUBERNETES_SERVICE_HOST'))
        or any(Path(marker).exists() for marker in CONTAINER_MARKERS)
    )


def listen_host(host: Optional[str] = None) -> str:
    """
    `--host` when given, else MAGE_LISTEN_ADDRESS, else every interface in a container (its
    port publishing decides who reaches the server), else localhost: this machine only.
    """
    if host:
        return host
    configured = os.getenv(ADDRESS_ENV_VAR)
    if configured:
        return configured
    return EVERY_INTERFACE if in_container() else LOOPBACK


def is_loopback(host: str) -> bool:
    return host in (LOOPBACK, '127.0.0.1', '::1')


def reach_message(host: str, port: int) -> str:
    if is_loopback(host):
        return (
            f'MageML answers on this machine only ({host}:{port}). To answer other machines, '
            f'start it with --host 0.0.0.0 or set {ADDRESS_ENV_VAR}.'
        )
    shown = host or 'every network interface'
    return f'MageML answers on {shown}, port {port}.'
