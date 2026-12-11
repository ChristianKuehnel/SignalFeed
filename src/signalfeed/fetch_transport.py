"""HTTPS transport for fetching untrusted feeds and article links."""

from __future__ import annotations

import ipaddress
import socket
from ssl import SSLCertVerificationError
from time import monotonic
from typing import NoReturn

import httpcore
import httpx


_IPV6_TRANSITION_NETWORKS = tuple(
    ipaddress.IPv6Network(prefix) for prefix in ("64:ff9b::/96", "64:ff9b:1::/48", "2002::/16")
)


class _NoPublicAddress(httpcore.ConnectError):
    """DNS resolved, but no address passed the public network policy."""


class FetchConnectionBlocked(httpx.ConnectError):
    """Connection denied with a diagnostic safe to publish in RSS."""


def _is_public_address(host: str) -> bool:
    address = ipaddress.ip_address(host)
    if isinstance(address, ipaddress.IPv6Address):
        if address.scope_id or address.is_site_local or address.teredo:
            return False
        if any(address in network for network in _IPV6_TRANSITION_NETWORKS):
            return False
        if address.ipv4_mapped is not None:
            address = address.ipv4_mapped
    return address.is_global and not address.is_multicast and not address.is_reserved


class PublicNetworkBackend(httpcore.SyncBackend):
    def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        deadline = None if timeout is None else monotonic() + timeout
        try:
            records = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise httpcore.ConnectError("could not resolve fetch host") from exc

        addresses = dict.fromkeys(record[4][0] for record in records)
        failure = _NoPublicAddress("fetch host has no public address")
        for address in addresses:
            if not _is_public_address(address):
                continue
            remaining = None if deadline is None else deadline - monotonic()
            if remaining is not None and remaining <= 0:
                raise httpcore.ConnectTimeout("fetch connection timed out")
            try:
                # Connect to the checked numeric address. HTTP Core still uses
                # the original URL host for HTTP authority and TLS verification.
                return super().connect_tcp(address, port, remaining, local_address, socket_options)
            except httpcore.ConnectError as exc:
                failure = exc
        raise failure


_HTTP_ERRORS = (
    (httpcore.TimeoutException, httpx.TimeoutException),
    (httpcore.NetworkError, httpx.NetworkError),
    (httpcore.ProtocolError, httpx.ProtocolError),
    (httpcore.UnsupportedProtocol, httpx.UnsupportedProtocol),
)


def _raise_http_error(error: Exception, request: httpx.Request) -> NoReturn:
    if isinstance(error, _NoPublicAddress):
        raise FetchConnectionBlocked(
            "Der Host hat keine zulässige öffentliche IP-Adresse. Prüfe DNS und Feed-URL; "
            "verwende einen öffentlich erreichbaren HTTPS-Endpunkt.",
            request=request,
        ) from error
    if isinstance(error, httpcore.ConnectError) and isinstance(
        error.__cause__, SSLCertVerificationError
    ):
        raise FetchConnectionBlocked(
            "Das TLS-Zertifikat konnte nicht geprüft werden. Prüfe den Hostnamen und "
            "die Zertifikatskette des HTTPS-Servers.",
            request=request,
        ) from error
    for core_type, httpx_type in _HTTP_ERRORS:
        if isinstance(error, core_type):
            raise httpx_type(str(error), request=request) from error
    raise error


class _ResponseStream(httpx.SyncByteStream):
    def __init__(self, stream, request: httpx.Request):
        self._stream = stream
        self._request = request

    def __iter__(self):
        try:
            yield from self._stream
        except Exception as exc:
            _raise_http_error(exc, self._request)

    def close(self):
        try:
            self._stream.close()
        except Exception as exc:
            _raise_http_error(exc, self._request)


class PublicFetchTransport(httpx.BaseTransport):
    def __init__(self):
        self._pool = httpcore.ConnectionPool(
            ssl_context=httpx.create_ssl_context(trust_env=False),
            network_backend=PublicNetworkBackend(),
            max_connections=2,
            max_keepalive_connections=2,
        )

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        url = request.url
        try:
            response = self._pool.handle_request(httpcore.Request(
                request.method,
                httpcore.URL(scheme=url.raw_scheme, host=url.raw_host, port=url.port, target=url.raw_path),
                headers=request.headers.raw,
                content=request.stream,
                extensions=request.extensions,
            ))
        except Exception as exc:
            _raise_http_error(exc, request)
        return httpx.Response(
            response.status, headers=response.headers,
            stream=_ResponseStream(response.stream, request), extensions=response.extensions,
        )

    def close(self):
        self._pool.close()
