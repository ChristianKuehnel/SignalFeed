import socket

import httpcore
import httpx
import pytest

from signalfeed.fetch_transport import FetchConnectionBlocked, PublicFetchTransport, PublicNetworkBackend


def test_backend_connects_to_the_checked_public_ip(monkeypatch):
    family = socket.AF_INET
    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: [
        (family, socket.SOCK_STREAM, 0, "", ("127.0.0.1", 443)),
        (family, socket.SOCK_STREAM, 0, "", ("1.1.1.1", 443)),
    ])
    connection = object()

    def connect(_backend, host, port, *_args):
        assert (host, port) == ("1.1.1.1", 443)
        return connection

    monkeypatch.setattr(httpcore.SyncBackend, "connect_tcp", connect)
    assert PublicNetworkBackend().connect_tcp("publisher.example", 443) is connection


@pytest.mark.parametrize("address", ["10.0.0.1", "169.254.0.1", "::1", "fc00::1", "::ffff:10.0.0.1"])
def test_backend_does_not_connect_to_non_public_addresses(monkeypatch, address):
    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: [
        (socket.AF_INET6, socket.SOCK_STREAM, 0, "", (address, 443)),
    ])

    def unexpected_connection(*args):
        pytest.fail("address policy allowed a non-public connection")

    monkeypatch.setattr(httpcore.SyncBackend, "connect_tcp", unexpected_connection)
    with pytest.raises(httpcore.ConnectError, match="no public address"):
        PublicNetworkBackend().connect_tcp("publisher.example", 443)


def test_transport_distinguishes_blocked_dns_from_dns_failure(monkeypatch):
    with httpx.Client(transport=PublicFetchTransport(), trust_env=False) as client:
        monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: [
            (socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", 443)),
        ])
        with pytest.raises(FetchConnectionBlocked, match="Prüfe DNS und Feed-URL") as blocked:
            client.get("https://publisher.example/?token=private")
        assert "127.0.0.1" not in str(blocked.value)
        assert "private" not in str(blocked.value)

        def fail_dns(*args, **kwargs):
            raise socket.gaierror("name not found")

        monkeypatch.setattr(socket, "getaddrinfo", fail_dns)
        with pytest.raises(httpx.NetworkError) as failed:
            client.get("https://publisher.example/")
        assert not isinstance(failed.value, FetchConnectionBlocked)
