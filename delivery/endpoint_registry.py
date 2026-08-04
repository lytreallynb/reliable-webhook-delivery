"""Server-owned registry for approved local webhook destinations."""

from dataclasses import dataclass
import ipaddress
import socket
from urllib.parse import urlparse


@dataclass(frozen=True)
class EndpointConfig:
    """A registered outbound webhook destination."""

    key: str
    url: str
    timeout_ms: int = 750


class EndpointRegistry:
    """Resolve endpoint keys while enforcing the local-only MVP boundary."""

    def __init__(self, endpoints: list[EndpointConfig] | None = None) -> None:
        self._endpoints: dict[str, EndpointConfig] = {}
        for endpoint in endpoints or []:
            self.register(endpoint)

    def register(self, endpoint: EndpointConfig) -> None:
        if not endpoint.key or endpoint.key in self._endpoints:
            raise ValueError("Endpoint key must be non-empty and unique")
        if endpoint.timeout_ms <= 0 or endpoint.timeout_ms > 5_000:
            raise ValueError("Endpoint timeout must be between 1 and 5000 ms")
        parsed = urlparse(endpoint.url)
        if parsed.scheme not in {"http", "https"} or not parsed.hostname:
            raise ValueError("Endpoint URL must use HTTP or HTTPS")
        if parsed.username or parsed.password or parsed.fragment:
            raise ValueError("Endpoint URL cannot contain credentials or fragments")
        self._validate_loopback_host(parsed.hostname)
        self._endpoints[endpoint.key] = endpoint

    @staticmethod
    def _validate_loopback_host(hostname: str) -> None:
        if hostname == "localhost":
            return
        try:
            addresses = {
                item[4][0]
                for item in socket.getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
            }
        except socket.gaierror as exc:
            raise ValueError("Endpoint host could not be resolved") from exc
        if not addresses or any(
            not ipaddress.ip_address(address).is_loopback for address in addresses
        ):
            raise ValueError("MVP endpoints must resolve only to loopback addresses")

    def resolve(self, key: str) -> EndpointConfig:
        try:
            return self._endpoints[key]
        except KeyError as exc:
            raise KeyError(f"Unknown endpoint key: {key}") from exc

    def keys(self) -> list[str]:
        return sorted(self._endpoints)
