from __future__ import annotations

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass

from .errors import ConfigurationError

_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off"})
_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})


# repr = False prevents dataclass from auto gen a __repr__ that would expose _value in logs
@dataclass(frozen=True, slots=True, repr=False)
class SecretStr:
    _value: str

    def get_secret_value(self) -> str:
        # forces an explicit call to exact driver so secret usage is apparent
        return self._value

    def __repr__(self) -> str:
        # Protect against accidental secret exposure in exception tracebacks or debug output.
        return "SecretStr('***')"

    def __str__(self) -> str:
        # Prevent string formatting from writing credentials to logs.
        return "***"

    def __bool__(self) -> bool:
        return bool(self._value)


# wrapping env lookups with shared prefix and strictly typed parsers
class EnvReader:
    def __init__(
        self,
        env: Mapping[str, str] | None = None,
        *,
        prefix: str = "ARGUS_",
    ) -> None:
        # default to os.environ if no env is provided
        self._env: Mapping[str, str] = os.environ if env is None else env
        self._prefix = prefix

    def _key(self, name: str) -> str:
        # normalises uppercase keys to one namespace to prevent collisions
        return f"{self._prefix}{name.upper()}"

    def _raw(self, name: str) -> str | None:
        raw = self._env.get(self._key(name))
        # treating blank strings as unset
        if raw is None or raw.strip() == "":
            return None
        return raw.strip()

    def require_str(self, name: str) -> str:
        value = self._raw(name)
        if value is None:
            raise ConfigurationError(
                f"Missing required environment variable: {self._key(name)}",
                details={"env_var": self._key(name)},
            )
        return value

    def get_str(self, name: str, default: str) -> str:
        value = self._raw(name)
        return default if value is None else value

    def get_int(self, name: str, default: int, *, min_value: int | None = None) -> int:
        raw = self._raw(name)
        if raw is None:
            value = default
        else:
            try:
                value = int(raw)
            except ValueError as exc:
                raise ConfigurationError(
                    f"Invalid integer for {self._key(name)}",
                    details={"env_var": self._key(name), "value": raw},
                ) from exc

        # Enforce bounds (e.g., pool_size >= 1) even on defaults so misconfigurations fail at boot.
        if min_value is not None and value < min_value:
            raise ConfigurationError(
                f"{self._key(name)} must be >= {min_value}",
                details={"env_var": self._key(name), "value": value, "min_value": min_value},
            )
        return value

    def get_float(self, name: str, default: float, *, min_value: float | None = None) -> float:
        raw = self._raw(name)
        if raw is None:
            value = default
        else:
            try:
                value = float(raw)
            except ValueError as exc:
                raise ConfigurationError(
                    f"Invalid float for {self._key(name)}",
                    details={"env_var": self._key(name), "value": raw},
                ) from exc
        if not math.isfinite(value):
            raise ConfigurationError(
                f"{self._key(name)} must be a finite float",
                details={"env_var": self._key(name), "value": raw},
            )
        if min_value is not None and value < min_value:
            raise ConfigurationError(
                f"{self._key(name)} must be >= {min_value}",
                details={"env_var": self._key(name), "value": value, "min_value": min_value},
            )
        return value

    def get_optional_bool(self, name: str) -> bool | None:
        raw = self._raw(name)
        if raw is None:
            return None
        return self.get_bool(name, False)

    def get_bool(self, name: str, default: bool) -> bool:
        raw = self._raw(name)
        if raw is None:
            return default
        normalised = raw.lower()
        if normalised in _TRUE_VALUES:
            return True
        if normalised in _FALSE_VALUES:
            return False
        # Reject ambiguous boolean values explicitly.
        raise ConfigurationError(
            f"Invalid Boolean for {self._key(name)}",
            details={"env_var": self._key(name), "value": raw},
        )

    def require_secret(self, name: str) -> SecretStr:
        # only log the variable name and not secret values
        return SecretStr(self.require_str(name))

    def get_secret(self, name: str, default: str = "") -> SecretStr:
        return SecretStr(self.get_str(name, default))


@dataclass(frozen=True, slots=True)
class CoreSettings:
    # Emitted in structured logs and metrics so multi-service dashboards can isolate telemetry per service/env.
    service_name: str = "argus-forge"
    environment: str = "development"
    log_level: str = "INFO"
    # Baseline timeout ensures no downstream network/DB call ever defaults to waiting forever.
    default_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        normalized_level = self.log_level.upper()
        if normalized_level not in _VALID_LOG_LEVELS:
            raise ConfigurationError(
                f"Unsupported log_level: {self.log_level!r}",
                details={"log_level": self.log_level},
            )
        # Normalize casing so logging setup doesn't have to handle "info" vs "INFO".
        object.__setattr__(self, "log_level", normalized_level)
        if not math.isfinite(self.default_timeout_seconds) or self.default_timeout_seconds <= 0:
            raise ConfigurationError(
                "default_timeout_seconds must be a finite number > 0",
                details={"default_timeout_seconds": self.default_timeout_seconds},
            )

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        prefix: str = "ARGUS_",
    ) -> CoreSettings:
        reader = EnvReader(env, prefix=prefix)
        return cls(
            service_name=reader.get_str("SERVICE_NAME", "argus-forge"),
            environment=reader.get_str("ENVIRONMENT", "development"),
            log_level=reader.get_str("LOG_LEVEL", "INFO"),
            default_timeout_seconds=reader.get_float("DEFAULT_TIMEOUT_SECONDS", 30.0, min_value=0.001),
        )


__all__ = [
    "CoreSettings",
    "EnvReader",
    "SecretStr",
]
