import logging
import os
import subprocess

logger = logging.getLogger("channel-bridge.keychain")

ENV_PREFIX = "FUSION_FACTORY_AI_"
SECURITY_BIN = "/usr/bin/security"


def env_var_for_ref(ref: str) -> str:
    # Scoped env override name: FUSION_FACTORY_AI_ + uppercased ref with every
    # non-alphanumeric run folded to an underscore. Lets headless hosts and
    # tests inject the secret without touching the keychain.
    folded = "".join(ch if ch.isalnum() else "_" for ch in ref).upper()
    return ENV_PREFIX + folded


def parse_ref(value) -> str:
    # A keychain ref is a bare non-empty service name: no scheme prefix
    # (":" covers both "keychain:" double-encoding and "://" inline URLs
    # with embedded credentials), no whitespace, no newline. Returns the
    # trimmed ref; anything else is a ValueError.
    if not isinstance(value, str):
        raise ValueError("credential ref must be a string")
    ref = value.strip()
    if not ref:
        raise ValueError("credential ref is empty")
    if "://" in ref:
        raise ValueError("credential ref looks like an inline URL, not a keychain ref")
    if ":" in ref:
        raise ValueError("credential ref must be a bare service name (no scheme prefix such as 'keychain:')")
    if any(ch.isspace() for ch in ref):
        raise ValueError("credential ref must be a bare name without whitespace")
    return ref


def resolve_secret(ref: str) -> str:
    # Resolve one keychain ref to its secret: the scoped env override wins,
    # then `security find-generic-password`. The value is never logged.
    ref = parse_ref(ref)
    env_key = env_var_for_ref(ref)
    value = os.environ.get(env_key, "")
    if value:
        logger.info("credential resolved from env override ref=%s", ref)
        return value
    proc = subprocess.run(
        [SECURITY_BIN, "find-generic-password", "-s", ref, "-w"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        logger.warning("keychain lookup failed ref=%s rc=%d", ref, proc.returncode)
        raise KeyError(f"keychain item {ref!r} not found")
    secret = proc.stdout.rstrip("\r\n")
    if not secret:
        logger.warning("keychain item empty ref=%s", ref)
        raise KeyError(f"keychain item {ref!r} is empty")
    logger.info("credential resolved from keychain ref=%s", ref)
    return secret
