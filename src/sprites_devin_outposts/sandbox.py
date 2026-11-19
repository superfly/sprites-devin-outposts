"""What runs inside a session's Sprite, and how a session maps onto one.

Every session gets one Sprite, ``<prefix><session id>``, forked from a
checkpoint of a template Sprite that already holds ``devin-remote`` and
whatever ``TEMPLATE_SETUP`` installs. A suspended session keeps its Sprite,
so a resume finds its checkouts, uncommitted work and worker state where it
left them.

``devin-remote serve`` runs as the Sprite service ``devin-remote`` through
``LAUNCH_SCRIPT``, which follows the spawn contract in
https://docs.devin.ai/cloud/outposts/reference#spawn-contract. The connect
token reaches the Sprite as a file, never in the service definition, which
the Sprites API returns to anyone who can read the Sprite.
"""

import hashlib
import ipaddress
import logging
import re
from typing import Any
from urllib.parse import urlsplit

from .devin import NetworkPolicy

logger = logging.getLogger(__name__)

SERVICE = "devin-remote"
HOME = "/home/sprite"
# The directory devin-remote runs in. Sessions check repositories out under
# its repos/ subdirectory.
WORKDIR = f"{HOME}/outpost"
# The worker data directory: per-session state under sessions/<id>, and the
# devin-remote binaries under cache/.
DATA_DIR = f"{HOME}/.devin/worker"
LAUNCH_PATH = f"{HOME}/.devin/outpost/launch.sh"
DEFAULT_GATEWAY_URL = "wss://outpost-gateway.devin.ai"

# Hosts every worker needs whatever its session's policy says.
INFRASTRUCTURE_HOSTS = ("api.devin.ai",)

# Runs as the service. Its inputs arrive as OUTPOST_* variables, and it
# hands devin-remote a clean environment: the agent's shell inherits it.
LAUNCH_SCRIPT = r"""#!/bin/bash
set -euo pipefail
session=$OUTPOST_SESSION_ID
state="$DEVIN_DATA_DIR/sessions/$session"
cache="$DEVIN_DATA_DIR/cache"
mkdir -p "$state" "$cache" "$OUTPOST_WORKDIR"

case "$(uname -m)" in
  x86_64) platform=linux_x64 ;;
  aarch64 | arm64) platform=linux_arm64 ;;
  *) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac
sha=${OUTPOST_REMOTE_SHA:-}
if [ -z "$sha" ]; then
  sha=$(curl -fsSL --retry 3 "$OUTPOST_STATIC_BASE_URL/latest_$platform")
fi
bin="$cache/devin-remote_${sha}_$platform"
if [ ! -x "$bin" ]; then
  tmp=$(mktemp "$bin.XXXXXX")
  curl -fsSL --retry 3 "$OUTPOST_STATIC_BASE_URL/devin-remote_${sha}_$platform" -o "$tmp"
  want=$(curl -fsSL --retry 3 "$OUTPOST_STATIC_BASE_URL/devin-remote_${sha}_$platform.sha256" | cut -d' ' -f1)
  echo "$want  $tmp" | sha256sum -c --quiet
  chmod 755 "$tmp"
  mv -f "$tmp" "$bin"
fi

gateway=$(cat "$state/gateway_url")
token=$(cat "$state/connect_token")
cd "$OUTPOST_WORKDIR"

# Keep basic system variables, and the CA bundle variables a restricted
# network policy sets (SSL_CERT_FILE and the like, pointing into
# /.fly/run/egress): its proxy re-signs TLS, and devin-remote and the
# agent's tools must trust it.
for name in $(compgen -e); do
  case "$name" in
    PATH | HOME | USER | LOGNAME | LANG | LC_ALL | TZ | TMPDIR) continue ;;
  esac
  case "${!name}" in
    /.fly/run/egress/*) continue ;;
  esac
  unset "$name" 2>/dev/null || true
done
export USER=sprite LOGNAME=sprite TMPDIR=${TMPDIR:-/tmp}
export DEVIN_OUTPOST_GATEWAY_URL=$gateway
export DEVIN_OUTPOST_CONNECT_TOKEN=$token
export DEVIN_OUTPOST_SESSION_ID=$session
export DEVIN_REMOTE_STATE_DIR=$state
unset token gateway
exec "$bin" serve
"""

# Writes a session's launch inputs as the Sprite's user. The values arrive
# in the exec's environment, which the Sprite does not store. (Files written
# through the filesystem API belong to root.)
WRITE_INPUTS = r"""set -euo pipefail
umask 077
mkdir -p "$STATE_DIR" "$(dirname "$LAUNCH_PATH")"
printf '%s' "$GATEWAY_URL" > "$STATE_DIR/gateway_url"
printf '%s' "$CONNECT_TOKEN" > "$STATE_DIR/connect_token"
printf '%s' "$LAUNCH_SCRIPT" > "$LAUNCH_PATH"
"""

# Prepares the template once, before its checkpoint. Downloading the latest
# binary here saves every session the 90 MB download.
TEMPLATE_PREPARE = r"""set -euo pipefail
mkdir -p "$OUTPOST_WORKDIR/repos" "$DEVIN_DATA_DIR/cache"
case "$(uname -m)" in
  x86_64) platform=linux_x64 ;;
  *) platform=linux_arm64 ;;
esac
sha=$(curl -fsSL --retry 3 "$OUTPOST_STATIC_BASE_URL/latest_$platform")
bin="$DEVIN_DATA_DIR/cache/devin-remote_${sha}_$platform"
curl -fsSL --retry 3 "$OUTPOST_STATIC_BASE_URL/devin-remote_${sha}_$platform" -o "$bin.tmp"
want=$(curl -fsSL --retry 3 "$OUTPOST_STATIC_BASE_URL/devin-remote_${sha}_$platform.sha256" | cut -d' ' -f1)
echo "$want  $bin.tmp" | sha256sum -c --quiet
chmod 755 "$bin.tmp" && mv -f "$bin.tmp" "$bin"
"""


def sprite_name(prefix: str, session_id: str) -> str:
    """A valid Sprite name for the session: lowercase, at most 64 bytes, no
    ``--``. Long ids are shortened with a hash so names stay unique."""
    slug = re.sub(r"-{2,}", "-", re.sub(r"[^a-z0-9-]+", "-", session_id.lower())).strip(
        "-"
    )
    if not slug:
        raise ValueError(f"cannot derive a Sprite name from {session_id!r}")
    room = 64 - len(prefix)
    if len(slug) > room:
        digest = hashlib.sha256(session_id.encode()).hexdigest()[:8]
        slug = f"{slug[: room - 9].rstrip('-')}-{digest}"
    return f"{prefix}{slug}"


def template_checkpoint_id(setup: str) -> str:
    """The template checkpoint for this setup. A new TEMPLATE_SETUP makes a
    new checkpoint; Sprites forked from the old one keep working."""
    digest = hashlib.sha256((TEMPLATE_PREPARE + "\0" + setup).encode()).hexdigest()[:12]
    return f"outpost-template-{digest}"


def service_definition(
    session_id: str, remote_binary_sha: str | None, static_base_url: str
) -> dict[str, Any]:
    return {
        "description": f"Devin Outposts worker for session {session_id}",
        "process": {
            "argv": ["bash", LAUNCH_PATH],
            "cwd": HOME,
            "env": {
                "OUTPOST_SESSION_ID": session_id,
                "OUTPOST_REMOTE_SHA": remote_binary_sha or "",
                "OUTPOST_STATIC_BASE_URL": static_base_url.rstrip("/"),
                "OUTPOST_WORKDIR": WORKDIR,
                "DEVIN_DATA_DIR": DATA_DIR,
            },
        },
        # devin-remote exits 0 when its session sleeps or ends. Restart it
        # only when it fails.
        "restart": "on-failure",
    }


def network_rules(
    policy: NetworkPolicy, *, gateway_url: str, static_base_url: str
) -> list[dict[str, Any]] | None:
    """A session's network policy as Sprites network rules, or None for
    unrestricted egress.

    Destinations Sprites cannot express as written fail closed: they are
    dropped or enforced narrower, never wider.

    - A hostname becomes a domain rule. Sprites matches ``*`` only as a
      whole leading label (``*.example.com``) or alone; other globs are
      dropped. Domain rules cover DNS, HTTP and HTTPS.
    - An IPv4 address or CIDR becomes TCP rules on ports 443 and 80, since a
      Sprites address rule names one protocol and port.
    - IPv6 destinations are dropped: Sprites address rules are IPv4 only.

    The gateway, the binary download host and the Devin API are always
    allowed, or no restricted session could start.
    """
    if not policy.enabled:
        return None
    hosts: list[str] = []
    for url in (gateway_url, static_base_url):
        host = urlsplit(url).hostname
        if host:
            hosts.append(host)
    hosts.extend(INFRASTRUCTURE_HOSTS)

    rules: list[dict[str, Any]] = []
    seen: set[str] = set()

    def add_domain(domain: str) -> None:
        if domain not in seen:
            seen.add(domain)
            rules.append({"domain": domain, "action": "allow"})

    for host in hosts:
        add_domain(host.lower())

    for destination in policy.allow:
        if "hostname" in destination:
            domain = _domain(str(destination["hostname"]))
            if domain is None:
                logger.warning(
                    "cannot enforce hostname %r; it stays blocked", destination
                )
            else:
                add_domain(domain)
        elif "ipv4" in destination:
            try:
                network = ipaddress.IPv4Network(str(destination["ipv4"]), strict=False)
            except ValueError:
                logger.warning(
                    "invalid ipv4 destination %r; it stays blocked", destination
                )
                continue
            address = (
                str(network.network_address)
                if network.prefixlen == 32
                else str(network)
            )
            for port in (443, 80):
                rule = {"address": address, "protocol": "tcp", "port": port}
                if rule not in rules:
                    rules.append(rule)
        else:
            logger.warning(
                "cannot enforce destination %r; it stays blocked", destination
            )
    return rules


_LABEL = re.compile(r"\A[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\Z")


def _domain(hostname: str) -> str | None:
    name = hostname.strip().lower().removesuffix(".")
    if name == "*":
        return name
    labels = name.split(".")
    if labels[0] == "*":
        labels = labels[1:]
    if not labels or not all(_LABEL.match(label) for label in labels):
        return None
    try:
        ipaddress.ip_address(name)
        return None
    except ValueError:
        pass
    return name
