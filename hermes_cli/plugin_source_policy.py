"""Process-wide trust policy for Hermes extension discovery.

Normal Hermes installations intentionally support user, project, and package
entry-point extensions. Managed runtimes can select ``bundled_only`` for only
canonical in-tree plugins, or ``trusted_installed`` to additionally permit
root-owned installed entry points. Both restricted modes exclude ambient
HERMES_HOME/project providers. The default remains unchanged.
"""

from __future__ import annotations

import os
from collections.abc import Mapping


PLUGIN_SOURCE_POLICY_ENV = "HERMES_PLUGIN_SOURCE_POLICY"
BUNDLED_ONLY = "bundled_only"
TRUSTED_INSTALLED = "trusted_installed"


def plugin_source_policy(env: Mapping[str, str] | None = None) -> str:
    """Return the normalized configured source policy."""

    source = os.environ if env is None else env
    return str(source.get(PLUGIN_SOURCE_POLICY_ENV, "") or "").strip().lower()


def bundled_only_plugin_sources(env: Mapping[str, str] | None = None) -> bool:
    """Return whether this process must ignore all non-bundled extensions.

    Unknown and unset values deliberately preserve the historical discovery
    behavior. Deployments should set the exact documented value rather than
    relying on truthiness so an accidental value cannot silently alter a
    user's local extension environment.
    """

    return plugin_source_policy(env) == BUNDLED_ONLY


def trusted_installed_plugin_sources(env: Mapping[str, str] | None = None) -> bool:
    """Return whether canonical plugins plus trusted entry points are allowed."""

    return plugin_source_policy(env) == TRUSTED_INSTALLED


def restricts_ambient_plugin_sources(env: Mapping[str, str] | None = None) -> bool:
    """Return whether HERMES_HOME/project/path-override sources are forbidden."""

    return plugin_source_policy(env) in {BUNDLED_ONLY, TRUSTED_INSTALLED}
