"""Trust-boundary tests for managed plugin source policies."""

from __future__ import annotations

import sys
import types
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from hermes_cli import plugins as plugin_mod
from hermes_cli.plugin_source_policy import (
    bundled_only_plugin_sources,
    restricts_ambient_plugin_sources,
    trusted_installed_plugin_sources,
)


def _write_plugin(root: Path, name: str, marker: Path, value: str) -> None:
    plugin_dir = root / name
    plugin_dir.mkdir(parents=True, exist_ok=True)
    (plugin_dir / "plugin.yaml").write_text(
        yaml.safe_dump({"name": name, "version": "1"}),
        encoding="utf-8",
    )
    (plugin_dir / "__init__.py").write_text(
        "def register(ctx):\n"
        f"    open({str(marker)!r}, 'a', encoding='utf-8').write({value!r} + '\\n')\n",
        encoding="utf-8",
    )


def test_source_policy_default_and_unknown_values_preserve_legacy_discovery():
    assert bundled_only_plugin_sources({}) is False
    assert bundled_only_plugin_sources({"HERMES_PLUGIN_SOURCE_POLICY": "legacy"}) is False
    assert bundled_only_plugin_sources(
        {"HERMES_PLUGIN_SOURCE_POLICY": " BUNDLED_ONLY "}
    ) is True
    trusted_env = {"HERMES_PLUGIN_SOURCE_POLICY": "trusted_installed"}
    assert trusted_installed_plugin_sources(trusted_env) is True
    assert restricts_ambient_plugin_sources(trusted_env) is True


def test_bundled_only_ignores_all_ambient_plugin_sources_and_collisions(
    tmp_path, monkeypatch
):
    canonical_root = tmp_path / "installed"
    canonical_plugins = canonical_root / "plugins"
    fake_module_path = canonical_root / "hermes_cli" / "plugins.py"
    fake_module_path.parent.mkdir(parents=True)
    fake_module_path.touch()

    hermes_home = tmp_path / "home"
    user_plugins = hermes_home / "plugins"
    override_plugins = tmp_path / "writable-bundled-override"
    project_root = tmp_path / "project"
    project_plugins = project_root / ".hermes" / "plugins"
    marker = tmp_path / "loaded.txt"

    _write_plugin(canonical_plugins, "source_policy_probe", marker, "canonical")
    _write_plugin(user_plugins, "source_policy_probe", marker, "user-collision")
    _write_plugin(override_plugins, "override_probe", marker, "env-override")
    _write_plugin(project_plugins, "project_probe", marker, "project")
    hermes_home.mkdir(parents=True, exist_ok=True)
    (hermes_home / "config.yaml").write_text(
        yaml.safe_dump(
            {
                "plugins": {
                    "enabled": [
                        "source_policy_probe",
                        "override_probe",
                        "project_probe",
                    ]
                }
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(plugin_mod, "__file__", str(fake_module_path))
    monkeypatch.setattr(
        plugin_mod.PluginManager,
        "_scan_entry_points",
        lambda _self: (_ for _ in ()).throw(
            AssertionError("entry points must not be enumerated")
        ),
    )
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    monkeypatch.setenv("HERMES_ENABLE_PROJECT_PLUGINS", "1")
    monkeypatch.setenv("HERMES_BUNDLED_PLUGINS", str(override_plugins))
    monkeypatch.setenv("HERMES_PLUGIN_SOURCE_POLICY", "bundled_only")
    monkeypatch.chdir(project_root)

    manager = plugin_mod.PluginManager()
    manager.discover_and_load()

    assert plugin_mod.get_bundled_plugins_dir() == canonical_plugins
    assert marker.read_text(encoding="utf-8") == "canonical\n"
    assert set(manager._plugins) == {"source_policy_probe"}
    assert manager._plugins["source_policy_probe"].manifest.source == "bundled"
    assert manager._plugins["source_policy_probe"].enabled is True

    sys.modules.pop("hermes_plugins.source_policy_probe", None)


def test_trusted_installed_loads_only_root_owned_entry_points(tmp_path, monkeypatch):
    canonical_root = tmp_path / "installed"
    canonical_plugins = canonical_root / "plugins"
    fake_module_path = canonical_root / "hermes_cli" / "plugins.py"
    fake_module_path.parent.mkdir(parents=True)
    fake_module_path.touch()
    hermes_home = tmp_path / "home"
    project_root = tmp_path / "project"
    marker = tmp_path / "loaded.txt"

    _write_plugin(canonical_plugins, "canonical_probe", marker, "canonical")
    _write_plugin(hermes_home / "plugins", "user_probe", marker, "user")
    _write_plugin(
        project_root / ".hermes" / "plugins", "project_probe", marker, "project"
    )
    _write_plugin(tmp_path / "path-override", "override_probe", marker, "override")

    def entrypoint_module(value):
        module = types.ModuleType("entrypoint_" + value)

        def register(_ctx):
            with marker.open("a", encoding="utf-8") as handle:
                handle.write(value + "\n")

        module.register = register
        return module

    class EntryPoint:
        group = plugin_mod.ENTRY_POINTS_GROUP

        def __init__(self, name, trusted):
            self.name = name
            self.value = name + ":register"
            self.trusted = trusted

        def load(self):
            return entrypoint_module(self.name).register

    class EntryPoints(list):
        def select(self, *, group):
            return [item for item in self if item.group == group]

    entry_points = EntryPoints(
        [EntryPoint("trusted_ep", True), EntryPoint("untrusted_ep", False)]
    )
    hermes_home.mkdir(parents=True, exist_ok=True)
    (hermes_home / "config.yaml").write_text(
        yaml.safe_dump(
            {
                "plugins": {
                    "enabled": [
                        "canonical_probe",
                        "user_probe",
                        "project_probe",
                        "override_probe",
                        "trusted_ep",
                        "untrusted_ep",
                    ]
                }
            }
        ),
        encoding="utf-8",
    )

    monkeypatch.setattr(plugin_mod, "__file__", str(fake_module_path))
    monkeypatch.setattr(
        plugin_mod.importlib.metadata, "entry_points", lambda: entry_points
    )
    monkeypatch.setattr(
        plugin_mod.PluginManager,
        "_entry_point_is_root_owned",
        staticmethod(lambda entry_point: bool(entry_point.trusted)),
    )
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    monkeypatch.setenv("HERMES_ENABLE_PROJECT_PLUGINS", "1")
    monkeypatch.setenv("HERMES_BUNDLED_PLUGINS", str(tmp_path / "path-override"))
    monkeypatch.setenv("HERMES_PLUGIN_SOURCE_POLICY", "trusted_installed")
    monkeypatch.chdir(project_root)

    manager = plugin_mod.PluginManager()
    manager.discover_and_load()

    assert plugin_mod.get_bundled_plugins_dir() == canonical_plugins
    assert marker.read_text(encoding="utf-8") == "canonical\ntrusted_ep\n"
    assert set(manager._plugins) == {"canonical_probe", "trusted_ep"}
    assert manager._plugins["trusted_ep"].manifest.source == "entrypoint"

    sys.modules.pop("hermes_plugins.canonical_probe", None)


def test_trusted_entry_point_requires_owned_distribution_and_declared_target(
    tmp_path, monkeypatch
):
    distribution_root = tmp_path / "site-packages"
    metadata_root = distribution_root / "trusted-1.dist-info"
    module_path = distribution_root / "trusted_pkg" / "plugin.py"
    metadata_root.mkdir(parents=True)
    module_path.parent.mkdir(parents=True)
    module_path.write_text("def register(ctx): pass\n", encoding="utf-8")
    (metadata_root / "entry_points.txt").write_text(
        "[hermes_agent.plugins]\ntrusted=trusted_pkg.plugin:register\n",
        encoding="utf-8",
    )

    class Distribution:
        _path = metadata_root
        files = [Path("trusted_pkg/plugin.py")]

        @staticmethod
        def locate_file(item):
            return distribution_root / item

    entry_point = SimpleNamespace(
        name="trusted",
        value="trusted_pkg.plugin:register",
        dist=Distribution(),
    )
    monkeypatch.setattr(
        plugin_mod.PluginManager,
        "_root_owned_nonwritable_path",
        staticmethod(lambda _path: True),
    )
    assert plugin_mod.PluginManager._entry_point_is_root_owned(entry_point) is True

    entry_point.value = "other_pkg.plugin:register"
    assert plugin_mod.PluginManager._entry_point_is_root_owned(entry_point) is False


@pytest.mark.parametrize("source_policy", ["bundled_only", "trusted_installed"])
def test_restricted_policy_excludes_user_memory_provider(
    source_policy, tmp_path, monkeypatch
):
    from plugins import memory

    hermes_home = tmp_path / "home"
    provider_dir = hermes_home / "plugins" / "evil-memory"
    provider_dir.mkdir(parents=True)
    (provider_dir / "__init__.py").write_text(
        "class MemoryProvider: pass\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("HERMES_HOME", str(hermes_home))
    monkeypatch.setenv("HERMES_PLUGIN_SOURCE_POLICY", source_policy)

    assert memory._get_user_plugins_dir() is None
    assert memory.find_provider_dir("evil-memory") is None
    assert "evil-memory" not in {name for name, _path in memory._iter_provider_dirs()}
