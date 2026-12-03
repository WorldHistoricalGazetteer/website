#!/usr/bin/env python3
"""Take dataset/collection tilesets out of service, reversibly. Runs on the tile host.

    quarantine_tilesets.py quarantine --tiles-dir ~/tiles KEY... [--max N] [--apply]
    quarantine_tilesets.py restore --tiles-dir ~/tiles MANIFEST [--apply]

Without ``--apply`` nothing is changed. Nothing is deleted: files move to
``<tiles-dir>/quarantine/<stamp>/`` beside a ``manifest.json`` that ``restore`` reads.
The tileserver keeps serving what it has loaded until it is restarted.
Standard library only (the host has no project environment).
"""
import argparse
import json
import os
import re
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

KEY_RE = re.compile(r"^(datasets|collections|whg)-\d+$")


def _config_path(tiles_dir):
    return tiles_dir / "configs" / "config.json"


def _read_config(tiles_dir):
    config = json.loads(_config_path(tiles_dir).read_text(encoding="utf-8"))
    if not isinstance(config.get("data"), dict):
        raise SystemExit("config.json has no 'data' object; refusing to touch it")
    return config


def _write_json(path, payload, mode_from=None):
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    if mode_from is not None:
        shutil.copymode(mode_from, tmp)
    os.replace(tmp, path)


def _write_config(tiles_dir, config):
    path = _config_path(tiles_dir)
    _write_json(path, config, mode_from=path)


def _mbtiles(tiles_dir, rel):
    root = (tiles_dir / "tiles").resolve()
    path = (root / rel).resolve()
    if root not in path.parents:
        raise SystemExit(f"mbtiles path escapes the tiles directory: {rel}")
    return path


def quarantine(tiles_dir, keys, apply=False, max_keys=None):
    bad = [k for k in keys if not KEY_RE.match(k)]
    if bad:
        raise SystemExit(f"refusing keys that are not dataset/collection tilesets: {bad}")
    config = _read_config(tiles_dir)
    found = [k for k in dict.fromkeys(keys) if k in config["data"]]
    for key in dict.fromkeys(keys):
        if key not in config["data"]:
            print(f"not registered, nothing to do: {key}")
    if max_keys is not None and len(found) > max_keys:
        raise SystemExit(f"{len(found)} tilesets to quarantine exceeds --max {max_keys}; nothing changed. "
                         "Check the list, then run by hand with a higher --max.")
    if not found:
        return None
    for key in found:
        print(f"{'quarantining' if apply else 'would quarantine'}: {key} -> {config['data'][key].get('mbtiles')}")
    if not apply:
        return None

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    dest = tiles_dir / "quarantine" / stamp
    dest.mkdir(parents=True)
    entries = {k: config["data"].pop(k) for k in found}
    still_used = {e.get("mbtiles") for e in config["data"].values() if isinstance(e, dict)}
    manifest = dest / "manifest.json"
    _write_json(manifest, {"entries": entries})
    # Deregister before moving: tileserver-gl will not start with an entry whose file is gone.
    _write_config(tiles_dir, config)
    for key, entry in entries.items():
        rel = entry.get("mbtiles")
        if not rel or rel in still_used:
            continue
        source = _mbtiles(tiles_dir, rel)
        if source.is_file():
            target = dest / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(source, target)
    print(f"manifest: {manifest}")
    return manifest


def restore(tiles_dir, manifest, apply=False):
    entries = json.loads(manifest.read_text(encoding="utf-8"))["entries"]
    for key in entries:
        print(f"{'restoring' if apply else 'would restore'}: {key}")
    if not apply:
        return
    config = _read_config(tiles_dir)
    # Files first, then registration, for the same reason as above.
    for key, entry in entries.items():
        rel = entry.get("mbtiles")
        if not rel:
            continue
        target = _mbtiles(tiles_dir, rel)
        held = manifest.parent / rel
        if held.is_file():
            if target.exists():
                print(f"kept the newer file already at {target}; held copy stays in quarantine")
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(held, target)
        if target.is_file():
            config["data"].setdefault(key, entry)
        else:
            print(f"NOT restored, no file for {key}: {target}")
    _write_config(tiles_dir, config)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    q = sub.add_parser("quarantine")
    q.add_argument("keys", nargs="+")
    q.add_argument("--max", type=int, default=None, dest="max_keys")
    r = sub.add_parser("restore")
    r.add_argument("manifest", type=Path)
    for p in (q, r):
        p.add_argument("--tiles-dir", type=Path, required=True)
        p.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    if args.command == "quarantine":
        quarantine(args.tiles_dir, args.keys, apply=args.apply, max_keys=args.max_keys)
    else:
        restore(args.tiles_dir, args.manifest, apply=args.apply)
    return 0


if __name__ == "__main__":
    sys.exit(main())
