"""Conservative interpretation of synthetic COROS MCP device shapes."""

import re
from typing import Any

from app.schemas.enums import DeviceType

_PRODUCT = re.compile(
    r"(?:COROS +)?(PACE|APEX|VERTIX|NOMAD|DURA)(?: +[0-9]{1,2}[A-Z]?)?(?: +Pro)?(?: +[0-9]{2}mm)?",
    re.I | re.ASCII,
)
_ACCESSORY = re.compile(r"(?:COROS +)?(?:POD(?: *[0-9]{1,2})?|Heart[ -]Rate Monitor)", re.I | re.ASCII)
_NAMES = {"name", "model", "devicename", "devicemodel", "modelname"}
_RECORDERS = {
    "recordingdevice",
    "recordingdevicename",
    "recordingdevicemodel",
    "recordedby",
    "device",
    "devicename",
    "devicemodel",
}
_PARTS = {
    "multisportparts",
    "subsports",
    "sportlist",
    "parts",
    "segments",
    "activities",
    "subactivities",
    "legs",
    "multisport",
    "sports",
}


def product_type(name: str | None) -> DeviceType | None:
    if not name or not (match := _PRODUCT.fullmatch(name)):
        return None
    return DeviceType.BIKE_COMPUTER if match[1].upper() == "DURA" else DeviceType.WATCH


def _key(label: str) -> str:
    return re.sub(r"[ _-]", "", label.lower())


def _name(entry: Any) -> str:
    if isinstance(entry, dict):
        names = [_name(value) for key, value in entry.items() if _key(key) in _NAMES]
        if len(set(names)) != 1:
            raise ValueError
        return names[0]
    if not isinstance(entry, str) or not 0 < len(entry.strip()) <= 100:
        raise ValueError
    return entry.strip()


def _inventory_text(text: str) -> list[str]:
    names = []
    for line in text.splitlines():
        line = re.sub(r"^(?:[-*•]|\d+[.)])\s+", "", line.strip())
        if not line or re.fullmatch(r"(?:Bound )?Devices:?", line, re.I):
            continue
        label, sep, value = line.partition(":")
        if not sep:
            names.append(line)
            continue
        key = _key(label)
        if key == "accessory" and not _ACCESSORY.fullmatch(value.strip()):
            raise ValueError
        if key not in _NAMES | {"device", "watch", "accessory"}:
            raise ValueError
        names.append(value)
    if not names:
        raise ValueError
    return names


def _inventory(page: dict[str, Any]) -> list[Any]:
    inventories = [
        v for k, v in page.items() if _key(k) in {"devices", "devicelist", "bounddevices", "data", "items", "text"}
    ]
    if len(inventories) != 1 or any(value for key, value in page.items() if _key(key) in {"nextcursor", "hasmore"}):
        raise ValueError
    entries = inventories[0]
    if isinstance(entries, dict) and "data" in page:
        entries = _inventory(entries)
    elif "text" in page:
        entries = _inventory_text(entries)
    if not isinstance(entries, list):
        raise ValueError
    for key, value in page.items():
        if _key(key) in {"total", "totalcount", "totaldevices"} and (type(value) is not int or value != len(entries)):
            raise ValueError
    return entries


def bound_watch(page: dict[str, Any]) -> str | None:
    watches = []
    for entry in _inventory(page):
        name = _name(entry)
        kind = product_type(name)
        if kind == DeviceType.BIKE_COMPUTER:
            return None
        if kind == DeviceType.WATCH:
            watches.append(name)
        elif not _ACCESSORY.fullmatch(name):
            raise ValueError
    return watches[0] if len(watches) == 1 else None


def _text_recorders(text: str) -> list[str]:
    names = []
    gear_section = False
    for line in text.splitlines():
        line = re.sub(r"^(?:(?:part|leg|segment) +)?\d+[.): -]+", "", line.strip().lstrip("-*• "), flags=re.I)
        field, sep, name = line.partition(":")
        key = _key(field)
        if key in {"accessory", "accessories", "sensors", "sensor", "linkedgear", "gear"}:
            gear_section = True
        if sep and key in _RECORDERS:
            if gear_section and key in {"device", "devicename", "devicemodel"}:
                raise ValueError
            names.append(_name(name))
    return names


def _recorders(detail: Any) -> list[str]:
    if isinstance(detail, list):
        if not detail:
            raise ValueError
        return [name for part in detail for name in _recorders(part)]
    if not isinstance(detail, dict):
        raise ValueError
    names = []
    for label, value in detail.items():
        key = _key(label)
        if key in {"nextcursor", "hasmore"} and value:
            raise ValueError
        if key in _RECORDERS:
            names.append(_name(value))
        elif key in _PARTS or key in {"data", "activitydetail", "detail", "activity"}:
            names.extend(_recorders(value))
        elif key == "text":
            names.extend(_text_recorders(value))
    if not names:
        raise ValueError
    return names


def recording_model(page: dict[str, Any]) -> str | None:
    names = set(_recorders(page))
    if len(names) != 1:
        return None
    name = names.pop()
    return name if product_type(name) else None
