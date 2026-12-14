"""Chytré spotřebiče (0.8.0): binární senzor „<název>: teď nabíjet“ (auto) / „<název>: teď zapnout“ (ostatní).

Jeden senzor na spotřebič, který má v Chytré spotřebě wattery spínání přes Home Assistant (kanál ha). Seznam
a stav posílá server v odpovědi `GET /api/edge/v1/day` (pole `appliances`, stahuje DayCoordinator á 5 min);
spotřebič přidaný později vznikne při dalším načtení. Zapnuto = plán spotu říká, že má spotřebič teď běžet.
Starý plán → server vrací vypnuto (`stale`); server nedostupný nebo spotřebič už v seznamu není → nedostupné.
Jen čtení — spínat (např. wallbox) si zákazník musí vlastní automatizací."""
from __future__ import annotations

from homeassistant.components.binary_sensor import BinarySensorEntity
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from . import WatteryConfigEntry, device_info
from .const import CONF_SN


def appliances_of(data) -> dict:
    """Spotřebiče z odpovědi serveru podle id; bez dat nebo starý server (bez pole `appliances`) → {}."""
    items = data.get('appliances') if isinstance(data, dict) else None
    return {a['id']: a for a in (items if isinstance(items, list) else [])
            if isinstance(a, dict) and isinstance(a.get('id'), str) and a['id']}


async def async_setup_entry(hass: HomeAssistant, entry: WatteryConfigEntry,
                            async_add_entities: AddEntitiesCallback) -> None:
    coord = entry.runtime_data.day
    known: set = set()

    @callback
    def add_new() -> None:
        new = {k: a for k, a in appliances_of(coord.data).items() if k not in known}
        known.update(new)
        if new:
            async_add_entities(WatteryApplianceSensor(entry, k, a) for k, a in new.items())

    add_new()
    entry.async_on_unload(coord.async_add_listener(add_new))


class WatteryApplianceSensor(CoordinatorEntity, BinarySensorEntity):
    """Má spotřebič podle plánu wattery teď běžet. Atributy: next_on, windows, stale, live."""
    _attr_has_entity_name = True
    _unrecorded_attributes = frozenset({'windows'})

    def __init__(self, entry: WatteryConfigEntry, appl_id: str, a: dict) -> None:
        super().__init__(entry.runtime_data.day)
        sn = entry.data[CONF_SN]
        ev = bool(a.get('ev'))
        self._id = appl_id
        self._attr_unique_id = f'{sn}_appliance_{appl_id}'
        self._attr_device_info = device_info(sn)
        self._attr_translation_key = 'appliance_ev' if ev else 'appliance'
        self._attr_translation_placeholders = {'name': str(a.get('name') or appl_id)}
        self._attr_icon = 'mdi:ev-station' if ev else 'mdi:power-plug'

    @property
    def _appl(self) -> dict | None:
        return appliances_of(self.coordinator.data).get(self._id)

    @property
    def available(self) -> bool:
        return super().available and self._appl is not None

    @property
    def is_on(self) -> bool | None:
        a = self._appl
        return None if a is None else a.get('on') is True

    @property
    def extra_state_attributes(self) -> dict:
        a = self._appl or {}
        return {
            'next_on': a.get('nextOn'),                    # začátek příštího úseku dnes (HH:MM), jinak None
            'windows': [{'start': w.get('from'), 'end': w.get('to'), 'kwh': w.get('kwh')}
                        for w in a.get('windows') or [] if isinstance(w, dict)],
            'stale': a.get('stale', True),                 # plán je starý → senzor vypnutý
            'live': a.get('live', False),                  # spotřebič v režimu Ostře (Zkušebně = jen informace)
        }
