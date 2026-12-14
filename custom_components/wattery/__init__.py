"""wattery — lokální spojení: Home Assistant čte zařízení v místní síti a posílá data do wattery.

Server (monitoring.wattery.cz) určuje, co a jak často číst. Se zapnutým přepínačem „Řízení z wattery“
(výchozí vypnuto) provádí i příkazy platformy (okna TOU, proudy, max. prodej…) místo přes cloud výrobce — jen
v rámci povoleného profilu a se zpětným čtením (edge.py). Bez spojení se serverem po platnosti plánu zapíše jednou
neutrální rozvrh (offline pojistka, stav v HA Store). Od 0.4.0 posílá serveru, co umí (`caps`, protokol 2).

Připojení (od 0.5.0, jedna položka = jedno připojení):
- Deye přes integraci ha-solarman (Modbus; čtení i řízení) — položky z 0.4 a starších;
- Victron GX přímo přes MQTT v místní síti (`transport_mqtt_gx`; zatím jen čtení);
- jen čtení z entit integrace, kterou zákazník už má (`transport_ha_entities`, např. victron_gx) — bez přepínače
  řízení, žádné druhé spojení na zařízení.

Plán baterie jako data (od 0.6.0): senzor „Plán baterie“ (akce teď), kalendář s okny a služba `wattery.get_plan`
(celý plán po čtvrthodinách do skriptu). Jen čtení — kdo nechce řízení z wattery, provede plán vlastní automatizací.

Den a výdělky (od 0.7.0, `day.py`): á 5 min graf dne jako na spot.wattery.cz a výdělky z obchodování — senzory
výdělků a služba `wattery.get_day` (celý den po čtvrthodinách, např. pro kartu s grafem). Jen čtení.

Chytré spotřebiče (od 0.8.0, `binary_sensor.py`): binární senzor „<název>: teď nabíjet / teď zapnout“ pro každý
spotřebič se spínáním přes HA — ze stejné odpovědi serveru jako den. Jen čtení, spíná vlastní automatizace.
"""
from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Callable

import voluptuous as vol

from homeassistant.config_entries import ConfigEntry, ConfigEntryState
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant, ServiceCall, ServiceResponse, SupportsResponse
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.storage import Store
from homeassistant.helpers.typing import ConfigType
from homeassistant.helpers.update_coordinator import UpdateFailed

from . import api
from .const import (BACKENDS, CLIENT_VER, CONF_CERT, CONF_CONN, CONF_DEVICE, CONF_FRAMING, CONF_HOST, CONF_PASSWORD,
                    CONF_PORT, CONF_READ_PLAN, CONF_SN, CONF_SOURCE, CONF_SOURCE_DOMAIN, CONF_TLS, CONF_TOKEN,
                    CONF_UNIT, CONN_ENTITIES, CONN_GX, CONN_MODBUS_TCP, CONN_SOLARMAN, DOMAIN, SOLARMAN, VERSION)
from .day import DayCoordinator
from .edge import EdgeRunner, Revoked, plan_export
from .transport_ha_entities import HaEntities, hub_prefix
from .transport_mqtt_gx import GxMqtt
from .transport_modbus_tcp import ModbusTcp
from .transport_solarman import SolarmanModbus

_LOGGER = logging.getLogger(__name__)
PLATFORMS = [Platform.SENSOR, Platform.SWITCH, Platform.CALENDAR, Platform.BINARY_SENSOR]
READ_ONLY_PLATFORMS = [Platform.SENSOR, Platform.CALENDAR, Platform.BINARY_SENSOR]   # entity jiné integrace: řídit se přes ně nedá → bez přepínače
CONFIG_SCHEMA = cv.config_entry_only_config_schema(DOMAIN)
SERVICE_GET_PLAN = 'get_plan'
SERVICE_GET_DAY = 'get_day'
ATTR_ENTRY = 'config_entry_id'
ATTR_DATE = 'date'
GET_PLAN_SCHEMA = vol.Schema({vol.Optional(ATTR_ENTRY): cv.string})
GET_DAY_SCHEMA = vol.Schema({vol.Optional(ATTR_ENTRY): cv.string, vol.Optional(ATTR_DATE): cv.date})
STORAGE_VERSION = 1
GX_RETRY_MIN_S, GX_RETRY_MAX_S = 10, 300     # GX nedostupné → zkusit znovu (zdvojovat do 5 min)


@dataclass
class WatteryRuntime:
    runner: EdgeRunner
    day: DayCoordinator | None = None
    listeners: list[Callable[[], None]] = field(default_factory=list)


type WatteryConfigEntry = ConfigEntry[WatteryRuntime]


def device_info(sn: str) -> DeviceInfo:
    return DeviceInfo(identifiers={(DOMAIN, sn)}, name=f'wattery {sn}', manufacturer='wattery',
                      model='Lokální spojení', sw_version=VERSION, configuration_url='https://monitoring.wattery.cz')


def conn_of(entry: ConfigEntry) -> str:
    return entry.data.get(CONF_CONN) or CONN_SOLARMAN


def platforms_of(entry: ConfigEntry) -> list:
    return READ_ONLY_PLATFORMS if conn_of(entry) == CONN_ENTITIES else PLATFORMS


def gx_client(data: dict) -> GxMqtt:
    return GxMqtt(data[CONF_HOST], data[CONF_PORT], tls=data.get(CONF_TLS, True),
                  password=data.get(CONF_PASSWORD) or '', portal=data.get(CONF_SN), cert_sha256=data.get(CONF_CERT))


async def _gx_loop(gx) -> None:
    """Drží spojení na GX (MQTT); po chybě se připojí znovu. Hodnoty čte EdgeRunner přes `read_item`."""
    delay, last = GX_RETRY_MIN_S, None
    while True:
        try:
            await gx.start()
            if last:
                _LOGGER.info('wattery: GX znovu připojeno')
            delay, last = GX_RETRY_MIN_S, None
            await gx.run()
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001 — GxError, síť, TLS; zkusit znovu
            if str(e) != last:
                _LOGGER.warning('wattery: spojení s GX: %s', e)
            last = str(e)
        finally:
            await gx.close()
        await asyncio.sleep(delay)
        delay = min(GX_RETRY_MAX_S, delay * 2)


async def async_setup(hass: HomeAssistant, config: ConfigType) -> bool:
    """Služba `wattery.get_plan` (jen čtení): plán baterie každého načteného připojení (nebo jednoho)."""

    async def get_plan(call: ServiceCall) -> ServiceResponse:
        want, now, out = call.data.get(ATTR_ENTRY), time.time(), []
        for e in hass.config_entries.async_entries(DOMAIN):
            if (want and e.entry_id != want) or e.state is not ConfigEntryState.LOADED:
                continue
            out.append({'config_entry_id': e.entry_id, 'title': e.title, 'sn': e.data.get(CONF_SN),
                        'plan': plan_export(e.runtime_data.runner.battery_plan, now)})
        if want and not out:
            raise ServiceValidationError(translation_domain=DOMAIN, translation_key='entry_not_loaded',
                                         translation_placeholders={'entry': want})
        return {'plans': out}

    hass.services.async_register(DOMAIN, SERVICE_GET_PLAN, get_plan, schema=GET_PLAN_SCHEMA,
                                 supports_response=SupportsResponse.ONLY)

    async def get_day(call: ServiceCall) -> ServiceResponse:
        """Den po čtvrthodinách a výdělky od serveru wattery (včera / dnes / zítra); bez dat → `day: None`."""
        want, out = call.data.get(ATTR_ENTRY), []
        date = call.data.get(ATTR_DATE)
        for e in _loaded(want):
            try:
                day = await e.runtime_data.day.day(date.isoformat() if date else None)
            except UpdateFailed as err:
                raise HomeAssistantError(str(err)) from err
            out.append({'config_entry_id': e.entry_id, 'title': e.title, 'sn': e.data.get(CONF_SN), 'day': day})
        if want and not out:
            raise ServiceValidationError(translation_domain=DOMAIN, translation_key='entry_not_loaded',
                                         translation_placeholders={'entry': want})
        return {'days': out}

    def _loaded(want):
        return [e for e in hass.config_entries.async_entries(DOMAIN)
                if (not want or e.entry_id == want) and e.state is ConfigEntryState.LOADED]

    hass.services.async_register(DOMAIN, SERVICE_GET_DAY, get_day, schema=GET_DAY_SCHEMA,
                                 supports_response=SupportsResponse.ONLY)
    return True


async def async_setup_entry(hass: HomeAssistant, entry: WatteryConfigEntry) -> bool:
    rt: WatteryRuntime

    def on_status(_runner: EdgeRunner) -> None:
        for cb in list(rt.listeners):
            cb()

    conn, data = conn_of(entry), entry.data
    read_block = write_block = gx = None
    transports: dict = {}
    integrations: tuple = ()
    if conn == CONN_SOLARMAN:
        dev = SolarmanModbus(hass, data[CONF_DEVICE])
        read_block, write_block, integrations = dev.read_block, dev.write_block, (SOLARMAN,)
    elif conn == CONN_GX:
        gx = transports['mqtt'] = gx_client(data)
    elif conn == CONN_MODBUS_TCP:
        mb = ModbusTcp(data[CONF_HOST], data[CONF_PORT], data[CONF_UNIT], data[CONF_FRAMING])
        read_block, write_block = mb.read_block, mb.write_block
        entry.async_on_unload(mb.close)
    elif conn == CONN_ENTITIES:
        src = hass.config_entries.async_get_entry(data[CONF_SOURCE])
        transports['ha_entity'] = HaEntities(hass, data[CONF_SOURCE_DOMAIN], data[CONF_SOURCE],
                                             hub_prefix(src) if src else None)
        integrations = (data[CONF_SOURCE_DOMAIN],)
    else:
        _LOGGER.error('wattery: neznámý typ připojení %s', conn)
        return False

    # Offline pojistka (neutrální rozvrh + do kdy platí plán) musí přežít restart HA — výpadek může trvat déle.
    store: Store = Store(hass, STORAGE_VERSION, f'{DOMAIN}.{entry.entry_id}')
    state = await store.async_load() or {}

    def on_persist(st: dict) -> None:
        store.async_delay_save(lambda: st, 1)

    runner = EdgeRunner(read_block=read_block, write_block=write_block, post=api.make_post(hass),
                        token=data[CONF_TOKEN], sn=data[CONF_SN], read_plan=data.get(CONF_READ_PLAN) or [],
                        version=CLIENT_VER, backend=BACKENDS[conn], on_status=on_status, state=state,
                        on_persist=on_persist, transports=transports, integrations=integrations)
    rt = WatteryRuntime(runner=runner, day=DayCoordinator(hass, entry, data[CONF_TOKEN]))
    entry.runtime_data = rt
    await hass.config_entries.async_forward_entry_setups(entry, platforms_of(entry))

    async def loop() -> None:
        try:
            await runner.run()
        except Revoked:
            _LOGGER.warning('wattery: spojení bylo ve wattery odpojeno — spárujte znovu')
            entry.async_start_reauth(hass)

    if gx is not None:
        entry.async_create_background_task(hass, _gx_loop(gx), 'wattery-gx')
    entry.async_create_background_task(hass, loop(), 'wattery-edge')
    entry.async_create_background_task(hass, rt.day.async_refresh(), 'wattery-day')   # první načtení bez čekání
    return True


async def async_unload_entry(hass: HomeAssistant, entry: WatteryConfigEntry) -> bool:
    return await hass.config_entries.async_unload_platforms(entry, platforms_of(entry))
