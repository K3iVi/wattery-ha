"""Den a výdělky ze serveru wattery (0.7.0): `GET /api/edge/v1/day` tokenem spojení, á DAY_POLL_S.

Server vrací graf dne jako na spot.wattery.cz (96 čtvrthodin: ceny, SOC, nákup/prodej, FVE, spotřeba — plán i
skutečnost), bilanci dneška a výdělky (přínos obchodování a bilance se sítí za poslední dokončený den, měsíc,
celkem). Jen čtení; server odpověď drží v cache, takže dotaz á 5 min ho nezatíží. Server bez spotu (404) nebo
nedostupný = bez dat, senzory nedostupné — lokální spojení to neovlivní."""
from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

import aiohttp
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .const import SERVER_URL

_LOGGER = logging.getLogger(__name__)
DAY_PATH = '/api/edge/v1/day'
DAY_POLL_S = 300
HTTP_TIMEOUT = aiohttp.ClientTimeout(total=20)


def make_get(hass: HomeAssistant, base_url: str = SERVER_URL):
    session = async_get_clientsession(hass)

    async def get(path: str, token: str, params: dict | None = None) -> tuple:
        async with session.get(base_url + path, params=params or {}, headers={'Authorization': f'Bearer {token}'},
                               timeout=HTTP_TIMEOUT) as r:
            try:
                data = await r.json(content_type=None)
            except (aiohttp.ContentTypeError, ValueError):
                data = {}
            return r.status, data
    return get


async def fetch_day(get, token: str, date: str | None = None) -> dict | None:
    """Odpověď serveru, nebo None, když den nemá (bez spotu, staré datum, server bez této funkce).
    Výjimka UpdateFailed = server nedostupný nebo odmítl token."""
    try:
        code, data = await get(DAY_PATH, token, {'date': date} if date else None)
    except (aiohttp.ClientError, asyncio.TimeoutError) as e:
        raise UpdateFailed(f'server wattery nedostupný: {e}') from e
    if code == 200 and isinstance(data, dict) and data.get('ok'):
        return data
    if code in (400, 404):
        return None
    raise UpdateFailed(f'server wattery: {code} {data.get("error") if isinstance(data, dict) else ""}')


class DayCoordinator(DataUpdateCoordinator):
    """Dnešní den a výdělky jednoho připojení; `data` = odpověď serveru nebo None."""

    def __init__(self, hass: HomeAssistant, entry, token: str, get=None) -> None:
        super().__init__(hass, _LOGGER, config_entry=entry, name='wattery den',
                         update_interval=timedelta(seconds=DAY_POLL_S))
        self._token = token
        self._get = get or make_get(hass)

    async def _async_update_data(self) -> dict | None:
        return await fetch_day(self._get, self._token)

    async def day(self, date: str | None = None) -> dict | None:
        """Pro službu: dnešek z posledního načtení, jiný den (včera / zítra) dotazem na server."""
        if not date or (self.data and date == self.data.get('today')):
            if self.data is None:
                await self.async_refresh()
            return self.data
        return await fetch_day(self._get, self._token, date)
