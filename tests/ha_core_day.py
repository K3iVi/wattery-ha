"""Den a výdělky (0.7.0, day.py) uvnitř skutečného Home Assistant core (bez UI a bez serveru):
  <venv s balíkem homeassistant>/python tests/ha_core_day.py
Falešný server odpovídá jako deye/edge_day.py. Zkouší: senzory výdělků (poslední den, měsíc, celkem, bilance dneška;
Kč, atributy), token v dotazu, služba wattery.get_day (dnešek z posledního načtení bez dotazu, včera dotazem,
neznámé připojení → chyba), server bez spotu (404) → senzory nedostupné, server nedostupný → chyba služby,
lokální spojení dál běží; chytré spotřebiče (0.8.0): binární senzory ze seznamu serveru, přidané později, starý
plán, starý server bez seznamu."""
import asyncio
import os
import shutil
import sys
import tempfile
import time
from types import SimpleNamespace

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(REPO, 'tests'))

from homeassistant import loader  # noqa: E402
from homeassistant.config_entries import ConfigEntries  # noqa: E402
from homeassistant.core import HomeAssistant, SupportsResponse  # noqa: E402
from homeassistant.exceptions import HomeAssistantError, ServiceValidationError  # noqa: E402
from homeassistant.helpers import device_registry as dr, entity_registry as er, restore_state  # noqa: E402

FAILS = []
SN = '2400000001'
SN_REGS = [(ord(SN[2 * i]) << 8) | ord(SN[2 * i + 1]) for i in range(5)]
READ_PLAN = [{'name': 'sn', 'type': 'modbus', 'fc': 3, 'addr': 3, 'count': 5, 'everyS': 3600}]


def check(name, ok, detail=''):
    print(('OK   ' if ok else 'FAIL ') + name + ('' if ok else f'  → {detail}'))
    if not ok:
        FAILS.append(name)


async def until(cond, timeout=10):
    for _ in range(int(timeout / 0.05)):
        if cond():
            return True
        await asyncio.sleep(0.05)
    return False


def mk_day(date='2026-11-04', appl=None):
    series = {k: [None] * 96 for k in ('priceBuy', 'priceSell', 'priceSpot', 'planSoc', 'realSoc')}
    series['priceSpot'][0] = 5.25
    return {'ok': True, 'v': 1, 'date': date, 'today': '2026-11-04', 'tz': 'Europe/Prague', 'slotMin': 15,
            'currency': 'CZK', 'series': series, 'balance': {'soFarCzk': -12.4, 'dayPlanCzk': 31.0},
            'earnings': {'lastDay': {'gainCzk': 18.6, 'netCzk': -4.2, 'days': 1, 'date': '2026-11-03'},
                         'month': {'gainCzk': 52.3, 'netCzk': 10.0, 'days': 3},
                         'total': {'gainCzk': 1234.5, 'netCzk': -88.0, 'days': 60, 'from': '2026-09-05'},
                         'pending': 0}, **({'appliances': appl} if appl is not None else {})}


EV = {'id': 'ev1', 'name': 'Auto', 'ev': True, 'on': True, 'live': True, 'stale': False, 'nextOn': '22:00',
      'windows': [{'from': '01:00', 'to': '04:00', 'kwh': 22.0}, {'from': '22:00', 'to': '23:00', 'kwh': 7.3}]}


async def main():
    cfg = tempfile.mkdtemp(prefix='ha-day-')
    shutil.copytree(os.path.join(REPO, 'custom_components'), os.path.join(cfg, 'custom_components'))
    hass = HomeAssistant(cfg)
    hass.config.skip_pip = True
    hass.config.language = 'cs'
    hass.config.components.add('http')
    hass.http = SimpleNamespace(register_view=lambda *a, **k: None)
    loader.async_setup(hass)
    await dr.async_load(hass)
    await er.async_load(hass)
    await restore_state.async_load(hass)
    hass.config_entries = ConfigEntries(hass, {})
    await hass.config_entries.async_initialize()
    await hass.async_start()

    regs = {3 + i: v for i, v in enumerate(SN_REGS)}

    async def fake_read(call):
        a, n = int(call.data['address']), int(call.data['count'])
        return {a + i: regs.get(a + i, 0) for i in range(n)}
    for svc in ('read_holding_registers', 'read_input_registers'):
        hass.services.async_register('solarman', svc, fake_read, supports_response=SupportsResponse.OPTIONAL)

    import custom_components.wattery.api as api
    import custom_components.wattery.day as cday
    import custom_components.wattery.edge as cedge
    cedge.POLL_MIN_S = 0.2
    srv = {'syncs': 0, 'gets': [], 'mode': 'ok'}

    async def post(path, body, token=None):
        if path == cedge.PAIR_PATH:
            return 200, {'ok': True, 'token': 'TOK', 'clientId': 7, 'stationId': 1001, 'readPlan': READ_PLAN,
                         'nextPollS': 10}
        srv['syncs'] += 1
        return 200, {'ok': True, 'nextPollS': 0.3, 'control': 'on', 'commands': [], 'accepted': len(body['reads']),
                     'serverTime': time.time()}
    api.make_post = lambda h, base_url=None: post

    async def get(path, token, params=None):
        srv['gets'].append((path, token, dict(params or {})))
        if srv['mode'] == 'down':
            raise cday.aiohttp.ClientError('spojení odmítnuto')
        if srv['mode'] == 'nospot':
            return 404, {'ok': False, 'error': 'no-spot'}
        return 200, mk_day((params or {}).get('date') or '2026-11-04', srv.get('appl'))
    cday.make_get = lambda h, base_url=None: get

    res = await hass.config_entries.flow.async_init('wattery', context={'source': 'user'})
    res = await hass.config_entries.flow.async_configure(res['flow_id'], {'next_step_id': 'solarman'})
    ok = await hass.config_entries.flow.async_configure(res['flow_id'], {'code': 'abcd-efgh', 'device': 'dev1'})
    check('spárováno', ok['type'] == 'create_entry', ok)
    await hass.async_block_till_done()
    entry = hass.config_entries.async_entries('wattery')[0]
    ents = {e.unique_id: e.entity_id for e in er.async_entries_for_config_entry(er.async_get(hass), entry.entry_id)}
    ids = {k: ents.get(f'{SN}_{k}') for k in ('gain_last_day', 'gain_month', 'gain_total', 'balance_today')}
    check('entity výdělků na zařízení wattery', all(ids.values()), ents)
    await until(lambda: hass.states.get(ids['gain_total']) and hass.states.get(ids['gain_total']).state != 'unavailable')
    st = {k: hass.states.get(v) for k, v in ids.items()}
    check('hodnoty: poslední den, měsíc, celkem, bilance dneška',
          [st[k].state for k in ids] == ['18.6', '52.3', '1234.5', '-12.4'], [st[k].state for k in ids])
    a = st['gain_last_day'].attributes
    check('Kč, monetary, atributy (bilance se sítí, datum)', a.get('unit_of_measurement') == 'CZK'
          and a.get('device_class') == 'monetary' and a.get('grid_balance') == -4.2 and a.get('date') == '2026-11-03',
          dict(a))
    check('celkem: od kdy, dní', st['gain_total'].attributes.get('since') == '2026-09-05'
          and st['gain_total'].attributes.get('days') == 60, dict(st['gain_total'].attributes))
    check('bilance: plán dne (odhad)', st['balance_today'].attributes.get('day_plan') == 31.0,
          dict(st['balance_today'].attributes))
    reg = er.async_get(hass)

    def bins():
        return {e.unique_id: e.entity_id for e in er.async_entries_for_config_entry(reg, entry.entry_id)
                if e.domain == 'binary_sensor'}
    check('starý server bez pole appliances → žádný binární senzor', bins() == {}, bins())
    srv['appl'] = [EV]
    await entry.runtime_data.day.async_refresh()
    await hass.async_block_till_done()
    eid = bins().get(f'{SN}_appliance_ev1')
    st_ev = hass.states.get(eid) if eid else None
    check('spotřebič ze serveru → binární senzor „Auto: teď nabíjet“ zapnutý',
          st_ev is not None and st_ev.state == 'on' and st_ev.attributes.get('friendly_name') == f'wattery {SN} Auto: teď nabíjet'
          and eid == f'binary_sensor.wattery_{SN}_auto_ted_nabijet', (eid, st_ev))
    a = st_ev.attributes if st_ev else {}
    check('atributy next_on, windows, stale, live', a.get('next_on') == '22:00' and a.get('stale') is False
          and a.get('live') is True and a.get('windows') == [{'start': '01:00', 'end': '04:00', 'kwh': 22.0},
                                                            {'start': '22:00', 'end': '23:00', 'kwh': 7.3}], dict(a))
    srv['appl'] = [{**EV, 'on': False, 'stale': True, 'nextOn': None, 'windows': []},
                   {'id': 'b2', 'name': 'Bojler', 'on': True, 'live': False, 'stale': False, 'windows': []}]
    await entry.runtime_data.day.async_refresh()
    await hass.async_block_till_done()
    b2 = bins().get(f'{SN}_appliance_b2')
    check('starý plán → off + stale', hass.states.get(eid).state == 'off'
          and hass.states.get(eid).attributes.get('stale') is True, hass.states.get(eid))
    check('spotřebič přidaný později → nový senzor „Bojler: teď zapnout“', b2 is not None
          and hass.states.get(b2).state == 'on'
          and hass.states.get(b2).attributes.get('friendly_name') == f'wattery {SN} Bojler: teď zapnout',
          (b2, b2 and hass.states.get(b2)))
    srv['appl'] = [EV]
    await entry.runtime_data.day.async_refresh()
    await hass.async_block_till_done()
    check('spotřebič už v seznamu není → nedostupný', hass.states.get(b2).state == 'unavailable', hass.states.get(b2))
    check('dotaz s tokenem spojení na /api/edge/v1/day', srv['gets'][0][:2] == ('/api/edge/v1/day', 'TOK'),
          srv['gets'][:1])

    n = len(srv['gets'])
    r = await hass.services.async_call('wattery', 'get_day', {}, blocking=True, return_response=True)
    d = r['days'][0]
    check('get_day: dnešek z posledního načtení, bez dalšího dotazu', d['sn'] == SN and d['day']['date'] == '2026-11-04'
          and d['day']['series']['priceSpot'][0] == 5.25 and len(srv['gets']) == n, (d, len(srv['gets']) - n))
    r = await hass.services.async_call('wattery', 'get_day', {'date': '2026-11-03'}, blocking=True,
                                       return_response=True)
    check('get_day: včera dotazem na server', r['days'][0]['day']['date'] == '2026-11-03'
          and srv['gets'][-1][2] == {'date': '2026-11-03'}, (r, srv['gets'][-1]))
    try:
        await hass.services.async_call('wattery', 'get_day', {'config_entry_id': 'neni'}, blocking=True,
                                       return_response=True)
        bad = None
    except ServiceValidationError as e:
        bad = e
    check('get_day: neznámé připojení → ServiceValidationError', bad is not None, bad)

    srv['mode'] = 'down'
    try:
        await hass.services.async_call('wattery', 'get_day', {'date': '2026-11-05'}, blocking=True,
                                       return_response=True)
        err = None
    except HomeAssistantError as e:
        err = e
    check('server nedostupný → chyba služby', err is not None and not isinstance(err, ServiceValidationError), err)

    srv['mode'] = 'nospot'
    await entry.runtime_data.day.async_refresh()
    await hass.async_block_till_done()
    check('bez spotu (404) → senzory nedostupné', all(hass.states.get(v).state == 'unavailable' for v in ids.values()),
          [hass.states.get(v).state for v in ids.values()])
    check('bez spotu (404) → binární senzor nedostupný', hass.states.get(eid).state == 'unavailable', hass.states.get(eid))
    r = await hass.services.async_call('wattery', 'get_day', {}, blocking=True, return_response=True)
    check('get_day bez spotu → day None', r['days'][0]['day'] is None, r)
    s0 = srv['syncs']
    check('lokální spojení dál synchronizuje', await until(lambda: srv['syncs'] > s0 + 1), (s0, srv['syncs'], entry.runtime_data.runner.status, entry.runtime_data.runner.last_error))

    assert await hass.config_entries.async_unload(entry.entry_id)
    check('unload bez chyby', entry.state.name == 'NOT_LOADED', entry.state)
    await hass.async_stop(force=True)
    print('VŠE OK' if not FAILS else f'SELHALO: {", ".join(FAILS)}')
    shutil.rmtree(cfg, ignore_errors=True)


asyncio.run(main())
sys.exit(1 if FAILS else 0)
