"""Real WebSocket transport; independent fake CSMS, not the Java SteVe."""
import asyncio
import json
import unittest
import uuid
from urllib.parse import unquote

from websockets.asyncio.server import serve

from simulator import ChargePoint, timestamp


class FakeCSMS:
    def __init__(self):
        self.connections = {}
        self.messages = []
        self.pending = {}
        self.tx = 100
        self.allow_tag = "TEST123"

    async def handler(self, ws):
        assert ws.subprotocol == "ocpp1.6"
        station = unquote(ws.request.path.rsplit("/", 1)[-1])
        self.connections[station] = ws
        try:
            async for raw in ws:
                msg = json.loads(raw)
                if msg[0] in (3, 4):
                    future = self.pending.get(msg[1])
                    if future and not future.done():
                        future.set_result(msg)
                    continue
                kind, uid, action, payload = msg
                assert kind == 2
                self.messages.append((station, action, payload))
                if action == "BootNotification":
                    assert payload["chargePointVendor"]
                    response = {"status": "Accepted", "currentTime": timestamp(), "interval": 1}
                elif action == "Heartbeat":
                    response = {"currentTime": timestamp()}
                elif action == "Authorize":
                    response = {"idTagInfo": {"status": "Accepted" if payload["idTag"] == self.allow_tag else "Invalid"}}
                elif action == "StartTransaction":
                    assert payload["connectorId"] == 1
                    assert type(payload["meterStart"]) is int
                    self.tx += 1
                    response = {"transactionId": self.tx, "idTagInfo": {"status": "Accepted"}}
                elif action == "StopTransaction":
                    assert type(payload["meterStop"]) is int
                    response = {"idTagInfo": {"status": "Accepted"}}
                elif action == "MeterValues":
                    assert type(payload["transactionId"]) is int
                    assert payload["meterValue"][0]["sampledValue"]
                    response = {}
                elif action == "StatusNotification":
                    assert payload["status"] in ("Available", "Preparing", "Charging", "Finishing")
                    response = {}
                else:
                    raise AssertionError(f"Unexpected action {action}")
                await ws.send(json.dumps([3, uid, response]))
        finally:
            if self.connections.get(station) is ws:
                self.connections.pop(station, None)

    async def command(self, station, action, payload):
        uid = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[uid] = future
        try:
            await self.connections[station].send(json.dumps([2, uid, action, payload]))
            return await asyncio.wait_for(future, 3)
        finally:
            self.pending.pop(uid, None)

    def events(self, station, action):
        return [p for s, a, p in self.messages if s == station and a == action]


async def until(predicate, timeout=8):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.02)


class IntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.csms = FakeCSMS()
        self.server = await serve(self.csms.handler, "127.0.0.1", 0, subprotocols=["ocpp1.6"])
        port = self.server.sockets[0].getsockname()[1]
        self.url = f"ws://127.0.0.1:{port}/steve/websocket/CentralSystemService"
        self.tasks = []

    async def asyncTearDown(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.server.close()
        await self.server.wait_closed()

    async def station(self, identifier, **kwargs):
        cp = ChargePoint(identifier, self.url, meter_interval=1, timeout=3, **kwargs)
        self.tasks.append(asyncio.create_task(cp.run()))
        await until(lambda: cp.ready)
        return cp

    async def test_remote_session_meter_and_stop(self):
        cp = await self.station("SIM001")
        response = await self.csms.command("SIM001", "RemoteStartTransaction", {"connectorId": 1, "idTag": "TEST123"})
        self.assertEqual(response[2]["status"], "Accepted")
        await until(lambda: cp.tx_id is not None and not cp.busy)
        tx = cp.tx_id
        await until(lambda: len(self.csms.events("SIM001", "MeterValues")) >= 2)
        values = self.csms.events("SIM001", "MeterValues")
        wh = [int(v["meterValue"][0]["sampledValue"][0]["value"]) for v in values]
        self.assertGreater(wh[-1], wh[0])
        self.assertTrue(all(v["transactionId"] == tx for v in values))
        duplicate = await self.csms.command("SIM001", "RemoteStartTransaction", {"idTag": "TEST123"})
        self.assertEqual(duplicate[2]["status"], "Rejected")
        invalid = await self.csms.command("SIM001", "RemoteStopTransaction", {"transactionId": tx + 1})
        self.assertEqual(invalid[2]["status"], "Rejected")
        stop = await self.csms.command("SIM001", "RemoteStopTransaction", {"transactionId": tx})
        self.assertEqual(stop[2]["status"], "Accepted")
        await until(lambda: cp.tx_id is None and cp.status == "Available" and not cp.busy)
        starts = self.csms.events("SIM001", "StartTransaction")
        stops = self.csms.events("SIM001", "StopTransaction")
        self.assertEqual(stops[0]["transactionId"], tx)
        self.assertGreater(stops[0]["meterStop"], starts[0]["meterStart"])
        statuses = [p["status"] for p in self.csms.events("SIM001", "StatusNotification") if p["connectorId"] == 1]
        self.assertEqual(statuses, ["Available", "Preparing", "Charging", "Finishing", "Available"])

    async def test_rfid_denied(self):
        cp = await self.station("SIM002")
        result = await self.csms.command("SIM002", "RemoteStartTransaction", {"idTag": "INVALID"})
        self.assertEqual(result[2]["status"], "Accepted")
        await until(lambda: self.csms.events("SIM002", "Authorize") and not cp.busy)
        self.assertIsNone(cp.tx_id)
        self.assertEqual(cp.status, "Available")
        self.assertFalse(self.csms.events("SIM002", "StartTransaction"))

    async def test_parallel_stations_configuration_and_reconnect(self):
        a, b = await asyncio.gather(self.station("SIM003"), self.station("SIM004"))
        await asyncio.gather(*(self.csms.command(cp.station_id, "RemoteStartTransaction", {"idTag": "TEST123"}) for cp in (a,b)))
        await until(lambda: a.tx_id is not None and b.tx_id is not None and not a.busy and not b.busy)
        self.assertNotEqual(a.tx_id, b.tx_id)
        cfg = await self.csms.command("SIM003", "GetConfiguration", {"key": ["NumberOfConnectors", "Unknown"]})
        self.assertEqual(cfg[2]["configurationKey"][0]["value"], "1")
        self.assertEqual(cfg[2]["unknownKey"], ["Unknown"])
        change = await self.csms.command("SIM003", "ChangeConfiguration", {"key": "HeartbeatInterval", "value": "2"})
        self.assertEqual(change[2]["status"], "Accepted")
        self.assertEqual(a.heartbeat_interval, 2)
        unsupported = await self.csms.command("SIM003", "Reset", {"type": "Soft"})
        self.assertEqual(unsupported[0], 4)
        self.assertEqual(unsupported[2], "NotImplemented")
        tx = a.tx_id
        await self.csms.connections["SIM003"].close()
        await until(lambda: len(self.csms.events("SIM003", "BootNotification")) >= 2 and a.ready)
        self.assertEqual(a.tx_id, tx)
        self.assertEqual(len(self.csms.events("SIM003", "StartTransaction")), 1)
        await until(lambda: len(self.csms.events("SIM004", "Heartbeat")) >= 2)

    async def test_live_report_against_fake_csms(self):
        from live_test import smoke
        report = await smoke(self.url, ["SIM006", "SIM007"], "TEST123", 2, 12)
        self.assertTrue(report["passed"], report)
        self.assertEqual(len(report["stations"]), 2)
        self.assertTrue(all(s["consumed_wh"] > 0 for s in report["stations"]))

    async def test_automatic_demo(self):
        cp = await self.station("SIM005", demo_tag="TEST123", demo_seconds=1)
        await until(lambda: self.csms.events("SIM005", "StopTransaction") and not cp.busy)
        self.assertIsNone(cp.tx_id)
        self.assertEqual(self.csms.events("SIM005", "StopTransaction")[0]["reason"], "Local")


if __name__ == "__main__":
    unittest.main()
