"""OCPP 1.6 JSON charge point simulator. Python 3.11+."""
import argparse
import asyncio
import contextlib
import json
import logging
import math
import time
import uuid
from datetime import datetime, timezone
from urllib.parse import quote

from websockets.asyncio.client import connect

DEFAULT_URL = "ws://localhost:8180/steve/websocket/CentralSystemService"
LOG = logging.getLogger("ocpp")


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class CallError(Exception):
    def __init__(self, code, description):
        super().__init__(f"{code}: {description}")
        self.code = code


class ChargePoint:
    """One station, one connector, one independent cumulative energy meter."""
    def __init__(self, station_id, base_url=DEFAULT_URL, *, power_kw=7.4,
                 meter_interval=5, heartbeat_interval=30, timeout=20,
                 username=None, password=None, demo_tag=None, demo_seconds=30):
        self.station_id = station_id
        self.url = base_url.rstrip("/") + "/" + quote(station_id, safe="")
        self.power_kw = power_kw
        self.meter_interval = meter_interval
        self.heartbeat_interval = heartbeat_interval
        self.timeout = timeout
        self.username, self.password = username, password
        self.demo_tag, self.demo_seconds = demo_tag, demo_seconds
        self.demo_done = False
        self.ws = None
        self.pending = {}
        self.call_lock = asyncio.Lock()
        self.jobs = set()
        self.tx_id = None
        self.id_tag = None
        self.energy_wh = 0.0
        self.last_meter = None
        self.status = "Available"
        self.ready = False
        self.busy = False
        self.uncertain = False
        self.closed = asyncio.Event()
        self.log = logging.getLogger(f"ocpp.{station_id}")

    async def send(self, data):
        self.log.info("TX %s", json.dumps(data, ensure_ascii=False))
        await self.ws.send(json.dumps(data, separators=(",", ":"), allow_nan=False))

    async def call(self, action, payload):
        async with self.call_lock:
            return await self._call(action, payload)

    async def _call(self, action, payload):
        uid = uuid.uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self.pending[uid] = future
        try:
            await self.send([2, uid, action, payload])
            return await asyncio.wait_for(future, timeout=self.timeout)
        finally:
            self.pending.pop(uid, None)
            if not future.done():
                future.cancel()

    def spawn(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.jobs.add(task)
        def done(t):
            self.jobs.discard(t)
            if not t.cancelled() and t.exception():
                self.log.error("Tarefa falhou: %s", t.exception())
                self.closed.set()
        task.add_done_callback(done)
        return task

    async def receive(self):
        try:
            async for raw in self.ws:
                self.log.info("RX %s", raw)
                try:
                    msg = json.loads(raw)
                except (ValueError, TypeError):
                    self.log.warning("JSON inválido")
                    continue
                if not isinstance(msg, list) or len(msg) < 2 or not isinstance(msg[1], str):
                    continue
                kind, uid = msg[:2]
                if kind == 3 and len(msg) == 3 and isinstance(msg[2], dict):
                    future = self.pending.get(uid)
                    if future and not future.done():
                        future.set_result(msg[2])
                elif kind == 4 and len(msg) == 5:
                    future = self.pending.get(uid)
                    if future and not future.done():
                        future.set_exception(CallError(msg[2], msg[3]))
                elif kind == 2:
                    # Receiver never awaits an outgoing CALL: it keeps routing responses.
                    await self.handle_call(uid, msg)
        finally:
            self.closed.set()

    async def notify_status(self, status, connector=1):
        if connector == 1:
            self.status = status
        await self.call("StatusNotification", {
            "connectorId": connector, "errorCode": "NoError",
            "status": status, "timestamp": timestamp(),
        })

    def update_meter(self):
        if self.tx_id is not None and self.last_meter is not None:
            now = time.monotonic()
            self.energy_wh += self.power_kw * 1000 * (now - self.last_meter) / 3600
            self.last_meter = now

    async def meter(self):
        if self.tx_id is None:
            return
        self.update_meter()
        await self.call("MeterValues", {
            "connectorId": 1, "transactionId": self.tx_id, "meterValue": [{
                "timestamp": timestamp(), "sampledValue": [
                    {"value": str(int(self.energy_wh)), "measurand": "Energy.Active.Import.Register", "unit": "Wh"},
                    {"value": str(self.power_kw * 1000), "measurand": "Power.Active.Import", "unit": "W"},
                ],
            }],
        })

    async def start_session(self, tag):
        # Caller sets busy before scheduling, preventing duplicate starts.
        try:
            await self.notify_status("Preparing")
            auth = await self.call("Authorize", {"idTag": tag})
            if auth.get("idTagInfo", {}).get("status") != "Accepted":
                self.log.warning("RFID recusado: %s", tag)
                await self.notify_status("Available")
                return
            self.uncertain = True
            response = await self.call("StartTransaction", {
                "connectorId": 1, "idTag": tag,
                "meterStart": int(self.energy_wh), "timestamp": timestamp(),
            })
            tx_id = response.get("transactionId")
            if type(tx_id) is not int:
                raise ValueError("StartTransaction sem transactionId válido")
            self.tx_id = tx_id
            self.id_tag = tag
            self.last_meter = time.monotonic()
            self.uncertain = False
            if response.get("idTagInfo", {}).get("status") != "Accepted":
                self.log.warning("Transação não autorizada; encerrando.")
                await self.stop_session(reason="DeAuthorized")
                return
            await self.notify_status("Charging")
            await self.meter()
            self.log.info("Sessão iniciada: transactionId=%s", self.tx_id)
        finally:
            self.busy = False

    async def stop_session(self, reason="Remote"):
        try:
            if self.tx_id is None:
                return
            await self.notify_status("Finishing")
            self.update_meter()
            await self.meter()
            self.uncertain = True
            await self.call("StopTransaction", {
                "transactionId": self.tx_id, "idTag": self.id_tag,
                "meterStop": int(self.energy_wh), "timestamp": timestamp(),
                "reason": reason,
            })
            self.log.info("Sessão encerrada: transactionId=%s total acumulado=%d Wh",
                          self.tx_id, int(self.energy_wh))
            self.tx_id = self.id_tag = self.last_meter = None
            self.uncertain = False
            await self.notify_status("Available")
        finally:
            self.busy = False

    def configuration(self):
        return {
            "HeartbeatInterval": (False, str(self.heartbeat_interval)),
            "MeterValueSampleInterval": (False, str(self.meter_interval)),
            "NumberOfConnectors": (True, "1"),
            "MeterValuesSampledData": (True, "Energy.Active.Import.Register,Power.Active.Import"),
            "SupportedFeatureProfiles": (True, "Core"),
            "AuthorizeRemoteTxRequests": (True, "true"),
        }

    async def handle_call(self, uid, msg):
        if len(msg) != 4 or not isinstance(msg[2], str) or not isinstance(msg[3], dict):
            await self.send([4, uid, "FormationViolation", "Invalid CALL", {}])
            return
        _, _, action, payload = msg
        result = {"status": "Rejected"}
        job = None
        if action == "RemoteStartTransaction":
            tag = payload.get("idTag")
            connector = payload.get("connectorId", 1)
            if (self.ready and not self.busy and not self.uncertain and self.tx_id is None
                    and type(connector) is int and connector == 1
                    and isinstance(tag, str) and 0 < len(tag) <= 20
                    and "chargingProfile" not in payload):
                self.busy = True
                result = {"status": "Accepted"}
                job = lambda: self.start_session(tag)
        elif action == "RemoteStopTransaction":
            requested = payload.get("transactionId")
            if (self.ready and not self.busy and not self.uncertain and self.tx_id is not None
                    and type(requested) is int and requested == self.tx_id):
                self.busy = True
                result = {"status": "Accepted"}
                job = lambda: self.stop_session()
        elif action == "GetConfiguration":
            config = self.configuration()
            keys = payload.get("key", list(config))
            if not isinstance(keys, list) or any(not isinstance(k, str) for k in keys):
                await self.send([4, uid, "FormationViolation", "Invalid configuration keys", {}])
                return
            keys = keys or list(config)
            result = {"configurationKey": [
                {"key": k, "readonly": config[k][0], "value": config[k][1]}
                for k in keys if k in config
            ], "unknownKey": [k for k in keys if k not in config]}
        elif action == "ChangeConfiguration":
            key, value = payload.get("key"), payload.get("value")
            if not isinstance(key, str) or key not in self.configuration():
                result = {"status": "NotSupported"}
            elif key in ("HeartbeatInterval", "MeterValueSampleInterval"):
                try:
                    interval = int(value)
                    if not 1 <= interval <= 86400:
                        raise ValueError()
                    if key == "HeartbeatInterval":
                        self.heartbeat_interval = interval
                    else:
                        self.meter_interval = interval
                    result = {"status": "Accepted"}
                except (TypeError, ValueError):
                    pass
        else:
            await self.send([4, uid, "NotImplemented", f"{action} not implemented", {}])
            return
        await self.send([3, uid, result])
        if job:
            self.spawn(job())

    async def heartbeats(self):
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            await self.call("Heartbeat", {})

    async def meter_loop(self):
        while True:
            await asyncio.sleep(self.meter_interval)
            if self.tx_id is not None and not self.busy and not self.uncertain:
                await self.meter()

    async def demo(self):
        if self.busy or self.tx_id is not None or self.uncertain:
            return
        self.demo_done = True
        self.busy = True
        await self.start_session(self.demo_tag)
        tx = self.tx_id
        if tx is None:
            return
        await asyncio.sleep(self.demo_seconds)
        if not self.busy and self.tx_id == tx:
            self.busy = True
            await self.stop_session("Local")

    async def connected(self):
        self.closed.clear()
        self.ready = False
        self.spawn(self.receive())
        try:
            while True:
                response = await self.call("BootNotification", {
                    "chargePointVendor": "LocalSimulator", "chargePointModel": "Python-SIM",
                    "chargePointSerialNumber": self.station_id[:25], "firmwareVersion": "1.0.0",
                })
                interval = response.get("interval", self.heartbeat_interval)
                if type(interval) is not int or interval < 0:
                    raise ValueError("BootNotification retornou intervalo inválido")
                if response.get("status") == "Accepted":
                    if interval > 0:
                        self.heartbeat_interval = interval
                    break
                self.log.warning("BootNotification: %s; tentando novamente.", response)
                try:
                    await asyncio.wait_for(self.closed.wait(), max(1, interval))
                    raise ConnectionError("Conexão fechada durante registro")
                except asyncio.TimeoutError:
                    pass
            await self.call("Heartbeat", {})
            await self.notify_status("Available", 0)
            await self.notify_status("Charging" if self.tx_id is not None else "Available")
            self.ready = True
            self.spawn(self.heartbeats())
            self.spawn(self.meter_loop())
            if self.demo_tag and not self.demo_done:
                self.spawn(self.demo())
            await self.closed.wait()
        finally:
            self.ready = False
            for task in list(self.jobs):
                task.cancel()
            await asyncio.gather(*list(self.jobs), return_exceptions=True)
            self.jobs.clear()
            self.busy = False
            self.pending.clear()

    async def run(self):
        delay = 1
        while True:
            try:
                self.log.info("Conectando: %s", self.url)
                headers = None
                if self.username:
                    import base64
                    encoded = base64.b64encode(f"{self.username}:{self.password or ''}".encode()).decode()
                    headers = {"Authorization": "Basic " + encoded}
                async with connect(self.url, subprotocols=["ocpp1.6"],
                                   additional_headers=headers, open_timeout=self.timeout) as ws:
                    if ws.subprotocol != "ocpp1.6":
                        raise RuntimeError("Servidor não negociou o subprotocolo ocpp1.6")
                    self.ws = ws
                    delay = 1
                    await self.connected()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.log.warning("Conexão interrompida: %s", exc)
            finally:
                self.ws = None
            if self.uncertain:
                self.log.error("Resultado de Start/StopTransaction desconhecido. Confira a transação no SteVe. "
                               "Estação bloqueada para evitar duplicidade; reinicie após reconciliação.")
            self.log.info("Reconexão em %ss", delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)


async def run_all(args):
    stations = [
        ChargePoint(station, args.url, power_kw=args.power_kw,
                    meter_interval=args.meter_interval, timeout=args.timeout,
                    username=args.username, password=args.password,
                    demo_tag=args.demo_tag, demo_seconds=args.demo_seconds)
        for station in args.ids
    ]
    await asyncio.gather(*(station.run() for station in stations))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=DEFAULT_URL, help="Endpoint base, sem ChargeBox ID")
    parser.add_argument("--ids", nargs="+", default=["SIM001"], help="IDs previamente cadastrados")
    parser.add_argument("--power-kw", type=float, default=7.4)
    parser.add_argument("--meter-interval", type=int, default=5)
    parser.add_argument("--timeout", type=int, default=20)
    parser.add_argument("--demo-tag", help="RFID cadastrado; inicia uma sessão automática por estação")
    parser.add_argument("--demo-seconds", type=int, default=30)
    parser.add_argument("--username", help="Usuário HTTP Basic, se exigido")
    parser.add_argument("--password", help="Senha HTTP Basic, somente para ambiente de teste")
    parser.add_argument("--log-file", default="ocpp.log")
    args = parser.parse_args()
    if (any(not s or "/" in s or len(s) > 25 for s in args.ids)
            or len(set(args.ids)) != len(args.ids)):
        parser.error("IDs únicos, com 1–25 caracteres, sem barras")
    if not args.url.startswith(("ws://", "wss://")):
        parser.error("Use ws:// ou wss://")
    if (not math.isfinite(args.power_kw) or args.power_kw <= 0
            or min(args.meter_interval, args.timeout, args.demo_seconds) < 1):
        parser.error("Potência e intervalos devem ser positivos")
    if args.demo_tag is not None and not 1 <= len(args.demo_tag) <= 20:
        parser.error("RFID deve ter entre 1 e 20 caracteres")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s",
                        handlers=[logging.StreamHandler(), logging.FileHandler(args.log_file, encoding="utf-8")])
    try:
        asyncio.run(run_all(args))
    except KeyboardInterrupt:
        LOG.info("Simulador encerrado. Confira se todas as transações foram finalizadas no SteVe.")


if __name__ == "__main__":
    main()
