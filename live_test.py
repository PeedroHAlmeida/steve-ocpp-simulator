"""Opt-in smoke test against a running SteVe. Creates real records with simulated energy."""
import argparse
import asyncio
import json
import logging
from pathlib import Path

from simulator import ChargePoint, DEFAULT_URL, timestamp


class AuditedStation(ChargePoint):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.records = []

    async def call(self, action, payload):
        result = await super().call(action, payload)
        self.records.append({"time": timestamp(), "action": action,
                             "request": payload, "response": result})
        return result

    def events(self, action):
        return [r for r in self.records if r["action"] == action]


async def verify_station(station):
    while not station.events("StopTransaction") or station.busy or station.status != "Available":
        if station.uncertain:
            raise RuntimeError("Resultado de transação incerto; confira o SteVe.")
        if station.events("Authorize") and station.events("Authorize")[-1]["response"].get("idTagInfo", {}).get("status") != "Accepted":
            raise RuntimeError("RFID não autorizado.")
        await asyncio.sleep(0.1)
    boot = station.events("BootNotification")[-1]["response"]
    start = station.events("StartTransaction")[-1]
    stop = station.events("StopTransaction")[-1]
    tx = start["response"]["transactionId"]
    checks = {
        "boot_accepted": boot.get("status") == "Accepted",
        "heartbeat": bool(station.events("Heartbeat")),
        "authorize_accepted": station.events("Authorize")[-1]["response"]["idTagInfo"]["status"] == "Accepted",
        "start_accepted": start["response"]["idTagInfo"]["status"] == "Accepted",
        "meter_values": any(r["request"]["transactionId"] == tx for r in station.events("MeterValues")),
        "stop_matches_start": stop["request"]["transactionId"] == tx,
        "positive_energy": stop["request"]["meterStop"] > start["request"]["meterStart"],
        "available_at_end": any(r["request"]["status"] == "Available" for r in station.events("StatusNotification")),
    }
    return {"station": station.station_id, "passed": all(checks.values()), "checks": checks,
            "transaction_id": tx, "consumed_wh": stop["request"]["meterStop"] - start["request"]["meterStart"]}


async def smoke(url, ids, tag, duration, timeout):
    stations = [AuditedStation(s, url, meter_interval=2, demo_tag=tag, demo_seconds=duration) for s in ids]
    tasks = [asyncio.create_task(s.run()) for s in stations]
    async def check(station):
        try:
            return await asyncio.wait_for(verify_station(station), timeout)
        except Exception as exc:
            return {"station": station.station_id, "passed": False,
                    "error": str(exc) or type(exc).__name__}
    try:
        results = await asyncio.gather(*(check(s) for s in stations))
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    for result, station in zip(results, stations):
        result["ocpp_exchanges"] = station.records
    return {"timestamp": timestamp(), "endpoint": url, "passed": all(r["passed"] for r in results), "stations": results}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--url", default=DEFAULT_URL)
    p.add_argument("--ids", required=True, nargs="+")
    p.add_argument("--tag", required=True)
    p.add_argument("--duration", default=10, type=int)
    p.add_argument("--timeout", default=90, type=int)
    p.add_argument("--report", default="live-report.json")
    args = p.parse_args()
    if (args.duration < 2 or args.timeout <= args.duration or len(set(args.ids)) != len(args.ids)
            or not 1 <= len(args.tag) <= 20 or any(not s or "/" in s or len(s)>25 for s in args.ids)):
        p.error("Use IDs únicos, RFID de 1–20 caracteres e timeout maior que duração.")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    report = asyncio.run(smoke(args.url, args.ids, args.tag, args.duration, args.timeout))
    Path(args.report).write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print("APROVADO" if report["passed"] else "FALHOU", "-", args.report)
    raise SystemExit(0 if report["passed"] else 1)


if __name__ == "__main__":
    main()
