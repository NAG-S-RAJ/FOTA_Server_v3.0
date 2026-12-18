import ast
import asyncio
import base64
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
import uuid
from unittest.mock import Mock, patch
from urllib.parse import urlencode
import zipfile


ROOT = Path(__file__).parent
TBM_ROOT = ROOT.parent.parent / "TBM_SW" / "TBM_SW_v2.0" / "tbm"


def load_server_functions(namespace, names):
    functions = []
    for path in [ROOT / "server.py", *sorted((ROOT / "fota_server").glob("*.py"))]:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        functions.extend(node for node in tree.body
                         if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in names)
    exec(compile(ast.Module(body=functions, type_ignores=[]), "server modules", "exec"), namespace)


class HTTPException(Exception):
    def __init__(self, status_code, detail):
        super().__init__(detail)
        self.status_code = status_code


class WebSocketDisconnect(Exception):
    pass


class TestSocket:
    def __init__(self, messages=(), fail_send=False, on_approved=None):
        self.messages = iter(messages)
        self.sent = []
        self.fail_send = fail_send
        self.on_approved = on_approved

    async def accept(self):
        pass

    async def receive_text(self):
        try:
            return json.dumps(next(self.messages))
        except StopIteration:
            raise WebSocketDisconnect()

    async def send_text(self, message):
        if self.fail_send:
            raise ConnectionError("Disconnected")
        data = json.loads(message)
        self.sent.append(data)
        if data.get("type") == "approved" and self.on_approved is not None:
            await self.on_approved(self)


class DatabaseCursor:
    def __init__(self, database):
        self.cursor = database.cursor()

    def execute(self, query, parameters=()):
        self.cursor.execute(query.replace("%%", "%").replace("%s", "?"), parameters)

    def fetchone(self):
        return self.cursor.fetchone()

    def fetchall(self):
        return self.cursor.fetchall()


class SchemaCursor(DatabaseCursor):
    def execute(self, query, parameters=()):
        self.schema_rows = None
        if "information_schema.columns" in query:
            table, previous, current = parameters
            self.schema_rows = [(row[1],) for row in self.cursor.execute(f"PRAGMA table_info({table})")
                                if row[1] in (previous, current)]
        else:
            super().execute(query, parameters)

    def fetchall(self):
        return self.schema_rows if self.schema_rows is not None else super().fetchall()


def inventory_fixture():
    fields = (
        ("ecu_id", 43, b"\x00\xcb"),
        ("sgw_serial_number", 45, b"TF1230018P00010"),
        ("hw_part_number", 60, b"*********************6002JE1905*000***********"),
        ("sgw_scomo_id", 6, b"SGW20ROWDEV01********************"),
        ("unified_sw_part_number", 39, b"68541061MM00000000000**********670361274*176656002JY0000*"),
        ("proxi_model_yr", 96, b"0\x00W\x00    "),
    )
    return {
        name: {"offset": offset, "length": len(raw), "hex": raw.hex(" ").upper(), "ansi": raw.decode("cp1252")}
        for name, offset, raw in fields
    }


class CampaignTimeoutDecisionTests(unittest.TestCase):
    def setUp(self):
        self.namespace = {}
        load_server_functions(self.namespace, {"is_active_campaign_status", "campaign_timeout_error"})

    def test_heartbeat_timeout_at_ten_minutes(self):
        check = self.namespace["campaign_timeout_error"]
        self.assertIsNone(check("running", 401, 999, 1000))
        self.assertEqual(check("running", 400, 999, 1000)[0], "HEARTBEAT_TIMEOUT")

    def test_acknowledgement_stall_despite_heartbeats(self):
        for status in ("sent", "acknowledged"):
            self.assertEqual(self.namespace["campaign_timeout_error"](status, 999, 400, 1000)[0], "ACK_TIMEOUT")

    def test_running_stall_despite_heartbeats(self):
        for status in ("running", "executing", "in_progress", "Downloading 35%"):
            self.assertEqual(self.namespace["campaign_timeout_error"](status, 999, 400, 1000)[0], "RUNNING_TIMEOUT")

    def test_advancing_campaign_is_not_expired(self):
        self.assertIsNone(self.namespace["campaign_timeout_error"]("Downloading 35%", 999, 999, 1000))

    def test_unexecuted_and_terminal_campaigns_are_ignored(self):
        for status in ("pending", "created", "failed", "stopped", "completed", "closed", "checksum_failed"):
            self.assertIsNone(self.namespace["campaign_timeout_error"](status, 0, 0, 1000))


class CampaignServerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.database = sqlite3.connect(":memory:")
        self.addCleanup(self.database.close)
        self.database.executescript("""
            CREATE TABLE campaigns (
                campaign_id TEXT PRIMARY KEY, vin TEXT, status TEXT, target_ecu TEXT,
                campaign_name TEXT, sgw_target_version TEXT, spaak_target_version TEXT,
                sgw_firmware TEXT, spaak_firmware TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                execution_started_at REAL, last_heartbeat_at REAL, last_progress_at REAL,
                failed_at REAL, error_code TEXT, error_message TEXT,
                max_retries INTEGER DEFAULT 0, retry_count INTEGER DEFAULT 0, completed_at REAL, stopped_at REAL,
                initiation TEXT DEFAULT 'immediate', scheduled_at REAL, description TEXT, package_name TEXT,
                sgw_status TEXT, sgw_erc INTEGER, sgw_report TEXT,
                attempt_id TEXT, stage TEXT, bytes_sent INTEGER DEFAULT 0, total_bytes INTEGER DEFAULT 0,
                verified_files TEXT DEFAULT '[]', error_retryable INTEGER, recovery_required INTEGER DEFAULT 0
            );
            CREATE TABLE device_reports (vin TEXT, message_id TEXT, campaign_id TEXT, PRIMARY KEY(vin, message_id));
            CREATE TABLE campaign_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, campaign_id TEXT, vin TEXT, event_type TEXT,
                status TEXT, detail TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE registered_tbms (vin TEXT PRIMARY KEY, sgw_version TEXT, spaak_version TEXT, inventory TEXT);
            INSERT INTO campaigns (campaign_id, vin, status) VALUES ('campaign-1', 'VIN1', 'sent');
            INSERT INTO registered_tbms (vin, sgw_version, spaak_version) VALUES ('VIN1', '1.0', '1.0');
        """)
        decorator = lambda route: lambda function: function
        firmware_directory = tempfile.TemporaryDirectory()
        self.addCleanup(firmware_directory.cleanup)
        (Path(firmware_directory.name) / "sgw.bin").write_bytes(b"firmware")
        (Path(firmware_directory.name) / "spaak.bin").write_bytes(b"spaak firmware")
        self.namespace = {
            "app": SimpleNamespace(post=decorator, websocket=decorator, get=decorator),
            "cursor": DatabaseCursor(self.database),
            "conn": self.database,
            "ensure_connection": lambda: None,
            "HTTPException": HTTPException,
            "WebSocket": TestSocket,
            "WebSocketDisconnect": WebSocketDisconnect,
            "connected_tbms": {}, "pending_tbms": {}, "pending_auth": {},
            "secrets": SimpleNamespace(token_hex=lambda size: "challenge"),
            "AUTH_SECRET": "secret", "json": json, "hashlib": hashlib,
            "time": time, "uuid": uuid, "datetime": datetime, "timedelta": timedelta, "timezone": timezone,
            "add_log": lambda message: None,
            "asyncio": asyncio, "CAMPAIGN_ACK_TIMEOUT_SECONDS": 600,
            "asynccontextmanager": asynccontextmanager, "suppress": suppress,
            "CAMPAIGN_RUNNING_TIMEOUT_SECONDS": 600,
            "os": os, "UPLOAD_FOLDER": firmware_directory.name,
            "get_sha256": lambda path: "test-checksum"
        }
        self.namespace["INVENTORY_FIELDS"] = tuple(
            (name, field["offset"], field["length"]) for name, field in inventory_fixture().items()
        )
        self.namespace["router"] = self.namespace["app"]
        self.namespace["database"] = SimpleNamespace(
            conn=self.database, cursor=self.namespace["cursor"], ensure_connection=lambda: None,
            initialize_database=lambda: None, close_database=lambda: None
        )
        self.namespace["state"] = SimpleNamespace(
            connected_tbms=self.namespace["connected_tbms"], pending_tbms=self.namespace["pending_tbms"],
            pending_auth=self.namespace["pending_auth"], pending_inventory={},
            logs=[], add_log=self.namespace["add_log"]
        )
        self.namespace["settings"] = SimpleNamespace(
            AUTH_SECRET="secret", UPLOAD_FOLDER=firmware_directory.name,
            CAPTURE_FOLDER=firmware_directory.name,
            PUBLIC_URL="https://fota-server-v3-0.onrender.com",
            CAMPAIGN_ACK_TIMEOUT_SECONDS=600, CAMPAIGN_RUNNING_TIMEOUT_SECONDS=600,
            CAMPAIGN_WATCHDOG_INTERVAL_SECONDS=5, CAMPAIGN_RETRY_DELAY_SECONDS=30,
            CAMPAIGN_MAX_RETRIES=10, CAMPAIGN_AUTO_CLOSE_DAYS=30
        )
        self.namespace["storage"] = SimpleNamespace(get_sha256=self.namespace["get_sha256"])
        load_server_functions(self.namespace, {
            "stop_campaign", "websocket_endpoint", "campaign", "execute_campaign", "get_campaigns",
            "migrate_spaak_schema",
            "is_active_campaign_status", "campaign_timeout_error", "initialize_campaign_timers", "expire_stalled_campaigns",
            "close_expired_campaigns",
            "campaign_progress_value", "campaign_lifespan", "campaign_payload", "fail_campaign", "campaign_watchdog",
            "dispatch_waiting_campaigns", "record_campaign_event", "format_epoch", "start_scheduled_campaigns",
            "validate_sgw_report",
            "acknowledge_report",
            "validate_inventory",
        })

    def status(self):
        return self.database.execute("SELECT status FROM campaigns").fetchone()[0]

    async def test_stop_active_and_notify(self):
        for status in ("sent", "acknowledged", "Downloading 35%", "running"):
            with self.subTest(status=status):
                self.database.execute("UPDATE campaigns SET status=?", (status,))
                socket = TestSocket()
                self.namespace["connected_tbms"]["VIN1"] = socket
                result = await self.namespace["stop_campaign"]("campaign-1")
                self.assertEqual(self.status(), "stopped")
                self.assertTrue(result["device_notified"])
                self.assertEqual(socket.sent, [{"type": "stop_campaign", "campaign_id": "campaign-1"}])

    async def test_terminal_campaigns_rejected(self):
        for status in ("completed", "executed", "closed", "failed", "send_failed", "checksum_failed", "transfer_failed"):
            with self.subTest(status=status):
                self.database.execute("UPDATE campaigns SET status=?", (status,))
                with self.assertRaises(HTTPException) as raised:
                    await self.namespace["stop_campaign"]("campaign-1")
                self.assertEqual(raised.exception.status_code, 409)
                self.assertEqual(self.status(), status)

    async def test_offline_stop_is_persistent_and_idempotent(self):
        for attempt in range(2):
            result = await self.namespace["stop_campaign"]("campaign-1")
            self.assertEqual(result["status"], "stopped")
            self.assertFalse(result["device_notified"])
            self.assertEqual(self.status(), "stopped")

    async def test_stop_before_execution_is_rejected(self):
        for status in ("pending", "created"):
            with self.subTest(status=status):
                self.database.execute("UPDATE campaigns SET status=?", (status,))
                with self.assertRaises(HTTPException) as raised:
                    await self.namespace["stop_campaign"]("campaign-1")
                self.assertEqual(raised.exception.status_code, 409)
                self.assertEqual(raised.exception.args[0]["code"], "CAMPAIGN_NOT_EXECUTED")
                self.assertEqual(self.status(), status)

    async def test_notification_failure_keeps_stopped_status(self):
        self.namespace["connected_tbms"]["VIN1"] = TestSocket(fail_send=True)
        result = await self.namespace["stop_campaign"]("campaign-1")
        self.assertFalse(result["device_notified"])
        self.assertEqual(self.status(), "stopped")

    async def test_missing_campaign(self):
        with self.assertRaises(HTTPException) as raised:
            await self.namespace["stop_campaign"]("missing")
        self.assertEqual(raised.exception.status_code, 404)

    async def create_draft(self):
        return await self.namespace["campaign"](
            campaign_id="draft-1", vin="VIN1", campaign_name="Gateway update",
            sgw_firmware="sgw.bin", execute=False
        )

    async def test_create_execute_stop_lifecycle(self):
        self.assertEqual((await self.create_draft())["status"], "created")
        self.database.execute("DELETE FROM campaigns WHERE campaign_id='campaign-1'")
        with self.assertRaises(HTTPException) as raised:
            await self.namespace["stop_campaign"]("draft-1")
        self.assertEqual(raised.exception.status_code, 409)
        async def execute(socket):
            result = await self.namespace["execute_campaign"]("draft-1")
            self.assertEqual(result["status"], "waiting_vehicle")
            self.assertFalse(any(message["type"] == "campaign" for message in socket.sent))
        socket = await self.send_device_messages([{"type": "heartbeat"}], on_approved=execute)
        self.assertEqual(socket.sent[-1]["type"], "campaign")
        self.assertEqual(socket.sent[-1]["sgw_firmware"], "sgw.bin")
        result = await self.namespace["stop_campaign"]("draft-1")
        self.assertEqual(result["status"], "stopped")
        with self.assertRaises(HTTPException) as raised:
            await self.namespace["execute_campaign"]("draft-1")
        self.assertEqual(raised.exception.status_code, 409)

    async def test_offline_execute_waits_for_vehicle_ping(self):
        await self.create_draft()
        self.database.execute("DELETE FROM campaigns WHERE campaign_id='campaign-1'")
        await self.send_device_messages([{"type": "heartbeat"}])
        self.assertEqual(self.status(), "pending")
        result = await self.namespace["execute_campaign"]("draft-1")
        self.assertEqual((result["status"], self.status()), ("waiting_vehicle", "waiting_vehicle"))
        with self.assertRaises(HTTPException) as raised:
            await self.namespace["execute_campaign"]("draft-1")
        self.assertEqual(raised.exception.status_code, 409)
        authentication = [
            {"type": "register_request", "vin": "VIN1", "inventory": inventory_fixture()},
            {"type": "auth_response", "vin": "VIN1", "response": hashlib.sha256(b"challengesecret").hexdigest()},
            {"type": "heartbeat", "vin": "VIN1", "inventory": inventory_fixture()}
        ]
        socket = TestSocket(authentication)
        await self.namespace["websocket_endpoint"](socket)
        self.assertEqual([message["type"] for message in socket.sent], ["challenge", "auth_passed", "approved", "campaign"])
        self.assertEqual(socket.sent[-1]["campaign_id"], "draft-1")
        row = self.database.execute("SELECT status, retry_count, execution_started_at FROM campaigns").fetchone()
        self.assertEqual(row[:2], ("sent", 0))
        self.assertIsNotNone(row[2])

    async def test_waiting_vehicle_campaign_can_be_stopped(self):
        await self.create_draft()
        await self.namespace["execute_campaign"]("draft-1")
        result = await self.namespace["stop_campaign"]("draft-1")
        self.assertEqual(result["status"], "stopped")

    async def test_duplicate_execution_sends_only_once(self):
        await self.create_draft()
        self.database.execute("DELETE FROM campaigns WHERE campaign_id='campaign-1'")
        async def execute(socket):
            await self.namespace["execute_campaign"]("draft-1")
            with self.assertRaises(HTTPException) as raised:
                await self.namespace["execute_campaign"]("draft-1")
            self.assertEqual(raised.exception.status_code, 409)
            self.assertFalse(any(message["type"] == "campaign" for message in socket.sent))
        socket = await self.send_device_messages([{"type": "heartbeat"}, {"type": "heartbeat"}], on_approved=execute)
        self.assertEqual(sum(message["type"] == "campaign" for message in socket.sent), 1)

    async def test_duplicate_draft_rejected(self):
        await self.create_draft()
        with self.assertRaises(HTTPException) as raised:
            await self.create_draft()
        self.assertEqual(raised.exception.status_code, 409)

    async def test_campaigns_are_returned_newest_first(self):
        await self.create_draft()
        self.database.execute("UPDATE campaigns SET created_at='2026-11-06T09:00:00+00:00' WHERE campaign_id='campaign-1'")
        self.database.execute("UPDATE campaigns SET created_at='2026-11-06T10:00:00+00:00' WHERE campaign_id='draft-1'")
        self.database.execute("INSERT INTO campaigns (campaign_id, vin, status, created_at) VALUES ('legacy', 'VIN1', 'completed', NULL)")
        campaigns = await self.namespace["get_campaigns"]()
        self.assertEqual([campaign["campaign_id"] for campaign in campaigns], ["draft-1", "campaign-1", "legacy"])
        self.assertEqual(campaigns[0]["created_at"], "2026-11-06T10:00:00+00:00")
        self.assertIsNone(campaigns[-1]["created_at"])

    async def test_execution_preserves_creation_timestamp(self):
        await self.create_draft()
        created_at = self.database.execute("SELECT created_at FROM campaigns WHERE campaign_id='draft-1'").fetchone()[0]
        self.assertIsNotNone(created_at)
        self.namespace["connected_tbms"]["VIN1"] = TestSocket()
        await self.namespace["execute_campaign"]("draft-1")
        after_execution = self.database.execute("SELECT created_at FROM campaigns WHERE campaign_id='draft-1'").fetchone()[0]
        self.assertEqual(after_execution, created_at)

    async def test_spaak_campaign_execution_and_completion(self):
        self.database.execute("DELETE FROM campaigns WHERE campaign_id='campaign-1'")
        result = await self.namespace["campaign"](
            campaign_id="spaak-campaign", vin="VIN1", campaign_name="SPAAK update",
            spaak_firmware="spaak.bin", execute=False
        )
        self.assertEqual(result["status"], "created")
        await self.namespace["execute_campaign"]("spaak-campaign")
        socket = await self.send_device_messages([{"type": "heartbeat"}])
        payload = socket.sent[-1]
        self.assertEqual(payload["target_ecu"], "SPAAK")
        self.assertFalse(any("version" in key for key in payload))
        self.assertEqual(payload["spaak_firmware"], "spaak.bin")
        self.assertFalse(any("bcm" in key.lower() for key in payload))
        self.namespace["connected_tbms"].clear()
        await self.send_device_messages([{"type": "completed", "campaign_id": "spaak-campaign",
                                         "target_ecu": "SPAAK", "spaak_version": "3.0"}])
        self.assertEqual(self.database.execute("SELECT spaak_version FROM registered_tbms").fetchone()[0], "1.0")

    async def test_existing_database_is_migrated_without_data_loss(self):
        self.database.execute("ALTER TABLE campaigns RENAME COLUMN spaak_firmware TO bcm_firmware")
        self.database.execute("UPDATE campaigns SET target_ecu='BCM', bcm_firmware='existing.bin'")
        for attempt in range(2):
            self.namespace["migrate_spaak_schema"](SchemaCursor(self.database))
        self.assertEqual(self.database.execute("SELECT spaak_version FROM registered_tbms").fetchone()[0], "1.0")
        row = self.database.execute("SELECT target_ecu, spaak_firmware FROM campaigns").fetchone()
        self.assertEqual(row, ("SPAAK", "existing.bin"))

    async def send_device_messages(self, messages, on_approved=None):
        authentication = [
            {"type": "register_request", "vin": "VIN1", "inventory": inventory_fixture()},
            {"type": "auth_response", "vin": "VIN1",
             "response": hashlib.sha256(b"challengesecret").hexdigest()}
        ]
        messages = [
            {"vin": "VIN1", "inventory": inventory_fixture(), **message}
            if message["type"] in ("heartbeat", "campaign_request") else message
            for message in messages
        ]
        socket = TestSocket(authentication + messages, on_approved=on_approved)
        await self.namespace["websocket_endpoint"](socket)
        return socket

    async def test_late_messages_cannot_reopen_stopped_campaign(self):
        self.database.execute("UPDATE campaigns SET status='stopped'")
        messages = [{"type": kind, "campaign_id": "campaign-1", "progress": 80,
                     "target_ecu": "BOTH", "sgw_version": "2.0", "spaak_version": "2.0"}
                    for kind in ("campaign_ack", "progress", "completed", "checksum_failed", "campaign_failed", "transfer_failed")]
        await self.send_device_messages(messages)
        self.assertEqual(self.status(), "stopped")
        versions = self.database.execute("SELECT sgw_version, spaak_version FROM registered_tbms").fetchone()
        self.assertEqual(versions, ("1.0", "1.0"))

    async def test_device_failure_is_recorded(self):
        await self.send_device_messages([{"type": "campaign_failed", "campaign_id": "campaign-1"}])
        self.assertEqual(self.status(), "failed")

    async def test_sgw_traffic_is_logged_for_approved_vehicle_only(self):
        logs = []
        self.namespace["state"].add_log = logs.append
        await self.send_device_messages([
            {"type": "sgw_capture", "status": "started", "detail": "interface=eth0"},
            {"type": "sgw_traffic", "lines": ["10:00:00 ec:fa:03:00:cb:11 > aa:bb IPv4 udp 64"], "dropped": 3},
            {"type": "tbm_log", "lines": ["10:00:01.000 [TBM] VEHICLE CONNECTION APPROVED"], "dropped": 0}
        ])
        self.assertTrue(any("[TBM][LOG] vin=VIN1 10:00:01.000 [TBM] VEHICLE CONNECTION APPROVED" in line for line in logs))
        self.assertFalse(any("[WS][RX]" in line and "tbm_log" in line for line in logs))
        self.assertTrue(any("[SGW][CAPTURE_STARTED] vin=VIN1 interface=eth0" in line for line in logs))
        self.assertTrue(any("[SGW][TRAFFIC] vin=VIN1 10:00:00 ec:fa:03:00:cb:11" in line for line in logs))
        self.assertTrue(any("[SGW][TRAFFIC_SUMMARIZED] vin=VIN1 3 more" in line for line in logs))
        self.assertFalse(any("[WS][RX]" in line and "sgw_traffic" in line for line in logs))
        logs.clear()
        await self.namespace["websocket_endpoint"](TestSocket([{"type": "sgw_traffic", "lines": ["spoof"]}]))
        self.assertFalse(any("[SGW][TRAFFIC]" in line for line in logs))

    async def test_failed_campaign_is_retried_only_when_vehicle_pings(self):
        await self.namespace["campaign"](
            campaign_id="retry-1", vin="VIN1", campaign_name="Retry update",
            sgw_firmware="sgw.bin", execute=False, max_retries=2
        )
        self.database.execute("DELETE FROM campaigns WHERE campaign_id='campaign-1'")
        socket = TestSocket()
        self.namespace["connected_tbms"]["VIN1"] = socket
        await self.namespace["execute_campaign"]("retry-1")
        self.namespace["connected_tbms"].clear()
        await self.send_device_messages([{"type": "heartbeat"}])
        await self.send_device_messages([{"type": "campaign_failed", "campaign_id": "retry-1", "reason": "Download failed"}])
        self.assertEqual(self.status(), "waiting_retry")
        self.database.execute("UPDATE campaigns SET failed_at=1")
        await self.send_device_messages([{"type": "heartbeat"}])
        self.assertEqual(self.database.execute("SELECT status, retry_count FROM campaigns").fetchone(), ("sent", 1))
        await self.send_device_messages([{"type": "campaign_failed", "campaign_id": "retry-1"}])
        self.database.execute("UPDATE campaigns SET failed_at=1")
        await self.send_device_messages([{"type": "heartbeat"}])
        await self.send_device_messages([{"type": "campaign_failed", "campaign_id": "retry-1"}])
        self.assertEqual(self.database.execute("SELECT status, retry_count FROM campaigns").fetchone(), ("failed", 2))
        history = [row[0] for row in self.database.execute("SELECT event_type FROM campaign_events ORDER BY id")]
        self.assertEqual(history[:4], [
            "Campaign Created", "Waiting for Vehicle VIN Ping", "Campaign Sent", "Failed - Waiting for Retry"
        ])
        self.assertIn("Retry 2 Triggered", history)
        self.assertEqual(history[-1], "Failed")

    async def test_retry_waits_for_delay_and_is_stoppable(self):
        self.database.execute("UPDATE campaigns SET status='waiting_retry', max_retries=1, failed_at=?", (time.time(),))
        await self.send_device_messages([{"type": "heartbeat"}])
        self.assertEqual(self.status(), "waiting_retry")
        result = await self.namespace["stop_campaign"]("campaign-1")
        self.assertEqual((result["status"], self.status()), ("stopped", "stopped"))

    async def test_invalid_retry_count_rejected(self):
        with self.assertRaises(HTTPException) as raised:
            await self.namespace["campaign"](
                campaign_id="bad", vin="VIN1", campaign_name="x",
                sgw_firmware="sgw.bin", execute=False, max_retries=11
            )
        self.assertEqual(raised.exception.status_code, 422)

    async def create_mode_campaign(self, initiation, scheduled_at=None):
        self.database.execute("DELETE FROM campaigns")
        result = await self.namespace["campaign"](
            campaign_id="mode-1", vin="VIN1", campaign_name="Mode",
            sgw_firmware="sgw.bin", execute=False, initiation=initiation, scheduled_at=scheduled_at,
            description="Gateway fix"
        )
        return result

    async def test_scheduled_campaign_executes_automatically_when_online(self):
        result = await self.create_mode_campaign("scheduled", time.time() + 3600)
        self.assertEqual((result["status"], self.status()), ("scheduled", "scheduled"))
        self.assertEqual(self.database.execute("SELECT description FROM campaigns").fetchone()[0], "Gateway fix")
        with self.assertRaises(HTTPException):
            await self.namespace["execute_campaign"]("mode-1")
        socket = TestSocket()
        self.namespace["connected_tbms"]["VIN1"] = socket
        self.assertEqual(await self.namespace["start_scheduled_campaigns"](), [])
        self.assertEqual(socket.sent, [])
        self.database.execute("UPDATE campaigns SET scheduled_at=?", (time.time() - 1,))
        started = await self.namespace["start_scheduled_campaigns"]()
        self.assertEqual(started, [{"campaign_id": "mode-1", "status": "waiting_vehicle"}])
        self.assertEqual(socket.sent, [])
        self.namespace["connected_tbms"].clear()
        socket = await self.send_device_messages([{"type": "heartbeat"}])
        self.assertEqual((self.status(), socket.sent[-1]["type"]), ("sent", "campaign"))

    async def test_scheduled_campaign_waits_for_offline_vehicle_ping(self):
        await self.create_mode_campaign("scheduled", time.time() + 3600)
        self.database.execute("UPDATE campaigns SET scheduled_at=?", (time.time() - 1,))
        await self.namespace["start_scheduled_campaigns"]()
        self.assertEqual(self.status(), "waiting_vehicle")
        await self.send_device_messages([{"type": "heartbeat"}])
        self.assertEqual(self.status(), "sent")

    async def test_scheduled_campaign_can_be_cancelled(self):
        await self.create_mode_campaign("scheduled", time.time() + 3600)
        self.assertEqual((await self.namespace["stop_campaign"]("mode-1"))["status"], "stopped")
        self.database.execute("UPDATE campaigns SET scheduled_at=?", (time.time() - 1,))
        self.assertEqual(await self.namespace["start_scheduled_campaigns"](), [])
        self.assertEqual(self.status(), "stopped")

    async def test_invalid_schedule_and_initiation_rejected(self):
        for initiation, scheduled_at in (("scheduled", None), ("scheduled", time.time() - 10), ("urgent", None), ("none", None)):
            with self.subTest(initiation=initiation, scheduled_at=scheduled_at):
                with self.assertRaises(HTTPException) as raised:
                    await self.namespace["campaign"](
                        campaign_id="bad", vin="VIN1", campaign_name="x",
                        sgw_firmware="sgw.bin", execute=False, initiation=initiation, scheduled_at=scheduled_at
                    )
                self.assertEqual(raised.exception.status_code, 422)

    def set_campaign_timers(self, status, heartbeat_at, progress_at):
        self.database.execute(
            "UPDATE campaigns SET status=?, execution_started_at=1, last_heartbeat_at=?, last_progress_at=?",
            (status, heartbeat_at, progress_at)
        )

    async def test_watchdog_fails_and_stops_missing_heartbeat(self):
        self.set_campaign_timers("running", 400, 999)
        socket = TestSocket()
        self.namespace["connected_tbms"]["VIN1"] = socket
        failures = await self.namespace["expire_stalled_campaigns"](1000)
        self.assertEqual(self.status(), "failed")
        self.assertEqual(failures[0]["error_code"], "HEARTBEAT_TIMEOUT")
        self.assertTrue(failures[0]["device_notified"])
        self.assertEqual(socket.sent[0]["type"], "stop_campaign")
        self.assertEqual(socket.sent[0]["error_code"], "HEARTBEAT_TIMEOUT")
        stored = (await self.namespace["get_campaigns"]())[0]
        self.assertEqual(stored["error_code"], "HEARTBEAT_TIMEOUT")
        self.assertEqual(stored["failed_at"], 1000)
        self.assertTrue(stored["error_message"])
        self.assertEqual(await self.namespace["expire_stalled_campaigns"](1100), [])
        self.assertEqual(len(socket.sent), 1)

    async def test_watchdog_detects_ack_and_running_stalls(self):
        for status, code in (("sent", "ACK_TIMEOUT"), ("acknowledged", "ACK_TIMEOUT"),
                             ("running", "RUNNING_TIMEOUT"), ("Downloading 35%", "RUNNING_TIMEOUT")):
            with self.subTest(status=status):
                self.set_campaign_timers(status, 999, 400)
                failures = await self.namespace["expire_stalled_campaigns"](1000)
                self.assertEqual(self.status(), "failed")
                self.assertEqual(failures[0]["error_code"], code)

    async def test_watchdog_persists_failure_when_device_is_offline(self):
        self.set_campaign_timers("running", 400, 999)
        failures = await self.namespace["expire_stalled_campaigns"](1000)
        self.assertEqual(self.status(), "failed")
        self.assertFalse(failures[0]["device_notified"])

    async def test_watchdog_does_not_fail_active_or_pending_campaigns(self):
        for status in ("pending", "created", "completed", "stopped", "failed", "running"):
            self.set_campaign_timers(status, 999, 999)
            self.assertEqual(await self.namespace["expire_stalled_campaigns"](1000), [])
            self.assertEqual(self.status(), status)

    async def test_watchdog_initializes_legacy_timers_only_once(self):
        self.assertEqual(await self.namespace["expire_stalled_campaigns"](1000), [])
        self.assertEqual(await self.namespace["expire_stalled_campaigns"](1599), [])
        failures = await self.namespace["expire_stalled_campaigns"](1600)
        self.assertEqual(failures[0]["error_code"], "HEARTBEAT_TIMEOUT")

    async def test_dispatch_starts_persistent_timeout_timers_after_inventory_ping(self):
        await self.create_draft()
        self.database.execute("DELETE FROM campaigns WHERE campaign_id='campaign-1'")
        self.assertIsNone(self.database.execute("SELECT execution_started_at FROM campaigns WHERE campaign_id='draft-1'").fetchone()[0])
        self.namespace["connected_tbms"]["VIN1"] = TestSocket()
        await self.namespace["execute_campaign"]("draft-1")
        self.assertEqual(self.database.execute(
            "SELECT execution_started_at, last_heartbeat_at, last_progress_at FROM campaigns WHERE campaign_id='draft-1'"
        ).fetchone(), (None, None, None))
        self.namespace["connected_tbms"].clear()
        await self.send_device_messages([{"type": "heartbeat"}])
        started, heartbeat_at, progress_at = self.database.execute(
            "SELECT execution_started_at, last_heartbeat_at, last_progress_at FROM campaigns WHERE campaign_id='draft-1'"
        ).fetchone()
        self.assertIsNotNone(started)
        self.assertEqual((heartbeat_at, progress_at), (started, started))

    async def test_heartbeat_refreshes_only_the_heartbeat_timer(self):
        self.set_campaign_timers("running", 400, 999)
        with patch.object(time, "time", return_value=900):
            await self.send_device_messages([{"type": "heartbeat"}])
        timers = self.database.execute("SELECT last_heartbeat_at, last_progress_at FROM campaigns").fetchone()
        self.assertEqual(timers, (900, 999))
        self.assertEqual(await self.namespace["expire_stalled_campaigns"](1000), [])

    async def test_repeated_ack_does_not_reset_stall_deadline(self):
        self.set_campaign_timers("acknowledged", 999, 400)
        with patch.object(time, "time", return_value=1000):
            await self.send_device_messages([{"type": "campaign_ack", "campaign_id": "campaign-1"}])
        self.assertEqual(self.database.execute("SELECT last_progress_at FROM campaigns").fetchone()[0], 400)
        failures = await self.namespace["expire_stalled_campaigns"](1000)
        self.assertEqual(failures[0]["error_code"], "ACK_TIMEOUT")

    async def test_first_ack_starts_new_stage_deadline(self):
        self.set_campaign_timers("sent", 999, 400)
        with patch.object(time, "time", return_value=900):
            await self.send_device_messages([{"type": "campaign_ack", "campaign_id": "campaign-1"}])
        self.assertEqual(self.status(), "acknowledged")
        self.assertEqual(self.database.execute("SELECT last_progress_at FROM campaigns").fetchone()[0], 900)
        self.assertEqual(await self.namespace["expire_stalled_campaigns"](1000), [])

    async def test_only_advancing_progress_resets_stall_deadline(self):
        self.set_campaign_timers("Downloading 20%", 999, 400)
        with patch.object(time, "time", return_value=900):
            await self.send_device_messages([{"type": "progress", "campaign_id": "campaign-1", "progress": 40}])
        with patch.object(time, "time", return_value=1000):
            await self.send_device_messages([
                {"type": "progress", "campaign_id": "campaign-1", "progress": 40},
                {"type": "progress", "campaign_id": "campaign-1", "progress": 10}
            ])
        self.assertEqual(self.status(), "Downloading 40%")
        self.assertEqual(self.database.execute("SELECT last_progress_at FROM campaigns").fetchone()[0], 900)
        self.assertEqual(await self.namespace["expire_stalled_campaigns"](1499), [])
        failures = await self.namespace["expire_stalled_campaigns"](1500)
        self.assertEqual(failures[0]["error_code"], "RUNNING_TIMEOUT")

    async def test_repeated_running_message_does_not_reset_deadline(self):
        self.set_campaign_timers("running", 999, 400)
        with patch.object(time, "time", return_value=1000):
            await self.send_device_messages([{"type": "running", "campaign_id": "campaign-1"}])
        self.assertEqual(self.database.execute("SELECT last_progress_at FROM campaigns").fetchone()[0], 400)

    async def test_timeout_failure_cannot_be_overwritten_by_late_device_messages(self):
        self.set_campaign_timers("running", 400, 999)
        await self.namespace["expire_stalled_campaigns"](1000)
        messages = [{"type": kind, "campaign_id": "campaign-1", "progress": 100,
                     "target_ecu": "BOTH", "sgw_version": "9.0", "spaak_version": "9.0"}
                    for kind in ("campaign_ack", "running", "progress", "completed", "checksum_failed", "campaign_failed", "transfer_failed", "heartbeat")]
        await self.send_device_messages(messages)
        self.assertEqual(self.status(), "failed")
        self.assertEqual(self.database.execute("SELECT error_code FROM campaigns").fetchone()[0], "HEARTBEAT_TIMEOUT")
        self.assertEqual(self.database.execute("SELECT sgw_version, spaak_version FROM registered_tbms").fetchone(), ("1.0", "1.0"))

    async def test_stale_watchdog_snapshot_does_not_fail_refreshed_campaign(self):
        self.set_campaign_timers("running", 400, 999)
        original_fetchall = self.namespace["cursor"].fetchall
        def refreshed_snapshot():
            rows = original_fetchall()
            self.database.execute("UPDATE campaigns SET last_heartbeat_at=1000")
            return rows
        with patch.object(self.namespace["cursor"], "fetchall", side_effect=refreshed_snapshot):
            self.assertEqual(await self.namespace["expire_stalled_campaigns"](1000), [])
        self.assertEqual(self.status(), "running")

    async def test_failed_notification_does_not_undo_timeout_failure(self):
        self.set_campaign_timers("running", 400, 999)
        self.namespace["connected_tbms"]["VIN1"] = TestSocket(fail_send=True)
        failures = await self.namespace["expire_stalled_campaigns"](1000)
        self.assertEqual(self.status(), "failed")
        self.assertFalse(failures[0]["device_notified"])

    async def test_unauthenticated_heartbeat_cannot_refresh_timers(self):
        self.set_campaign_timers("running", 400, 999)
        await self.namespace["websocket_endpoint"](TestSocket([{"type": "heartbeat", "vin": "VIN1"}]))
        self.assertEqual(self.database.execute("SELECT last_heartbeat_at FROM campaigns").fetchone()[0], 400)

    async def test_watchdog_lifespan_starts_and_cancels_worker(self):
        started = asyncio.Event()
        cancelled = asyncio.Event()
        async def worker():
            started.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()
        self.namespace["campaign_watchdog"] = worker
        async with self.namespace["campaign_lifespan"](None):
            await asyncio.wait_for(started.wait(), timeout=1)
        self.assertTrue(cancelled.is_set())

    async def test_device_messages_cannot_execute_pending_campaign(self):
        self.database.execute("UPDATE campaigns SET status='pending'")
        messages = [{"type": kind, "campaign_id": "campaign-1", "progress": 80,
                     "target_ecu": "SGW", "sgw_version": "2.0"}
                    for kind in ("campaign_ack", "progress", "completed", "checksum_failed", "campaign_failed", "transfer_failed")]
        await self.send_device_messages(messages)
        self.assertEqual(self.status(), "pending")
        self.assertEqual(self.database.execute("SELECT sgw_version FROM registered_tbms").fetchone()[0], "1.0")

    async def test_normal_completion_does_not_store_removed_versions(self):
        await self.send_device_messages([{"type": "completed", "campaign_id": "campaign-1",
                                         "target_ecu": "SGW", "sgw_version": "2.0"}])
        self.assertEqual(self.status(), "completed")
        self.assertEqual(self.database.execute("SELECT sgw_version FROM registered_tbms").fetchone()[0], "1.0")

    async def test_close_only_old_failed_and_stopped_campaigns_by_creation_date(self):
        now = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)
        cutoff = now - timedelta(days=30)
        records = [
            ("old-failed", "failed", (cutoff - timedelta(seconds=1)).isoformat(sep=" ")),
            ("old-send-failed", "send_failed", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("old-checksum-failed", "checksum_failed", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("old-stopped", "stopped", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("old-cancelled", "cancelled", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("exactly-thirty-days", "failed", cutoff.isoformat(sep=" ")),
            ("recent-failed", "failed", (cutoff + timedelta(seconds=1)).isoformat(sep=" ")),
            ("old-completed", "completed", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("old-executed", "executed", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("old-retry", "waiting_retry", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("old-running", "running", (cutoff - timedelta(days=1)).isoformat(sep=" ")),
            ("old-pending", "pending", (cutoff - timedelta(days=1)).isoformat(sep=" "))
        ]
        self.database.executemany(
            """INSERT INTO campaigns
            (campaign_id, vin, status, created_at)
            VALUES (?, 'VIN1', ?, ?)""",
            records
        )
        legacy_records = [
            ("legacy-stopped_20261020_1200", "stopped", None),
            ("recent-legacy-stopped_20261022_1200", "stopped", None)
        ]
        self.database.executemany(
            """INSERT INTO campaigns
            (campaign_id, vin, status, created_at)
            VALUES (?, 'VIN1', ?, ?)""",
            legacy_records
        )

        closed = self.namespace["close_expired_campaigns"](now=now)
        expected_closed = {record[0] for record in records[:5]} | {legacy_records[0][0]}
        self.assertEqual(set(closed), expected_closed)
        statuses = dict(self.database.execute("SELECT campaign_id, status FROM campaigns").fetchall())
        self.assertEqual(statuses[legacy_records[0][0]], "closed")
        self.assertEqual(statuses[legacy_records[1][0]], "stopped")
        self.assertEqual(statuses["exactly-thirty-days"], "failed")
        self.assertEqual(statuses["recent-failed"], "failed")
        self.assertEqual(statuses["old-completed"], "completed")
        self.assertEqual(statuses["old-executed"], "executed")
        self.assertEqual(statuses["old-retry"], "waiting_retry")
        self.assertEqual(statuses["old-running"], "running")
        self.assertEqual(statuses["old-pending"], "pending")
        self.assertEqual(self.database.execute(
            "SELECT COUNT(*) FROM campaign_events WHERE status='CLOSED'"
        ).fetchone()[0], len(expected_closed))

        created_at = (datetime.now(timezone.utc) - timedelta(days=31)).isoformat(sep=" ")
        self.database.execute(
            "INSERT INTO campaigns (campaign_id, vin, status, created_at) VALUES (?, 'VIN1', 'stopped', ?)",
            ("closed-on-read", created_at)
        )
        await self.namespace["get_campaigns"]()
        self.assertEqual(self.database.execute(
            "SELECT status FROM campaigns WHERE campaign_id='closed-on-read'"
        ).fetchone()[0], "stopped")

class ModularApplicationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        import server
        from fota_server import application, campaigns, config, database, state, vehicles, websocket

        self.entrypoint = server
        self.application = application
        self.campaigns = campaigns
        self.settings = config
        self.database_module = database
        self.state = state
        self.vehicles = vehicles
        self.websocket_module = websocket
        self.database = sqlite3.connect(":memory:")
        self.addCleanup(self.database.close)
        self.database.executescript("""
            CREATE TABLE campaigns (
                campaign_id TEXT PRIMARY KEY, vin TEXT, status TEXT, target_ecu TEXT,
                campaign_name TEXT, sgw_target_version TEXT, spaak_target_version TEXT,
                sgw_firmware TEXT, spaak_firmware TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP,
                execution_started_at REAL, last_heartbeat_at REAL, last_progress_at REAL,
                failed_at REAL, error_code TEXT, error_message TEXT,
                max_retries INTEGER DEFAULT 0, retry_count INTEGER DEFAULT 0, completed_at REAL, stopped_at REAL,
                initiation TEXT DEFAULT 'immediate', scheduled_at REAL, description TEXT, package_name TEXT,
                sgw_status TEXT, sgw_erc INTEGER, sgw_report TEXT,
                attempt_id TEXT, stage TEXT, bytes_sent INTEGER DEFAULT 0, total_bytes INTEGER DEFAULT 0,
                verified_files TEXT DEFAULT '[]', error_retryable INTEGER, recovery_required INTEGER DEFAULT 0
            );
            CREATE TABLE device_reports (vin TEXT, message_id TEXT, campaign_id TEXT, PRIMARY KEY(vin, message_id));
            CREATE TABLE campaign_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT, campaign_id TEXT, vin TEXT, event_type TEXT,
                status TEXT, detail TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP
            );
            CREATE TABLE registered_tbms (
                vin TEXT PRIMARY KEY, sgw_version TEXT, spaak_version TEXT, added_on TEXT, inventory TEXT
            );
            INSERT INTO registered_tbms (vin, sgw_version, spaak_version, added_on)
            VALUES ('VIN1', '1.0', '1.0', '2026-11-06T09:00:00Z');
        """)
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        (Path(directory.name) / "sgw.bin").write_bytes(b"firmware")
        patches = [
            patch.object(database, "conn", self.database),
            patch.object(database, "cursor", DatabaseCursor(self.database)),
            patch.object(database, "ensure_connection", lambda: None),
            patch.object(config, "UPLOAD_FOLDER", directory.name),
            patch.object(config, "CAPTURE_FOLDER", str(Path(directory.name) / "captures")),
            patch.object(state, "pending_auth", {}),
            patch.object(state, "pending_tbms", {}),
            patch.object(state, "pending_inventory", {}),
            patch.object(state, "connected_tbms", {}),
            patch.object(state, "logs", []),
            patch.object(state, "add_log", lambda message: state.logs.append(message)),
        ]
        for replacement in patches:
            replacement.start()
            self.addCleanup(replacement.stop)
        self.app = application.create_app()

    async def request_raw(self, method, path, parameters=None, body=b"", headers=()):
        messages = []
        response_complete = asyncio.Event()
        request_delivered = False
        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
            "http_version": "1.1", "method": method, "scheme": "http", "path": path,
            "raw_path": path.encode(), "query_string": urlencode(parameters or {}).encode(),
            "root_path": "", "headers": [(b"host", b"testserver"), *headers],
            "client": ("127.0.0.1", 1234), "server": ("testserver", 80)
        }

        async def receive():
            nonlocal request_delivered
            if not request_delivered:
                request_delivered = True
                return {"type": "http.request", "body": body, "more_body": False}
            await response_complete.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            messages.append(message)
            if message["type"] == "http.response.body" and not message.get("more_body", False):
                response_complete.set()

        await self.app(scope, receive, send)
        status = next(message["status"] for message in messages if message["type"] == "http.response.start")
        response_headers = next(message["headers"] for message in messages if message["type"] == "http.response.start")
        body = b"".join(message.get("body", b"") for message in messages)
        return status, dict(response_headers), body

    async def request(self, method, path, parameters=None):
        status, _, body = await self.request_raw(method, path, parameters)
        return status, json.loads(body)

    async def test_all_http_endpoints_remain_registered(self):
        expected = {
            ("get", "/"), ("get", "/health/ready"), ("get", "/pending"), ("get", "/tbms"),
            ("get", "/logs"), ("get", "/logs/updates"), ("delete", "/logs"),
            ("get", "/download_logs"), ("get", "/campaigns"),
            ("get", "/campaigns/summary"), ("get", "/campaigns/page"),
            ("put", "/upload_capture"),
            ("post", "/campaign"), ("delete", "/campaign/{campaign_id}"), ("get", "/campaign/{campaign_id}"),
            ("post", "/campaign/{campaign_id}/execute"), ("post", "/campaign/{campaign_id}/stop"),
            ("get", "/registered_tbms"), ("get", "/registered_tbm/{vin}"),
            ("delete", "/registered_tbm/{vin}"), ("post", "/register_tbm"),
            ("post", "/approve/{vin}"), ("post", "/reject/{vin}"),
            ("post", "/upload"), ("get", "/files/{filename}"),
            ("get", "/packages"), ("post", "/packages"),
            ("get", "/package_repository"), ("get", "/packages/{package_name}"),
            ("get", "/packages/{package_name}/download")
        }
        actual = {(method, path) for path, methods in self.app.openapi()["paths"].items() for method in methods}
        self.assertEqual(actual, expected)
        self.assertEqual(await self.request("GET", "/"), (200, {"status": "running"}))

    async def test_clear_logs_clears_activity_and_sgw_entries(self):
        self.state.logs[:] = ["activity entry", "[SGW][TRAFFIC] packet"]
        status, result = await self.request("DELETE", "/logs")
        self.assertEqual((status, result), (200, {"status": "cleared"}))
        self.assertEqual(await self.request("GET", "/logs"), (200, []))
        self.state.logs.append("new activity")
        self.assertEqual(await self.request("GET", "/logs"), (200, ["new activity"]))

    async def test_incremental_logs_return_only_entries_after_cursor(self):
        self.state.logs[:] = ["first entry"]
        self.state.log_sequences.clear()
        self.state.next_log_sequence = 0
        self.state.log_generation = "test-generation"

        status, initial = await self.request("GET", "/logs/updates")
        self.assertEqual(status, 200)
        self.assertTrue(initial["reset"])
        self.assertEqual([entry["message"] for entry in initial["entries"]], ["first entry"])

        self.state.logs.append("second entry")
        status, update = await self.request("GET", "/logs/updates", {
            "generation": initial["generation"], "after": initial["cursor"]
        })
        self.assertEqual(status, 200)
        self.assertFalse(update["reset"])
        self.assertEqual([entry["message"] for entry in update["entries"]], ["second entry"])

    async def test_download_logs_zip_contains_text_log_and_uploaded_pcapng(self):
        capture = b"\x0a\x0d\x0d\x0a" + b"pcapng test data"
        self.state.logs[:] = ["server log line"]
        status, headers, body = await self.request_raw("PUT", "/upload_capture", body=capture)
        self.assertEqual((status, json.loads(body)), (200, {"status": "uploaded", "size": len(capture)}))

        status, headers, body = await self.request_raw("GET", "/download_logs")
        self.assertEqual(status, 200)
        self.assertEqual(headers[b"content-type"], b"application/zip")
        self.assertRegex(headers[b"content-disposition"].decode(), r'FOTA_Logs_\d{8}_\d{6}\.zip')
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            self.assertEqual(set(archive.namelist()), {"FOTA_Server_Log.txt", "FOTA_Capture.pcapng"})
            self.assertIn(b"server log line", archive.read("FOTA_Server_Log.txt"))
            self.assertEqual(archive.read("FOTA_Capture.pcapng"), capture)

    async def test_download_logs_zip_includes_only_available_files(self):
        self.state.logs[:] = ["server log only"]
        status, _, body = await self.request_raw("GET", "/download_logs")
        self.assertEqual(status, 200)
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            self.assertEqual(archive.namelist(), ["FOTA_Server_Log.txt"])

        capture = b"\x0a\x0d\x0d\x0a" + b"capture only"
        await self.request_raw("PUT", "/upload_capture", body=capture)
        self.state.logs.clear()
        status, _, body = await self.request_raw("GET", "/download_logs")
        self.assertEqual(status, 200)
        with zipfile.ZipFile(io.BytesIO(body)) as archive:
            self.assertEqual(archive.namelist(), ["FOTA_Capture.pcapng"])
            self.assertEqual(archive.read("FOTA_Capture.pcapng"), capture)

        os.remove(Path(self.settings.CAPTURE_FOLDER) / "FOTA_Capture.pcapng")
        status, _, body = await self.request_raw("GET", "/download_logs")
        self.assertEqual(status, 404)
        self.assertEqual(json.loads(body)["detail"]["code"], "LOGS_NOT_FOUND")

    async def test_readiness_reports_database_health_without_leaking_errors(self):
        status, result = await self.request("GET", "/health/ready")
        self.assertEqual((status, result), (200, {"status": "ready", "checks": {"database": "ready"}}))
        with patch.object(self.database_module, "ensure_connection", side_effect=RuntimeError("private DB detail")):
            status, result = await self.request("GET", "/health/ready")
        self.assertEqual(status, 503)
        self.assertEqual(result, {"status": "not_ready", "checks": {"database": "unavailable"}})

    async def test_real_http_campaign_lifecycle(self):
        status, result = await self.request("POST", "/campaign", {
            "campaign_id": "http-campaign", "vin": "VIN1", "campaign_name": "HTTP release",
            "sgw_target_version": "2.0", "sgw_firmware": "sgw.bin", "execute": "false"
        })
        self.assertEqual((status, result["status"]), (200, "created"))
        status, result = await self.request("POST", "/campaign/http-campaign/stop")
        self.assertEqual(status, 409)
        self.assertEqual(result["detail"]["code"], "CAMPAIGN_NOT_EXECUTED")
        socket = TestSocket()
        self.state.connected_tbms["VIN1"] = socket
        status, result = await self.request("POST", "/campaign/http-campaign/execute")
        self.assertEqual((status, result["status"]), (200, "waiting_vehicle"))
        self.assertEqual(socket.sent, [])
        status, result = await self.request("POST", "/campaign/http-campaign/stop")
        self.assertEqual((status, result["status"]), (200, "stopped"))
        self.assertEqual(socket.sent[-1]["type"], "stop_campaign")
        status, result = await self.request("GET", "/campaigns")
        self.assertEqual((status, result[0]["status"]), (200, "stopped"))
        status, result = await self.request("GET", "/campaign/http-campaign")
        self.assertEqual((status, result["status"]), (200, "stopped"))
        self.assertEqual([event["event_type"] for event in result["history"]],
                         ["Stopped", "Waiting for Vehicle VIN Ping", "Campaign Created"])
        status, result = await self.request("GET", "/campaign/missing")
        self.assertEqual(status, 404)
        status, result = await self.request("GET", "/logs")
        self.assertEqual(status, 200)
        self.assertTrue(any("Campaign stopped" in message for message in result))

    async def test_campaign_summary_and_filtered_pages(self):
        now = datetime.now(timezone.utc)
        self.database.executemany(
            "INSERT INTO campaigns (campaign_id, vin, status, created_at) VALUES (?, ?, ?, ?)",
            [
                ("page-stopped-1", "VIN-A", "stopped", "2026-11-20T12:00:00+00:00"),
                ("page-stopped-2", "VIN-A", "stopped", "2026-11-19T12:00:00+00:00"),
                ("page-failed", "VIN-B", "failed", "2026-11-18T12:00:00+00:00"),
                ("page-recent", "VIN-C", "completed", (now - timedelta(days=1)).isoformat(sep=" ")),
                ("page-old", "VIN-C", "completed", (now - timedelta(days=60)).isoformat(sep=" ")),
                ("page-legacy-old_20260901_1200", "VIN-C", "stopped", None)
            ]
        )

        status, summary = await self.request("GET", "/campaigns/summary")
        self.assertEqual(status, 200)
        self.assertEqual(summary["status_counts"]["stopped"], 3)
        self.assertEqual(summary["status_counts"]["failed"], 1)

        status, unfiltered_page = await self.request("GET", "/campaigns/page", {
            "limit": 10, "offset": 0, "status": "", "vin": "", "search": "", "days": 0
        })
        self.assertEqual(status, 200)
        self.assertGreaterEqual(unfiltered_page["total"], 6)

        status, first_page = await self.request("GET", "/campaigns/page", {
            "limit": 1, "offset": 0, "status": "stopped", "vin": "VIN-A"
        })
        self.assertEqual(status, 200)
        self.assertEqual(first_page["total"], 2)
        self.assertTrue(first_page["has_more"])
        self.assertEqual([item["campaign_id"] for item in first_page["items"]], ["page-stopped-1"])

        status, second_page = await self.request("GET", "/campaigns/page", {
            "limit": 1, "offset": 1, "status": "stopped", "vin": "VIN-A"
        })
        self.assertEqual(status, 200)
        self.assertFalse(second_page["has_more"])
        self.assertEqual([item["campaign_id"] for item in second_page["items"]], ["page-stopped-2"])

        status, recent_page = await self.request("GET", "/campaigns/page", {
            "limit": 10, "offset": 0, "vin": "VIN-C", "days": 30
        })
        self.assertEqual(status, 200)
        self.assertEqual(recent_page["total"], 1)
        self.assertEqual([item["campaign_id"] for item in recent_page["items"]], ["page-recent"])

    async def test_actual_router_validates_vin_only_registration(self):
        status, result = await self.request("POST", "/register_tbm", {})
        self.assertEqual(status, 422)
        self.assertTrue(result["detail"])
        status, result = await self.request("POST", "/register_tbm", {"vin": "VIN2"})
        self.assertEqual((status, result["status"]), (200, "success"))
        status, result = await self.request("GET", "/registered_tbm/VIN2")
        self.assertEqual(status, 200)
        self.assertFalse(any("version" in field for field in result))

    async def test_packages_lists_only_root_folders_and_reports_github_failures(self):
        from fota_server import packages
        response = Mock()
        response.json.return_value = [
            {"type": "file", "name": "Readme.md"},
            {"type": "dir", "name": "SGW_SPAAK_Package"},
            {"type": "dir", "name": "SGW_Package"},
        ]
        for token in (None, "test-package-token"):
            with self.subTest(authenticated=bool(token)), \
                    patch.object(self.settings, "GITHUB_TOKEN", token), \
                    patch.object(packages.requests, "get", return_value=response) as get:
                self.assertEqual(await self.request("GET", "/packages"),
                                 (200, {"packages": ["SGW_Package", "SGW_SPAAK_Package"]}))
                self.assertEqual(get.call_args.args[0],
                                 f"https://api.github.com/repos/{self.settings.PACKAGE_REPOSITORY}/contents/")
                self.assertEqual(get.call_args.kwargs["timeout"], 15)
                expected_headers = {"Accept": "application/vnd.github+json"}
                if token:
                    expected_headers["Authorization"] = f"Bearer {token}"
                self.assertEqual(get.call_args.kwargs["headers"], expected_headers)
        with patch.object(packages.requests, "get", side_effect=packages.requests.Timeout("timed out")):
            status, result = await self.request("GET", "/packages")
        self.assertEqual(status, 502)
        self.assertIn("Unable to load", result["detail"])
        for entries in ({}, [{"type": "dir"}]):
            response.json.return_value = entries
            with self.subTest(entries=entries), patch.object(packages.requests, "get", return_value=response):
                self.assertEqual((await self.request("GET", "/packages"))[0], 502)

    async def test_firmware_repository_endpoints_are_removed(self):
        for method, path in (
            ("GET", "/github_test"), ("POST", "/upload_firmware"),
            ("GET", "/latest_firmware"), ("GET", "/firmware_history"), ("GET", "/download_firmware"),
        ):
            with self.subTest(path=path):
                self.assertEqual((await self.request(method, path))[0], 404)

    async def test_package_details_distinguish_empty_and_missing_binaries(self):
        from fota_server import packages

        response = Mock(ok=True)
        response.json.return_value = [
            {"type": "file", "name": "vsp.bin", "size": 9},
            {"type": "file", "name": "dp.bin", "size": 0},
            {"type": "dir", "name": "sig.bin", "size": 0},
        ]
        with patch.object(packages.requests, "request", return_value=response) as github:
            self.assertEqual(await self.request("GET", "/packages/SGW Package"), (200, {
                "package_name": "SGW Package",
                "files": [{"name": "vsp.bin", "size": 9}, {"name": "dp.bin", "size": 0}],
                "missing": ["dp.bin", "sig.bin"],
            }))
            self.assertTrue(github.call_args.args[1].endswith("/contents/SGW%20Package"))

    async def test_package_download_zips_folder_files(self):
        import io
        import zipfile
        from fota_server import packages

        listing = Mock(ok=True)
        listing.json.return_value = [
            {"type": "file", "name": "vsp.bin", "size": 4},
            {"type": "file", "name": "dp.bin", "size": 3},
            {"type": "dir", "name": "nested", "size": 0},
        ]
        binaries = [Mock(ok=True, content=b"vsp\0"), Mock(ok=True, content=b"dp\0")]
        with patch.object(packages.requests, "request", side_effect=[listing, *binaries]) as github:
            status, headers, body = await self.request_raw("GET", "/packages/SGW Package/download")
        self.assertEqual(status, 200)
        self.assertEqual(headers[b"content-type"], b"application/zip")
        self.assertIn(b'filename="SGW_Package.zip"', headers[b"content-disposition"])
        with zipfile.ZipFile(io.BytesIO(body)) as bundle:
            self.assertEqual({name: bundle.read(name) for name in bundle.namelist()},
                             {"SGW Package/vsp.bin": b"vsp\0", "SGW Package/dp.bin": b"dp\0"})
        self.assertTrue(github.call_args.args[1].endswith("/contents/SGW%20Package/dp.bin"))
        self.assertEqual(github.call_args.kwargs["headers"]["Accept"], "application/vnd.github.raw+json")

        listing.json.return_value = [{"type": "file", "name": "vsp.bin", "size": packages.PACKAGE_DOWNLOAD_MAX_BYTES + 1}]
        with patch.object(packages.requests, "request", return_value=listing) as github:
            self.assertEqual((await self.request("GET", "/packages/Big/download"))[0], 413)
            self.assertEqual(github.call_count, 1)

    async def send_package(self, name="Demo_Package", files=None):
        import requests

        if files is None:
            files = [("vsp.bin", b"vsp\0"), ("dp.bin", b"dp\0"), ("sig.bin", b"sig\0")]
        upload = requests.Request(
            "POST", "http://testserver/packages", data={"package_name": name},
            files=[("files", (filename, binary)) for filename, binary in files],
        ).prepare()
        status, _, body = await self.request_raw(
            "POST", "/packages", body=upload.body,
            headers=[(name.lower().encode(), value.encode()) for name, value in upload.headers.items()],
        )
        return status, json.loads(body)

    async def test_package_upload_rejects_unconfigured_and_invalid_requests(self):
        from fota_server import packages

        with patch.object(self.settings, "GITHUB_TOKEN", None), \
                patch.object(packages.requests, "request") as github:
            self.assertFalse((await self.request("GET", "/package_repository"))[1]["upload_enabled"])
            self.assertEqual((await self.send_package())[0], 503)
            with patch.object(self.settings, "GITHUB_TOKEN", "test-token"), \
                    patch.object(self.settings, "PACKAGE_FILE_MAX_BYTES", 8):
                self.assertTrue((await self.request("GET", "/package_repository"))[1]["upload_enabled"])
                for arguments, expected in [
                    ({"name": "../outside"}, 422),
                    ({"files": [("vsp.bin", b"x"), ("dp.bin", b"y")]}, 422),
                    ({"files": [("vsp.bin", b"x"), ("dp.bin", b"x"), ("dp.bin", b"y")]}, 422),
                    ({"files": [("vsp.bin", b"x"), ("dp.bin", b"y"), ("sig.bin", b"")]}, 422),
                    ({"files": [("vsp.bin", b"x"), ("dp.bin", b"y"), ("sig.bin", b"z" * 9)]}, 413),
                ]:
                    with self.subTest(arguments=arguments):
                        self.assertEqual((await self.send_package(**arguments))[0], expected)
            github.assert_not_called()

    async def test_package_upload_publishes_one_commit_and_never_overwrites_folders(self):
        from fota_server import packages

        def response(payload, status=200):
            answer = Mock(ok=status < 400, status_code=status)
            answer.json.return_value = payload
            return answer

        setup = [
            response({"default_branch": "release/demo"}),
            response({"object": {"sha": "parent"}}),
            response({"tree": {"sha": "original-tree"}}),
        ]
        writes = [
            response({"sha": sha}) for sha in ("vsp", "dp", "sig", "new-tree", "new-commit")
        ]
        with patch.object(self.settings, "GITHUB_TOKEN", "test-token"), \
                patch.object(packages.requests, "request") as github:
            github.side_effect = [*setup, response({"truncated": False, "tree": [{"path": "demo_package"}]})]
            self.assertEqual((await self.send_package())[0], 409)
            self.assertTrue(all(call.args[0] == "GET" for call in github.call_args_list))

            github.reset_mock()
            root = response({"truncated": False, "tree": [{"path": "README.md"}]})
            github.side_effect = [*setup, root, *writes, response({"object": {"sha": "new-commit"}})]
            self.assertEqual(await self.send_package(), (201, {
                "status": "created", "package_name": "Demo_Package", "commit": "new-commit",
            }))
            calls = github.call_args_list
            self.assertEqual([call.args[0] for call in calls], [
                "GET", "GET", "GET", "GET", "POST", "POST", "POST", "POST", "POST", "PATCH",
            ])
            for call, name in zip(calls[4:7], ("vsp", "dp", "sig")):
                self.assertTrue(call.args[1].endswith("/git/blobs"))
                self.assertEqual(base64.b64decode(call.kwargs["json"]["content"]), name.encode() + b"\0")
            self.assertEqual(calls[7].kwargs["json"], {
                "base_tree": "original-tree",
                "tree": [{"path": f"Demo_Package/{name}.bin", "mode": "100644", "type": "blob", "sha": name}
                         for name in ("vsp", "dp", "sig")],
            })
            self.assertEqual(calls[8].kwargs["json"]["parents"], ["parent"])
            self.assertTrue(calls[9].args[1].endswith("/git/refs/heads/release/demo"))
            self.assertEqual(calls[9].kwargs["json"], {"sha": "new-commit", "force": False})

            github.reset_mock()
            github.side_effect = [*setup, root, *writes, response({}, 422)]
            status, result = await self.send_package()
            self.assertEqual(status, 409)
            self.assertIn("Refresh before retrying", result["detail"])
            self.assertEqual(github.call_count, 10)

    async def create_package_campaign(self, target_ecu="SGW", **overrides):
        parameters = {
            "campaign_id": "package-campaign", "vin": "VIN1", "campaign_name": "Package receipt",
            "target_ecu": target_ecu, "package_name": "SGW_Package", "execute": "false",
            **overrides
        }
        with patch.object(self.campaigns, "get_packages", return_value={
            "packages": ["SGW_Package", "SGW_SPAAK_Package"]
        }):
            return await self.request("POST", "/campaign", parameters)

    async def test_package_campaign_validates_folder_ecu_and_rejects_mixed_firmware(self):
        for overrides in (
            {"package_name": "missing"}, {"package_name": "../SGW_Package"}, {"target_ecu": "UNKNOWN"},
            {"sgw_firmware": "sgw.bin"},
        ):
            with self.subTest(overrides=overrides):
                status, _ = await self.create_package_campaign(**overrides)
                self.assertEqual(status, 422)
        status, result = await self.create_package_campaign(package_name="")
        self.assertEqual((status, result["code"]), (200, "PACKAGE_REQUIRED"))
        with patch.object(self.campaigns, "get_packages", side_effect=
                          self.campaigns.HTTPException(status_code=502, detail="GitHub unavailable")):
            status, _ = await self.request("POST", "/campaign", {
                "campaign_id": "package-campaign", "vin": "VIN1", "campaign_name": "Package",
                "target_ecu": "SGW", "package_name": "SGW_Package", "execute": "false"
            })
        self.assertEqual(status, 502)
        self.assertEqual(self.database.execute("SELECT COUNT(*) FROM campaigns").fetchone()[0], 0)

    async def test_package_dispatch_waits_for_sgw_installation_without_inventing_versions(self):
        for target in ("SGW", "SPAAK", "BOTH"):
            with self.subTest(target=target):
                self.database.execute("DELETE FROM campaign_events")
                self.database.execute("DELETE FROM campaigns")
                status, result = await self.create_package_campaign(target)
                self.assertEqual((status, result["status"]), (200, "created"))
                for path in ("/campaigns", "/campaigns/page", "/campaign/package-campaign"):
                    status, result = await self.request("GET", path)
                    record = result[0] if isinstance(result, list) else result["items"][0] if "items" in result else result
                    self.assertEqual((status, record["package_name"]), (200, "SGW_Package"))
                async def execute_online():
                    status, result = await self.request("POST", "/campaign/package-campaign/execute")
                    self.assertEqual((status, result["status"]), (200, "waiting_vehicle"))

                messages = await self.inventory_session([
                    {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
                    {"type": "heartbeat", "vin": "OTHER"},
                    {"type": "heartbeat", "vin": "VIN1"},
                    {"type": "campaign_ack", "campaign_id": "package-campaign", "package_name": "wrong"},
                    {"type": "completed", "campaign_id": "package-campaign", "target_ecu": target,
                     "sgw_version": "99.0", "spaak_version": "99.0"},
                    {"type": "campaign_ack", "campaign_id": "package-campaign", "package_name": "SGW_Package"},
                    *self.verified_file_messages(),
                    {"type": "sgw_status", "campaign_id": "package-campaign", "report": {
                        "type": "campaign_status", "status": "installing", "erc": 0
                    }},
                    {"type": "sgw_status", "campaign_id": "package-campaign", "report": {
                        "type": "campaign_status", "status": "installed", "erc": 0, "detail": "SGW confirmed"
                    }},
                    {"type": "heartbeat", "vin": "VIN1"},
                ], on_approved=execute_online)
                dispatched = [message for message in messages if message["type"] == "campaign"]
                self.assertEqual(len(dispatched[0]["attempt_id"]), 32)
                self.assertEqual(dispatched, [{
                    "type": "campaign", "campaign_id": "package-campaign", "campaign_name": "Package receipt",
                    "target_ecu": target, "package_name": "SGW_Package", "attempt_id": dispatched[0]["attempt_id"]
                }])
                self.assertEqual(self.database.execute(
                    "SELECT sgw_version, spaak_version FROM registered_tbms WHERE vin='VIN1'"
                ).fetchone(), ("1.0", "1.0"))
                self.assertEqual(self.database.execute(
                    "SELECT status, completed_at IS NOT NULL FROM campaigns"
                ).fetchone(), ("completed", 1))
                status, result = await self.request("GET", "/campaign/package-campaign")
                self.assertEqual(result["sgw_report"], {
                    "type": "campaign_status", "status": "installed", "erc": 0, "detail": "SGW confirmed"
                })
                self.assertEqual((result["sgw_status"], result["sgw_erc"]), ("installed", 0))
                self.assertTrue(any("PACKAGE_ACK_MISMATCH" in entry for entry in self.state.logs))
                self.assertTrue(any("SGW_REPORT_REQUIRED" in entry for entry in self.state.logs))

    async def test_package_ack_waits_and_nonzero_sgw_erc_is_preserved_as_failure(self):
        await self.create_package_campaign()
        await self.request("POST", "/campaign/package-campaign/execute")
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {"type": "heartbeat", "vin": "VIN1"},
            {"type": "campaign_ack", "campaign_id": "package-campaign", "package_name": "SGW_Package"},
        ])
        self.assertEqual(self.database.execute("SELECT status, completed_at FROM campaigns").fetchone(),
                         ("acknowledged", None))
        invalid = {"type": "campaign_status", "status": "installed", "erc": True}
        report = {"type": "campaign_status", "status": "installing", "erc": 68,
                  "campaign_id": "package-campaign", "message": "SGW failure detail"}
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {"type": "sgw_status", "campaign_id": "package-campaign", "report": invalid},
            {"type": "sgw_status", "campaign_id": "package-campaign", "report": {
                **report, "campaign_id": "stale-campaign", "erc": 0, "status": "installed"
            }},
            {"type": "sgw_status", "campaign_id": "package-campaign", "report": report},
        ])
        status, result = await self.request("GET", "/campaign/package-campaign")
        self.assertEqual((status, result["status"], result["error_code"], result["sgw_erc"]),
                         (200, "failed", "SGW_ERC_68", 68))
        self.assertIsNone(result["completed_at"])
        self.assertEqual(result["sgw_report"], report)
        self.assertTrue(any(event["detail"] == json.dumps(report, ensure_ascii=True) for event in result["history"]))

    async def test_package_explicit_sgw_failure_with_zero_erc_is_not_success(self):
        await self.create_package_campaign()
        await self.request("POST", "/campaign/package-campaign/execute")
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {"type": "heartbeat", "vin": "VIN1"},
            {"type": "sgw_status", "campaign_id": "package-campaign", "report": {
                "type": "campaign_status", "status": "failed", "erc": 0
            }},
        ])
        self.assertEqual(self.database.execute(
            "SELECT status, error_code, sgw_erc, completed_at FROM campaigns"
        ).fetchone(), ("failed", "SGW_FAILED", 0, None))

    async def test_idle_heartbeat_notice_is_not_sent_during_an_active_campaign(self):
        await self.create_package_campaign()
        await self.request("POST", "/campaign/package-campaign/execute")
        sent = await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {"type": "heartbeat", "vin": "VIN1"},
            {"type": "heartbeat", "vin": "VIN1"},
            *self.verified_file_messages(),
            {"type": "sgw_status", "campaign_id": "package-campaign", "report": {
                "type": "campaign_status", "status": "installed", "erc": 0
            }},
            {"type": "heartbeat", "vin": "VIN1"},
        ])
        self.assertEqual([message["type"] for message in sent],
                         ["challenge", "auth_passed", "approved", "campaign", "campaign_available"])
        self.assertEqual(sent[-1], {"type": "campaign_available", "campaignAvailable": False})

    async def test_scheduled_package_and_retry_keep_the_selected_folder(self):
        scheduled_at = time.time() + 60
        status, result = await self.create_package_campaign(
            "BOTH", package_name="SGW_SPAAK_Package", initiation="scheduled", scheduled_at=scheduled_at, max_retries=1
        )
        self.assertEqual((status, result["status"]), (200, "scheduled"))
        self.assertEqual(await self.campaigns.start_scheduled_campaigns(scheduled_at),
                         [{"campaign_id": "package-campaign", "status": "waiting_vehicle"}])
        with patch.object(self.settings, "CAMPAIGN_RETRY_DELAY_SECONDS", 0):
            messages = await self.inventory_session([
                {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
                {"type": "heartbeat", "vin": "VIN1"},
                {"type": "campaign_failed", "campaign_id": "package-campaign",
                 "error_code": "SGW_UNREACHABLE", "retryable": True, "recovery_required": False},
                {"type": "heartbeat", "vin": "VIN1"},
                {"type": "campaign_ack", "campaign_id": "package-campaign", "package_name": "SGW_SPAAK_Package"},
            ])
        campaigns = [message for message in messages if message["type"] == "campaign"]
        self.assertEqual(len(campaigns), 2)
        self.assertNotEqual(campaigns[0]["attempt_id"], campaigns[1]["attempt_id"])
        self.assertEqual({key: value for key, value in campaigns[0].items() if key != "attempt_id"},
                         {key: value for key, value in campaigns[1].items() if key != "attempt_id"})
        self.assertEqual(campaigns[0]["package_name"], "SGW_SPAAK_Package")
        self.assertFalse(any(message["type"] == "campaign_available" for message in messages))
        self.assertEqual(self.database.execute(
            "SELECT status, sgw_status, sgw_erc, sgw_report FROM campaigns"
        ).fetchone(), ("acknowledged", None, None, None))
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            *self.verified_file_messages(),
            {"type": "sgw_status", "campaign_id": "package-campaign", "report": {
                "type": "campaign_status", "status": "installed", "erc": 0
            }},
        ])
        self.assertEqual(self.database.execute("SELECT status, retry_count FROM campaigns").fetchone(), ("completed", 1))

    async def test_durable_reports_are_deduplicated_and_stale_attempts_acknowledged(self):
        await self.create_package_campaign(max_retries=2)
        await self.request("POST", "/campaign/package-campaign/execute")
        event = {"type": "campaign_failed", "campaign_id": "package-campaign",
                 "message_id": "missing-folder", "error_code": "PACKAGE_NOT_FOUND",
                 "reason": "Package absent", "retryable": False, "recovery_required": False}
        sent = await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {"type": "heartbeat", "vin": "VIN1"}, event, event,
        ])
        self.assertEqual(sum(message["type"] == "report_ack" for message in sent), 2)
        row = self.database.execute("SELECT status, error_code, retry_count, recovery_required FROM campaigns").fetchone()
        self.assertEqual(row, ("failed", "PACKAGE_NOT_FOUND", 0, 0))
        self.assertEqual(self.database.execute(
            "SELECT COUNT(*) FROM campaign_events WHERE event_type='Failed'").fetchone()[0], 1)
        self.database.execute("UPDATE campaigns SET status='sent', attempt_id='new-attempt'")
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {**event, "message_id": "stale-report", "attempt_id": "old-attempt"},
        ])
        self.assertEqual(self.database.execute("SELECT status FROM campaigns").fetchone()[0], "sent")

    async def test_premature_install_and_duplicate_stage_do_not_fake_progress_or_retry(self):
        await self.create_package_campaign(max_retries=2)
        await self.request("POST", "/campaign/package-campaign/execute")
        async def check_progress():
            row = self.database.execute("SELECT status, completed_at FROM campaigns").fetchone()
            self.assertEqual(row, ("running", None))
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {"type": "heartbeat", "vin": "VIN1"},
            {"type": "sgw_status", "campaign_id": "package-campaign",
             "report": {"type": "campaign_status", "status": "installed", "erc": 0}},
            {"type": "campaign_stage", "campaign_id": "package-campaign", "stage": "waiting_vsp.bin_request"},
            {"type": "campaign_stage", "campaign_id": "package-campaign", "stage": "waiting_vsp.bin_request"},
        ], before_disconnect=check_progress)
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication(),
            {"type": "sgw_status", "campaign_id": "package-campaign",
             "report": {"type": "campaign_status", "status": "failed", "erc": 9}},
            {"type": "heartbeat", "vin": "VIN1"},
        ])
        self.assertEqual(self.database.execute(
            "SELECT status, retry_count, error_retryable, recovery_required FROM campaigns"
        ).fetchone(), ("failed", 0, 0, 1))

    def verified_file_messages(self):
        return [{"type": "sgw_file", "campaign_id": "package-campaign", "report": {
            "type": "file_ack", "file": name, "ok": True, "erc": 0
        }} for name in ("vsp.bin", "dp.bin", "sig.bin")]

    async def inventory_session(self, messages, before_disconnect=None, on_approved=None):
        events = iter([
            {"type": "websocket.connect"},
            *({"type": "websocket.receive", "text": json.dumps(message)} for message in messages),
        ])
        sent = []

        async def receive():
            nonlocal before_disconnect
            try:
                event = next(events)
                if event["type"] == "websocket.receive":
                    data = json.loads(event["text"])
                    if "campaign_id" in data:
                        row = self.database.execute("SELECT attempt_id FROM campaigns WHERE campaign_id=?",
                                                    (data["campaign_id"],)).fetchone()
                        if row and row[0]:
                            data.setdefault("attempt_id", row[0])
                            event["text"] = json.dumps(data)
                return event
            except StopIteration:
                if before_disconnect is not None:
                    callback, before_disconnect = before_disconnect, None
                    await callback()
                return {"type": "websocket.disconnect", "code": 1000}

        async def send(message):
            sent.append(message)
            if (message["type"] == "websocket.send"
                    and json.loads(message["text"]).get("type") == "approved"
                    and on_approved is not None):
                await on_approved()

        scope = {
            "type": "websocket", "asgi": {"version": "3.0", "spec_version": "2.3"},
            "scheme": "ws", "path": "/ws", "raw_path": b"/ws", "query_string": b"",
            "root_path": "", "headers": [(b"host", b"testserver")], "subprotocols": [],
            "client": ("127.0.0.1", 1234), "server": ("testserver", 80)
        }
        with patch.object(self.websocket_module.secrets, "token_hex", return_value="challenge"):
            await self.app(scope, receive, send)
        return [json.loads(message["text"]) for message in sent if message["type"] == "websocket.send"]

    def inventory_authentication(self, vin="VIN1"):
        return {
            "type": "auth_response", "vin": vin,
            "response": hashlib.sha256(("challenge" + self.settings.AUTH_SECRET).encode()).hexdigest()
        }

    async def create_inventory_campaign(self, vin="VIN1"):
        status, result = await self.request("POST", "/campaign", {
            "campaign_id": "inventory-campaign", "vin": vin, "campaign_name": "Inventory gated",
            "sgw_target_version": "2.0", "sgw_firmware": "sgw.bin", "execute": "false",
        })
        self.assertEqual((status, result["status"]), (200, "created"))

    async def test_online_execute_waits_for_next_matching_vin_ping_on_same_socket(self):
        await self.create_inventory_campaign()

        async def execute_online():
            self.assertIn("VIN1", self.state.connected_tbms)
            status, result = await self.request("POST", "/campaign/inventory-campaign/execute")
            self.assertEqual((status, result["status"]), (200, "waiting_vehicle"))
            self.assertEqual(self.database.execute(
                "SELECT execution_started_at, last_heartbeat_at, last_progress_at FROM campaigns"
            ).fetchone(), (None, None, None))

        inventory = inventory_fixture()
        messages = await self.inventory_session([
            {"type": "register_request", "vin": "VIN1", "inventory": inventory},
            self.inventory_authentication(),
            {"type": "heartbeat", "vin": "VIN1"},
            {"type": "heartbeat", "vin": "VIN1"},
        ], on_approved=execute_online)
        campaigns = [message for message in messages if message["type"] == "campaign"]
        self.assertEqual(len(campaigns), 1)
        self.assertEqual(campaigns[0]["campaign_id"], "inventory-campaign")
        status, result = await self.request("GET", "/campaign/inventory-campaign")
        self.assertEqual((status, result["status"]), (200, "sent"))
        self.assertIsNotNone(result["execution_started_at"])

    async def test_missing_or_nonmatching_vin_pings_cannot_dispatch(self):
        pings = [
            {"type": "heartbeat", "vin": "OTHER", "inventory": inventory_fixture()},
            {"type": "heartbeat", "inventory": inventory_fixture()},
            {"type": "campaign_request", "vin": "OTHER"},
            {"type": "campaign_request"},
        ]
        for ping in pings:
            with self.subTest(ping=ping):
                self.database.execute("DELETE FROM campaign_events")
                self.database.execute("DELETE FROM campaigns")
                await self.create_inventory_campaign()

                async def execute_online():
                    status, result = await self.request("POST", "/campaign/inventory-campaign/execute")
                    self.assertEqual((status, result["status"]), (200, "waiting_vehicle"))

                messages = await self.inventory_session([
                    {"type": "register_request", "vin": "VIN1", "inventory": inventory_fixture()},
                    self.inventory_authentication(),
                    ping,
                ], on_approved=execute_online)
                self.assertFalse(any(message["type"] == "campaign" for message in messages))
                self.assertEqual(self.database.execute(
                    "SELECT status, execution_started_at FROM campaigns"
                ).fetchone(), ("waiting_vehicle", None))
    async def test_matching_vin_dispatch_does_not_depend_on_inventory_parameters(self):
        changed_inventory = inventory_fixture()
        changed_inventory["sgw_serial_number"]["ansi"] = "TF1230018P00011"
        changed_inventory["sgw_serial_number"]["hex"] = b"TF1230018P00011".hex(" ").upper()
        pings = [
            {"type": "heartbeat", "vin": "VIN1"},
            {"type": "heartbeat", "vin": "VIN1", "inventory": {}},
            {"type": "heartbeat", "vin": "VIN1", "inventory": changed_inventory},
            {"type": "campaign_request", "vin": "VIN1"},
        ]
        for include_inventory in (True, False):
            for ping in pings:
                with self.subTest(include_registration_inventory=include_inventory, ping=ping):
                    self.database.execute("DELETE FROM campaign_events")
                    self.database.execute("DELETE FROM campaigns")
                    await self.create_inventory_campaign()

                    async def execute_online():
                        status, result = await self.request("POST", "/campaign/inventory-campaign/execute")
                        self.assertEqual((status, result["status"]), (200, "waiting_vehicle"))

                    registration = {"type": "register_request", "vin": "VIN1"}
                    if include_inventory:
                        registration["inventory"] = inventory_fixture()
                    messages = await self.inventory_session([
                        registration, self.inventory_authentication(), ping,
                    ], on_approved=execute_online)
                    campaigns = [message for message in messages if message["type"] == "campaign"]
                    self.assertEqual(len(campaigns), 1)
                    self.assertEqual(campaigns[0]["campaign_id"], "inventory-campaign")

    async def test_matching_vin_ping_defers_dispatch_while_vin_is_busy(self):
        await self.create_inventory_campaign()
        await self.request("POST", "/campaign/inventory-campaign/execute")
        self.database.execute(
            "INSERT INTO campaigns (campaign_id,vin,status) VALUES ('active-campaign','VIN1','running')"
        )
        for busy in (True, False):
            if not busy:
                self.database.execute("UPDATE campaigns SET status='completed' WHERE campaign_id='active-campaign'")
            messages = await self.inventory_session([
                {"type": "register_request", "vin": "VIN1", "inventory": inventory_fixture()},
                self.inventory_authentication(),
                {"type": "heartbeat", "vin": "VIN1", "inventory": inventory_fixture()},
            ])
            self.assertEqual(sum(message["type"] == "campaign" for message in messages), int(not busy))
            self.assertEqual(self.database.execute(
                "SELECT status FROM campaigns WHERE campaign_id='inventory-campaign'"
            ).fetchone()[0], "waiting_vehicle" if busy else "sent")

    async def test_inventory_ping_dispatches_only_campaigns_for_that_vin(self):
        self.database.execute(
            "INSERT INTO registered_tbms (vin,sgw_version,spaak_version) VALUES ('VIN2','1.0','1.0')"
        )
        await self.create_inventory_campaign("VIN2")
        await self.request("POST", "/campaign/inventory-campaign/execute")
        for vin in ("VIN1", "VIN2"):
            messages = await self.inventory_session([
                {"type": "register_request", "vin": vin, "inventory": inventory_fixture()},
                self.inventory_authentication(vin),
                {"type": "heartbeat", "vin": vin, "inventory": inventory_fixture()},
            ])
            campaigns = [message for message in messages if message["type"] == "campaign"]
            self.assertEqual(len(campaigns), int(vin == "VIN2"))
            self.assertEqual(self.database.execute("SELECT status FROM campaigns").fetchone()[0],
                             "sent" if vin == "VIN2" else "waiting_vehicle")

    async def test_authenticated_inventory_persists_and_refreshes_in_vehicle_details(self):
        inventory = inventory_fixture()
        for serial in ("TF1230018P00010", "TF1230018P00011"):
            inventory["sgw_serial_number"]["ansi"] = serial
            inventory["sgw_serial_number"]["hex"] = serial.encode("ascii").hex(" ").upper()
            messages = await self.inventory_session([
                {"type": "register_request", "vin": "VIN1", "inventory": inventory},
                self.inventory_authentication()
            ])
            self.assertEqual([message["type"] for message in messages], ["challenge", "auth_passed", "approved"])
            status, details = await self.request("GET", "/registered_tbm/VIN1")
            self.assertEqual(status, 200)
            self.assertEqual(details["inventory"], inventory)
            self.assertFalse(details["vehicle_connected"])
            stored = self.database.execute("SELECT inventory FROM registered_tbms WHERE vin='VIN1'").fetchone()[0]
            self.assertNotIn("\x00", stored)
            self.assertIn("\\u0000", stored)

    async def test_pending_inventory_saved_on_operator_approval(self):
        inventory = inventory_fixture()

        async def approve_pending():
            self.assertEqual(self.state.pending_inventory["NEWVIN"], inventory)
            self.assertIsNone(self.database.execute(
                "SELECT vin FROM registered_tbms WHERE vin='NEWVIN'"
            ).fetchone())
            with patch.object(self.vehicles, "ZoneInfo", return_value=timezone.utc):
                status, result = await self.request("POST", "/approve/NEWVIN")
            self.assertEqual((status, result["status"]), (200, "approved"))
            self.assertNotIn("NEWVIN", self.state.pending_inventory)
            status, details = await self.request("GET", "/registered_tbm/NEWVIN")
            self.assertEqual((status, details["inventory"]), (200, inventory))
            self.assertTrue(details["vehicle_connected"])

        await self.inventory_session([
            {"type": "register_request", "vin": "NEWVIN", "inventory": inventory},
            self.inventory_authentication("NEWVIN"),
        ], approve_pending)
        _, details = await self.request("GET", "/registered_tbm/NEWVIN")
        self.assertEqual(details["inventory"], inventory)
        self.assertFalse(details["vehicle_connected"])

    async def test_invalid_or_unauthenticated_inventory_cannot_replace_stored_details(self):
        inventory = inventory_fixture()
        self.database.execute("UPDATE registered_tbms SET inventory=?", (json.dumps(inventory),))
        invalid = inventory_fixture()
        invalid["ecu_id"]["ansi"] = "XX"
        messages = await self.inventory_session([
            {"type": "register_request", "vin": "VIN1", "inventory": invalid},
        ])
        self.assertEqual(messages[0]["type"], "registration_error")
        candidate = inventory_fixture()
        candidate["sgw_serial_number"]["ansi"] = "TF1230018P00011"
        candidate["sgw_serial_number"]["hex"] = b"TF1230018P00011".hex(" ").upper()
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1", "inventory": candidate}
        ])
        _, details = await self.request("GET", "/registered_tbm/VIN1")
        self.assertEqual(details["inventory"], inventory)
        self.assertEqual(self.state.pending_inventory, {})

    async def test_pending_inventory_is_removed_on_disconnect(self):
        await self.inventory_session([
            {"type": "register_request", "vin": "NEWVIN", "inventory": inventory_fixture()},
            self.inventory_authentication("NEWVIN"),
        ])
        self.assertNotIn("NEWVIN", self.state.pending_inventory)
        self.assertNotIn("NEWVIN", self.state.pending_tbms)
        self.assertIsNone(self.database.execute("SELECT vin FROM registered_tbms WHERE vin='NEWVIN'").fetchone())

    async def test_vehicle_without_inventory_remains_supported(self):
        status, details = await self.request("GET", "/registered_tbm/VIN1")
        self.assertEqual((status, details["inventory"]), (200, None))
        inventory = inventory_fixture()
        self.database.execute("UPDATE registered_tbms SET inventory=?", (json.dumps(inventory),))
        await self.inventory_session([
            {"type": "register_request", "vin": "VIN1"}, self.inventory_authentication()
        ])
        _, details = await self.request("GET", "/registered_tbm/VIN1")
        self.assertEqual(details["inventory"], inventory)
        self.assertEqual(await self.request("GET", "/registered_tbm/MISSING"), (200, {"status": "not_found"}))

    async def test_real_websocket_authentication_and_heartbeat(self):
        self.database.execute(
            "INSERT INTO campaigns (campaign_id, vin, status, last_heartbeat_at) VALUES ('ws-campaign', 'VIN1', 'sent', 1)"
        )
        authentication = hashlib.sha256(("challenge" + self.settings.AUTH_SECRET).encode()).hexdigest()
        events = iter([
            {"type": "websocket.connect"},
            {"type": "websocket.receive", "text": json.dumps({"type": "register_request", "vin": "VIN1"})},
            {"type": "websocket.receive", "text": json.dumps({"type": "auth_response", "vin": "VIN1", "response": authentication})},
            {"type": "websocket.receive", "text": json.dumps({"type": "heartbeat", "vin": "VIN1"})},
            {"type": "websocket.disconnect", "code": 1000}
        ])
        sent = []

        async def receive():
            return next(events)

        async def send(message):
            sent.append(message)

        scope = {
            "type": "websocket", "asgi": {"version": "3.0", "spec_version": "2.3"},
            "scheme": "ws", "path": "/ws", "raw_path": b"/ws", "query_string": b"",
            "root_path": "", "headers": [(b"host", b"testserver")], "subprotocols": [],
            "client": ("127.0.0.1", 1234), "server": ("testserver", 80)
        }
        with patch.object(self.websocket_module.secrets, "token_hex", return_value="challenge"):
            await self.app(scope, receive, send)
        messages = [json.loads(message["text"]) for message in sent if message["type"] == "websocket.send"]
        self.assertEqual([message["type"] for message in messages], ["challenge", "auth_passed", "approved"])
        self.assertGreater(self.database.execute("SELECT last_heartbeat_at FROM campaigns").fetchone()[0], 1)
        self.assertNotIn("VIN1", self.state.connected_tbms)

    async def test_actual_module_watchdog_uses_shared_connections(self):
        self.database.execute(
            """INSERT INTO campaigns
            (campaign_id, vin, status, execution_started_at, last_heartbeat_at, last_progress_at)
            VALUES ('timed-out', 'VIN1', 'running', 1, 400, 999)"""
        )
        socket = TestSocket()
        self.state.connected_tbms["VIN1"] = socket
        await self.campaigns.expire_stalled_campaigns(1000)
        status, result = await self.request("GET", "/campaigns")
        self.assertEqual(status, 200)
        self.assertEqual((result[0]["status"], result[0]["error_code"]), ("failed", "HEARTBEAT_TIMEOUT"))
        self.assertEqual(socket.sent[0]["type"], "stop_campaign")

    async def test_importing_entrypoint_does_not_connect_to_postgres(self):
        with patch.object(self.database_module, "connect_db", side_effect=AssertionError("Unexpected database connection")):
            imported = importlib.reload(self.entrypoint)
            self.assertTrue(imported.app.openapi()["paths"])

    async def test_reconnect_is_visible_in_every_module(self):
        from fota_server import database

        replacement_cursor = SimpleNamespace(closed=False)
        replacement_connection = SimpleNamespace(closed=False, cursor=lambda: replacement_cursor)
        with patch.object(database, "conn", None), patch.object(database, "cursor", None), \
             patch.object(database.psycopg2, "connect", return_value=replacement_connection):
            database.connect_db()
            self.assertIs(self.campaigns.database.cursor, replacement_cursor)
            self.assertIs(self.vehicles.database.conn, replacement_connection)
            self.assertIs(self.websocket_module.database.cursor, replacement_cursor)

    async def test_real_lifespan_initializes_and_closes_database(self):
        started = asyncio.Event()
        cancelled = asyncio.Event()
        startup_steps = []

        def initialize_database():
            startup_steps.append("database")

        def close_expired_campaigns():
            startup_steps.append("close_expired_campaigns")

        async def worker():
            started.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

        with patch.object(self.database_module, "initialize_database", side_effect=initialize_database) as initialize, \
             patch.object(self.database_module, "close_database") as close, \
             patch.object(self.application, "close_expired_campaigns", side_effect=close_expired_campaigns) as close_expired, \
             patch.object(self.application, "campaign_watchdog", worker):
            async with self.application.campaign_lifespan(self.app):
                await asyncio.wait_for(started.wait(), timeout=1)
                initialize.assert_called_once()
            close_expired.assert_called_once()
            self.assertEqual(startup_steps, ["database", "close_expired_campaigns"])
            close.assert_called_once()
        self.assertTrue(cancelled.is_set())


class CampaignDeviceTests(unittest.TestCase):
    def setUp(self):
        spec = importlib.util.spec_from_file_location("campaign_control", TBM_ROOT / "campaign_control.py")
        self.module = importlib.util.module_from_spec(spec)
        with patch.dict("sys.modules", {"requests": SimpleNamespace()}):
            spec.loader.exec_module(self.module)
        self.control = self.module.CampaignControl()

    def test_worker_stops_without_blocking_receiver(self):
        entered = threading.Event()
        release = threading.Event()
        finished = threading.Event()
        messages = []
        socket = SimpleNamespace(send=lambda message: messages.append(json.loads(message)))

        def handler(worker_socket):
            entered.set()
            release.wait(2)
            try:
                worker_socket.send(json.dumps({"type": "completed"}))
            except self.module.CampaignStopped:
                finished.set()

        self.control.start(socket, {"campaign_id": "first"}, handler)
        self.addCleanup(release.set)
        self.assertTrue(entered.wait(2))
        self.control.start(socket, {"campaign_id": "second"}, handler)
        self.assertEqual(messages[-1]["type"], "campaign_failed")
        self.control.stop("unrelated")
        self.assertFalse(self.control.active[1].is_set())
        self.control.stop("first")
        release.set()
        self.assertTrue(finished.wait(2))
        self.assertFalse(any(message["type"] == "completed" for message in messages))

    def test_cancelled_download_cleans_partial_file(self):
        stop_event = threading.Event()
        socket = self.module.CampaignSocket(SimpleNamespace(), stop_event)

        def chunks(chunk_size):
            yield b"first"
            stop_event.set()
            yield b"second"

        response = SimpleNamespace(raise_for_status=lambda: None, iter_content=chunks)
        context = unittest.mock.MagicMock()
        context.__enter__.return_value = response
        self.module.requests.get = lambda *args, **kwargs: context
        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "firmware.bin"
            destination.write_bytes(b"original")
            with self.assertRaises(self.module.CampaignStopped):
                self.control.download(socket, "mock://firmware", str(destination))
            self.assertEqual(destination.read_bytes(), b"original")
            self.assertFalse(Path(str(destination) + ".part").exists())


class SgwDecoderTests(unittest.TestCase):
    SGW = bytes.fromhex("ecfa0300cb11")
    TESTER = bytes.fromhex("020000000001")

    def setUp(self):
        spec = importlib.util.spec_from_file_location("sgw_decoder", TBM_ROOT / "sgw_decoder.py")
        self.decoder = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.decoder)

    def ipv4_frame(self, source_mac, destination_mac, protocol, transport):
        ip = bytearray(20)
        ip[0], ip[9] = 0x45, protocol
        ip[2:4] = (20 + len(transport)).to_bytes(2, "big")
        ip[12:16], ip[16:20] = bytes([192, 168, 1, 10]), bytes([192, 168, 1, 20])
        return destination_mac + source_mac + b"\x08\x00" + bytes(ip) + transport

    def tcp(self, source_port, destination_port, payload):
        header = source_port.to_bytes(2, "big") + destination_port.to_bytes(2, "big") + bytes(8)
        return header + bytes([0x50, 0x18]) + bytes(6) + payload

    def doip(self, payload_type, body):
        return bytes([0x02, 0xFD]) + payload_type.to_bytes(2, "big") + len(body).to_bytes(4, "big") + body

    def test_doip_uds_positive_and_negative_responses(self):
        positive = self.doip(0x8001, bytes.fromhex("1010 0e00 5002".replace(" ", "")))
        frame = self.ipv4_frame(self.SGW, self.TESTER, 6, self.tcp(13400, 51000, positive))
        text = self.decoder.decode_frame(frame, "ec:fa:03:00:cb:11")
        self.assertIn("SGW -> 02:00:00:00:00:01", text)
        self.assertIn("192.168.1.10:13400 -> 192.168.1.20:51000", text)
        self.assertIn("TCP [ACK,PSH]", text)
        self.assertIn("DoIP Diagnostic message 0x1010 -> 0x0E00", text)
        self.assertIn("UDS DiagnosticSessionControl +ve response (programmingSession)", text)
        negative = self.doip(0x8001, bytes.fromhex("10100e007f3472"))
        frame = self.ipv4_frame(self.SGW, self.TESTER, 6, self.tcp(13400, 51000, negative))
        self.assertIn("UDS NEGATIVE RESPONSE RequestDownload NRC 0x72 generalProgrammingFailure",
                      self.decoder.decode_frame(frame, "ec:fa:03:00:cb:11"))

    def test_routing_activation_and_transfer_data_request(self):
        payload = self.doip(0x0006, bytes.fromhex("0e00101010")) + \
            self.doip(0x8001, bytes.fromhex("0e00101036" + "05" + "aabbcc"))
        frame = self.ipv4_frame(self.TESTER, self.SGW, 6, self.tcp(51000, 13400, payload))
        text = self.decoder.decode_frame(frame, "ec:fa:03:00:cb:11")
        self.assertIn("02:00:00:00:00:01 -> SGW", text)
        self.assertIn("Routing activation response tester 0x0E00 entity 0x1010 (successfully activated)", text)
        self.assertIn("UDS TransferData request block 5 (3 data bytes)", text)

    def test_someip_sd_offer_and_arp(self):
        entry = bytes([0x01, 0, 0, 0]) + bytes.fromhex("1234") + bytes.fromhex("0001") + bytes([1, 0, 0, 3]) + bytes(4)
        sd = bytes(4) + len(entry).to_bytes(4, "big") + entry + bytes(4)
        someip = bytes.fromhex("ffff8100") + (8 + len(sd)).to_bytes(4, "big") + bytes.fromhex("00000001010102 00".replace(" ", "")) + sd
        udp = (30490).to_bytes(2, "big") * 2 + (8 + len(someip)).to_bytes(2, "big") + bytes(2) + someip
        text = self.decoder.decode_frame(self.ipv4_frame(self.SGW, b"\xff" * 6, 17, udp), "ec:fa:03:00:cb:11")
        self.assertIn("SOME/IP-SD OfferService service 0x1234 instance 0x0001", text)
        arp = b"\xff" * 6 + self.SGW + b"\x08\x06" + bytes.fromhex("0001080006040001") + self.SGW + \
            bytes([192, 168, 1, 10]) + bytes(6) + bytes([192, 168, 1, 20])
        self.assertIn("ARP who-has 192.168.1.20 tell 192.168.1.10", self.decoder.decode_frame(arp, "EC:FA:03:00:CB:11"))

    def test_tcpdump_hex_lines_and_truncated_frames(self):
        lines = ["\t0x0000:  ecfa 0300 cb11 0200 0000 0001 0806", "\t0x0010:  0001"]
        self.assertEqual(self.decoder.parse_hex_lines(lines), bytes.fromhex("ecfa0300cb110200000000010806" + "0001"))
        self.assertEqual(self.decoder.decode_frame(b"\x00" * 5, "ec:fa:03:00:cb:11"), "Truncated frame (5 bytes)")

    def test_tshark_hex_lines_ignore_ascii_column(self):
        lines = ["0000  ec fa 03 00 cb 11 02 00 00 00 00 01 08 06 00 01   ..............ab",
                 "0010  08 00                                             .."]
        self.assertEqual(self.decoder.parse_tshark_hex_lines(lines),
                         bytes.fromhex("ecfa0300cb110200000000010806000108 00".replace(" ", "")))


if __name__ == "__main__":
    unittest.main()