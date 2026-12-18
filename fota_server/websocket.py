"""Device WebSocket authentication, heartbeats, campaign events, and traffic logs."""

import hashlib
import json
import secrets
import time

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from . import config as settings, database, state
from .campaign_status import campaign_progress_value, is_active_campaign_status
from .campaigns import dispatch_waiting_campaigns, fail_campaign
from .events import record_campaign_event
from .vehicles import validate_inventory

router = APIRouter(tags=["Devices"])


def validate_sgw_report(report):
    if not isinstance(report, dict) or report.get("type") != "campaign_status":
        raise ValueError("Expected campaign_status report")
    if report.get("status") not in ("received", "installing", "installed", "failed"):
        raise ValueError("Invalid SGW status")
    if type(report.get("erc")) is not int or not 0 <= report["erc"] <= 0xFFFFFFFF:
        raise ValueError("Invalid SGW ERC")
    if "campaign_id" in report and (
        not isinstance(report["campaign_id"], str) or not report["campaign_id"]
    ):
        raise ValueError("Invalid SGW campaign_id")


async def acknowledge_report(websocket, vin, data):
    message_id = data.get("message_id")
    if not message_id:
        return
    database.cursor.execute(
        "INSERT INTO device_reports (vin, message_id, campaign_id) VALUES (%s, %s, %s) "
        "ON CONFLICT (vin, message_id) DO NOTHING",
        (vin, message_id, data.get("campaign_id"))
    )
    database.conn.commit()
    await websocket.send_text(json.dumps({"type": "report_ack", "message_id": message_id}))


@router.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket
):
    """Authenticate a VIN, then process device messages only from its approved socket."""

    await websocket.accept()

    vin = None
    registration_vin = None
    registration_inventory = None
    client = getattr(websocket, "client", None)
    state.add_log(f"[WS][CONNECTION_OPENED] client={client}")

    try:

        while True:

            raw = await websocket.receive_text()

            try:
                data = json.loads(raw)
            except json.JSONDecodeError as error:
                state.add_log(f"[WS][INVALID_JSON] vin={vin} {error}: {raw[:200]}")
                continue
            if not isinstance(data, dict):
                state.add_log(f"[WS][INVALID_MESSAGE] vin={vin} message is not a JSON object")
                continue

            msg_type = data.get(
                "type"
            )

            # Log batches are logged line by line below instead of as one raw message.
            if msg_type not in ("sgw_traffic", "tbm_log"):
                state.add_log(
                    f"[WS][RX] vin={vin} type={str(msg_type)[:40]}"
                )

            durable_report = False
            if msg_type in ("campaign_ack", "campaign_stage", "sgw_file", "sgw_status", "running", "progress", "completed", "checksum_failed", "campaign_failed", "transfer_failed"):
                if state.connected_tbms.get(vin) is not websocket:
                    state.add_log(f"[DEVICE][UNAUTHORIZED_MESSAGE] vin={vin} type={msg_type} from unapproved connection ignored")
                    continue
                database.ensure_connection()
                message_id = data.get("message_id")
                if message_id is not None:
                    if not isinstance(message_id, str) or not 1 <= len(message_id) <= 64:
                        state.add_log(f"[DEVICE][INVALID_REPORT_ID] vin={vin}")
                        continue
                    durable_report = True
                    database.cursor.execute(
                        "SELECT message_id FROM device_reports WHERE vin=%s AND message_id=%s",
                        (vin, message_id)
                    )
                    if database.cursor.fetchone() is not None:
                        await acknowledge_report(websocket, vin, data)
                        continue
                database.cursor.execute(
                    "SELECT status, package_name, attempt_id, verified_files FROM campaigns WHERE campaign_id=%s AND vin=%s",
                    (data.get("campaign_id"), vin)
                )
                campaign_row = database.cursor.fetchone()
                if campaign_row is None:
                    state.add_log(f"[DEVICE][CAMPAIGN_NOT_FOUND] vin={vin} type={msg_type} campaign={data.get('campaign_id')}")
                    if durable_report:
                        await acknowledge_report(websocket, vin, data)
                    continue
                if campaign_row[1] and campaign_row[2] and data.get("attempt_id") != campaign_row[2]:
                    state.add_log(f"[DEVICE][STALE_ATTEMPT] vin={vin} campaign={data.get('campaign_id')}")
                    if durable_report:
                        await acknowledge_report(websocket, vin, data)
                    continue
                if not is_active_campaign_status(campaign_row[0]):
                    state.add_log(f"[DEVICE][LATE_MESSAGE_IGNORED] vin={vin} type={msg_type} "
                                  f"campaign={data.get('campaign_id')} status={campaign_row[0]}")
                    if durable_report:
                        await acknowledge_report(websocket, vin, data)
                    continue
                campaign_status = campaign_row[0]
                if campaign_row[1] and msg_type in ("running", "progress", "completed", "checksum_failed", "transfer_failed"):
                    state.add_log(f"[DEVICE][SGW_REPORT_REQUIRED] vin={vin} campaign={data.get('campaign_id')} "
                                  f"type={msg_type} ignored; package campaigns require SGW reports")
                    continue

            if msg_type == "register_request":

                vin = data["vin"]
                registration_vin = vin
                registration_inventory = None
                if "inventory" in data:
                    try:
                        registration_inventory = validate_inventory(data["inventory"])
                    except ValueError as exc:
                        state.add_log(f"[DEVICE][INVALID_INVENTORY] vin={vin} {exc}")
                        await websocket.send_text(json.dumps({
                            "type": "registration_error", "message": str(exc)
                        }))
                        await websocket.close()
                        return

                # Keep the challenge tied to this VIN and expire it if the client delays its response.
                challenge = secrets.token_hex(16)

                state.pending_auth[vin] = {
                
                    "challenge": challenge,

                    "timestamp": time.time()

                }

                await websocket.send_text(
                    json.dumps({
                    
                        "type": "challenge",

                        "challenge": challenge

                    })
                )

                state.add_log(
                    f"[AUTH][CHALLENGE_SENT] vin={vin}"
                )

            elif msg_type == "auth_response":

               vin = data["vin"]

               response = data["response"]

               if registration_inventory is not None and vin != registration_vin:
                   state.add_log(f"[DEVICE][INVENTORY_VIN_MISMATCH] vin={vin}")
                   await websocket.close()
                   return

               if vin not in state.pending_auth:

                   state.add_log(f"[AUTH][NO_PENDING_CHALLENGE] vin={vin} auth_response without challenge; closing")

                   await websocket.close()

                   continue
               
               challenge = state.pending_auth[vin]["challenge"]

               if time.time() - state.pending_auth[vin]["timestamp"] > 60:  # Challenges are single-use and expire after one minute.

                   state.add_log(
                       f"[AUTH][AUTH_TIMEOUT] vin={vin} challenge older than 60s; closing"
                   )

                   del state.pending_auth[vin]

                   await websocket.close()

                   continue
               
               expected = hashlib.sha256(

                   (
                       challenge +
                       settings.AUTH_SECRET
                   ).encode()

               ).hexdigest()

               if response != expected:

                   state.add_log(
                       f"[AUTH][AUTH_FAILED] vin={vin} invalid challenge response; closing"
                   )

                   del state.pending_auth[vin]

                   await websocket.send_text(
                       json.dumps({
                           "type":"auth_failed"
                       })
                   )

                   await websocket.close()

                   continue
               
               await websocket.send_text(
                       json.dumps({
                           "type":"auth_passed"
                       })
                   )
               state.add_log(
                   f"[AUTH][AUTH_PASSED] vin={vin}"
               )

               del state.pending_auth[vin]

               database.ensure_connection()

               database.cursor.execute(
                   """
                   SELECT vin
                   FROM registered_tbms
                   WHERE vin=%s
                   """,
                   (vin,)
               )

               row = database.cursor.fetchone()

               if row:

                   # Prevent duplicate VIN connections
                   if vin in state.connected_tbms:
                    
                        await websocket.send_text(
                            json.dumps({
                                "type": "already_connected"
                            })
                        )
                
                        state.add_log(
                            f"[AUTH][DUPLICATE_CONNECTION] vin={vin} already connected; new connection rejected"
                        )
                
                        await websocket.close()
                
                        return

                   if registration_inventory is not None:
                       database.cursor.execute(
                           "UPDATE registered_tbms SET inventory=%s WHERE vin=%s",
                           (json.dumps(registration_inventory, ensure_ascii=True), vin)
                       )
                       database.conn.commit()
                       state.add_log(f"[VEHICLE][INVENTORY_UPDATED] vin={vin}")

                   state.connected_tbms[vin] = websocket

                   await websocket.send_text(
                       json.dumps({
                           "type":"approved"
                       })
                   )

                   state.add_log(
                       f"[AUTH][CONNECTED] vin={vin} auto-approved; online vehicles={len(state.connected_tbms)}"
                   )

               else:

                   # Unknown VINs authenticate first but remain unable to send approved-device messages.
                   state.pending_tbms[vin] = websocket
                   if registration_inventory is not None:
                       state.pending_inventory[vin] = registration_inventory
                   else:
                       state.pending_inventory.pop(vin, None)

                   state.add_log(
                       f"[AUTH][PENDING_APPROVAL] vin={vin} not registered; waiting for operator approval"
                   )

            elif msg_type in ("heartbeat", "campaign_request"):
                if state.connected_tbms.get(vin) is not websocket:
                    state.add_log(f"[DEVICE][HEARTBEAT_IGNORED] vin={vin} type={msg_type} from unapproved connection")
                    continue
                if data.get("vin") != vin:
                    state.add_log(f"[DEVICE][HEARTBEAT_VIN_MISMATCH] authenticated_vin={vin} received_vin={data.get('vin')!r}")
                    continue
                database.ensure_connection()
                database.cursor.execute(
                    """
                    UPDATE campaigns SET last_heartbeat_at=%s
                    WHERE vin=%s AND (
                        LOWER(status) IN ('sent', 'acknowledged', 'running', 'executing', 'in_progress')
                        OR LOWER(status) LIKE %s
                    )
                    """,
                    (time.time(), vin, "downloading%")
                )
                database.conn.commit()

                state.add_log(
                    f"[DEVICE][PING] vin={vin} type={msg_type}"
                )

                dispatched = await dispatch_waiting_campaigns(vin, websocket)
                if dispatched is None:
                    database.cursor.execute(
                        """
                        SELECT 1 FROM campaigns WHERE vin=%s AND (
                            LOWER(status) IN ('waiting_vehicle', 'waiting_retry', 'sent', 'acknowledged',
                                              'running', 'executing', 'in_progress')
                            OR LOWER(status) LIKE %s)
                        """, (vin, "downloading%")
                    )
                    if database.cursor.fetchone() is None:
                        await websocket.send_text(json.dumps({
                            "type": "campaign_available", "campaignAvailable": False
                        }))

            elif msg_type == "campaign_stage":
                stage = data.get("stage")
                stages = {"connecting_sgw", "sending_json", "waiting_install"}
                stages.update(f"{prefix}_{name}{suffix}" for name in ("vsp.bin", "dp.bin", "sig.bin")
                              for prefix, suffix in (("waiting", "_request"), ("sending", ""), ("waiting", "_ack")))
                sent, total = data.get("bytes_sent", 0), data.get("total_bytes", 0)
                if (not campaign_row[1] or stage not in stages or type(sent) is not int
                        or type(total) is not int or not 0 <= sent <= total <= 0x7FFFFFFFFFFFFFFF):
                    state.add_log(f"[DEVICE][INVALID_STAGE] vin={vin}")
                    continue
                database.cursor.execute(
                    """UPDATE campaigns SET last_progress_at=CASE
                           WHEN COALESCE(stage, '')<>%s OR COALESCE(bytes_sent, 0)<%s THEN %s
                           ELSE last_progress_at END,
                           stage=%s, bytes_sent=%s, total_bytes=%s, status='running'
                       WHERE campaign_id=%s AND vin=%s AND status=%s""",
                    (stage, sent, time.time(), stage, sent, total, data["campaign_id"], vin, campaign_status)
                )
                database.conn.commit()

            elif msg_type == "sgw_file":
                report = data.get("report")
                if (not campaign_row[1] or not isinstance(report, dict)
                        or report.get("type") not in ("file_request", "file_ack")
                        or report.get("file") not in ("vsp.bin", "dp.bin", "sig.bin")):
                    state.add_log(f"[SGW][INVALID_FILE_MESSAGE] vin={vin}")
                    continue
                verified = json.loads(campaign_row[3] or "[]")
                if report["type"] == "file_ack":
                    if (type(report.get("ok")) is not bool or type(report.get("erc")) is not int
                            or not 0 <= report["erc"] <= 0xFFFFFFFF):
                        state.add_log(f"[SGW][INVALID_FILE_ACK] vin={vin}")
                        continue
                    if report["ok"] and not report["erc"] and report["file"] not in verified:
                        if report["file"] != ("vsp.bin", "dp.bin", "sig.bin")[len(verified)]:
                            state.add_log(f"[SGW][OUT_OF_ORDER_ACK] vin={vin}")
                            continue
                        verified.append(report["file"])
                    elif not report["ok"] or report["erc"]:
                        fail_campaign(data["campaign_id"], vin, campaign_status,
                                      f"SGW_ERC_{report['erc']}" if report["erc"] else "SGW_FILE_REJECTED",
                                      f"SGW rejected {report['file']}", time.time(),
                                      retryable=False, recovery_required=True)
                database.cursor.execute(
                    "UPDATE campaigns SET verified_files=%s, sgw_report=%s WHERE campaign_id=%s AND vin=%s",
                    (json.dumps(verified), json.dumps(report, ensure_ascii=True), data["campaign_id"], vin)
                )
                database.conn.commit()
                rejected = report["type"] == "file_ack" and (not report["ok"] or report["erc"] != 0)
                record_campaign_event(data["campaign_id"], vin, "SGW File Message", "FAILED" if rejected else "RUNNING",
                                      json.dumps(report, ensure_ascii=True))

            elif msg_type == "sgw_status":
                report = data.get("report")
                try:
                    validate_sgw_report(report)
                except ValueError as error:
                    state.add_log(f"[SGW][INVALID_STATUS] vin={vin} {error}")
                    continue
                if not campaign_row[1] or ("campaign_id" in report and report["campaign_id"] != data["campaign_id"]):
                    state.add_log(f"[SGW][CAMPAIGN_MISMATCH] vin={vin} campaign={data['campaign_id']}")
                    continue
                now = time.time()
                failed = report["erc"] != 0 or report["status"] == "failed"
                if (report["status"] == "installed" and not failed
                        and json.loads(campaign_row[3] or "[]") != ["vsp.bin", "dp.bin", "sig.bin"]):
                    state.add_log(f"[SGW][PREMATURE_INSTALL_STATUS] vin={vin}")
                    continue
                target_status = (
                    campaign_status if failed else "completed" if report["status"] == "installed"
                    else "running" if report["status"] == "installing" or campaign_status == "running"
                    else "acknowledged"
                )
                database.cursor.execute(
                    """
                    UPDATE campaigns SET sgw_status=%s, sgw_erc=%s, sgw_report=%s, status=%s,
                        last_progress_at=CASE WHEN status<>%s THEN %s ELSE last_progress_at END,
                        completed_at=CASE WHEN %s='completed' THEN %s ELSE completed_at END
                    WHERE campaign_id=%s AND vin=%s AND status=%s RETURNING campaign_id
                    """,
                    (report["status"], report["erc"], json.dumps(report, ensure_ascii=True), target_status,
                     target_status, now, target_status, now, data["campaign_id"], vin, campaign_status)
                )
                claimed = database.cursor.fetchone()
                database.conn.commit()
                if claimed is None:
                    state.add_log(f"[SGW][STATUS_CHANGED] campaign={data['campaign_id']}; report ignored")
                    continue
                record_campaign_event(
                    data["campaign_id"], vin, f"SGW {report['status'].title()}",
                    "FAILED" if failed else "SUCCESS" if target_status == "completed" else "RUNNING",
                    json.dumps(report, ensure_ascii=True)
                )
                if failed:
                    code = f"SGW_ERC_{report['erc']}" if report["erc"] else "SGW_FAILED"
                    fail_campaign(data["campaign_id"], vin, campaign_status, code,
                                  f"SGW reported {report['status']}; ERC={report['erc']}", now,
                                  retryable=False, recovery_required=True)
                state.add_log(f"[SGW][STATUS] vin={vin} campaign={data['campaign_id']} "
                              f"status={report['status']} erc={report['erc']}")

            elif msg_type == "campaign_ack":
                if campaign_status.lower() != "sent":
                    state.add_log(f"[DEVICE][ACK_IGNORED] vin={vin} campaign={data['campaign_id']} status={campaign_status}")
                    if durable_report:
                        await acknowledge_report(websocket, vin, data)
                    continue
                if campaign_row[1]:
                    if data.get("package_name") != campaign_row[1]:
                        state.add_log(f"[DEVICE][PACKAGE_ACK_MISMATCH] vin={vin} campaign={data['campaign_id']}")
                        continue
                    database.cursor.execute(
                        """
                        UPDATE campaigns SET status='acknowledged', last_progress_at=%s
                        WHERE campaign_id=%s AND vin=%s AND status='sent'
                        """,
                        (time.time(), data["campaign_id"], vin)
                    )
                    database.conn.commit()
                    record_campaign_event(
                        data["campaign_id"], vin, "Package Acknowledged", "RUNNING",
                        f"TBM acknowledged package folder {campaign_row[1]}; awaiting SGW status."
                    )
                    state.add_log(f"[DEVICE][PACKAGE_ACKNOWLEDGED] vin={vin} campaign={data['campaign_id']} "
                                  f"package={campaign_row[1]}")
                    if durable_report:
                        await acknowledge_report(websocket, vin, data)
                    continue

                database.ensure_connection()

                database.cursor.execute(
                    """
                    UPDATE campaigns
                                        SET status=%s, last_progress_at=%s
                    WHERE campaign_id=%s
                                            AND vin=%s AND status=%s
                    """,
                    (
                        "acknowledged",
                                                time.time(),
                        data["campaign_id"],
                                                vin,
                                                campaign_status
                    )
                )

                database.conn.commit()

                record_campaign_event(data["campaign_id"], vin, "Campaign Acknowledged", "RUNNING",
                                      "Vehicle acknowledged the campaign.")

                state.add_log(
                    f"[DEVICE][ACKNOWLEDGED] vin={vin} campaign={data['campaign_id']} sent -> acknowledged"
                )

            elif msg_type == "running":
                if campaign_status.lower() not in ("sent", "acknowledged"):
                    state.add_log(f"[DEVICE][RUNNING_IGNORED] vin={vin} campaign={data['campaign_id']} status={campaign_status}")
                    continue
                database.cursor.execute(
                    """
                    UPDATE campaigns SET status='running', last_progress_at=%s
                    WHERE campaign_id=%s AND vin=%s AND status=%s
                    """,
                    (time.time(), data["campaign_id"], vin, campaign_status)
                )
                database.conn.commit()
                record_campaign_event(data["campaign_id"], vin, "Deployment Started", "RUNNING",
                                      "Vehicle started the deployment.")
                state.add_log(f"[DEVICE][RUNNING] vin={vin} campaign={data['campaign_id']} {campaign_status} -> running")

            elif msg_type == "progress":
                progress = campaign_progress_value(f"Downloading {data.get('progress')}%")
                previous_progress = campaign_progress_value(campaign_status)
                if progress is None:
                    state.add_log(f"[DEVICE][INVALID_PROGRESS] vin={vin} campaign={data['campaign_id']} "
                                  f"progress={data.get('progress')!r}")
                    continue
                if previous_progress is not None and progress <= previous_progress:
                    state.add_log(f"[DEVICE][PROGRESS_NOT_ADVANCING] vin={vin} campaign={data['campaign_id']} "
                                  f"{progress:g}% <= {previous_progress:g}%")
                    continue

                database.ensure_connection()

                database.cursor.execute(
                    """
                    UPDATE campaigns
                                        SET status=%s, last_progress_at=%s
                    WHERE campaign_id=%s
                                            AND vin=%s AND status=%s
                    """,
                    (
                                                f"Downloading {progress:g}%",
                                                time.time(),
                        data["campaign_id"],
                                                vin,
                                                campaign_status
                    )
                )

                database.conn.commit()

                record_campaign_event(data["campaign_id"], vin, "Download In Progress", "RUNNING",
                                      f"Progress {progress:g}%")

                state.add_log(
                    f"[DEVICE][PROGRESS] vin={vin} campaign={data['campaign_id']} {data['progress']}%"
                )

            elif msg_type == "completed":

                database.ensure_connection()
            
                database.cursor.execute(
                    """
                    UPDATE campaigns
                    SET status=%s, last_progress_at=%s, completed_at=%s
                    WHERE campaign_id=%s AND vin=%s AND status=%s
                    """,
                    (
                        "completed",
                        time.time(),
                        time.time(),
                        data["campaign_id"],
                        vin,
                        campaign_status
                    )
                )
            
                database.conn.commit()

                record_campaign_event(data["campaign_id"], vin, "Completed", "SUCCESS",
                                      f"Update installed: {data['target_ecu']}")
            
                state.add_log(
                    f"[DEVICE][COMPLETED] vin={vin} campaign={data['campaign_id']} {data['target_ecu']} "
                    "update completed"
                )

            elif msg_type == "checksum_failed":

                state.add_log(f"[DEVICE][CHECKSUM_FAILED] vin={vin} campaign={data['campaign_id']} "
                              "vehicle reported checksum mismatch")
                database.ensure_connection()
                fail_campaign(data["campaign_id"], vin, campaign_status, "CHECKSUM_FAILED",
                              "Firmware checksum verification failed.", time.time(),
                              terminal_status="checksum_failed")

            elif msg_type in ("campaign_failed", "transfer_failed"):
                state.add_log(f"[DEVICE][{msg_type.upper()}] vin={vin} campaign={data['campaign_id']} "
                              f"reason={data.get('reason') or '-'}")
                database.ensure_connection()
                retryable = data.get("retryable", not bool(campaign_row[1]))
                recovery = data.get("recovery_required", bool(campaign_row[1]))
                code = data.get("error_code") or msg_type.upper()
                if (type(retryable) is not bool or type(recovery) is not bool
                        or not isinstance(code, str) or not 1 <= len(code) <= 64
                        or not all(character.isupper() or character.isdigit() or character == "_" for character in code)):
                    state.add_log(f"[DEVICE][INVALID_FAILURE] vin={vin}")
                    continue
                fail_campaign(data["campaign_id"], vin, campaign_status, code,
                              str(data.get("reason") or "Vehicle reported a deployment failure.")[:300],
                              time.time(), retryable=retryable, recovery_required=recovery)

            elif msg_type == "status_response":

                state.add_log(
                    f"[DEVICE][STATUS] vin={vin}: "
                    f"{data.get('status')}"
                )

            elif msg_type in ("sgw_traffic", "sgw_capture", "tbm_log"):
                area = "TBM" if msg_type == "tbm_log" else "SGW"
                if state.connected_tbms.get(vin) is not websocket:
                    state.add_log(f"[{area}][UNAUTHORIZED_MESSAGE] vin={vin} type={msg_type} from unapproved connection ignored")
                    continue
                if msg_type == "sgw_capture":
                    capture_status = "".join(ch for ch in str(data.get("status") or "unknown").upper() if ch.isalnum() or ch == "_")
                    state.add_log(f"[SGW][CAPTURE_{capture_status[:20]}] vin={vin} {str(data.get('detail') or '')[:300]}")
                    continue
                code = "LOG" if msg_type == "tbm_log" else "TRAFFIC"
                lines = data.get("lines")
                if not isinstance(lines, list):
                    state.add_log(f"[{area}][INVALID_{code}] vin={vin} lines must be a list")
                    continue
                for line in lines[:50]:
                    state.add_log(f"[{area}][{code}] vin={vin} {str(line)[:400]}")
                try:
                    dropped = int(data.get("dropped") or 0) + max(0, len(lines) - 50)
                except (TypeError, ValueError):
                    dropped = 0
                if dropped > 0:
                    state.add_log(f"[{area}][{code}_SUMMARIZED] vin={vin} {dropped} more line(s) not shown; "
                                  "see the TBM log/capture file")

            else:
                state.add_log(f"[WS][UNKNOWN_MESSAGE] vin={vin} type={msg_type!r} ignored")

            if durable_report:
                await acknowledge_report(websocket, vin, data)

    except WebSocketDisconnect as disconnect:

        state.add_log(
            f"[WS][DISCONNECTED] vin={vin} code={getattr(disconnect, 'code', None)}"
        )

    except Exception as error:

        state.add_log(f"[WS][CONNECTION_ERROR] vin={vin} {type(error).__name__}: {error}")
        raise

    finally:

        if vin:
        
            if vin in state.pending_tbms:
            
                if state.pending_tbms[vin] is websocket:
                
                    del state.pending_tbms[vin]
                    state.pending_inventory.pop(vin, None)
    
                    state.add_log(
                        f"[WS][REMOVED_PENDING] vin={vin}"
                    )
    
            if vin in state.connected_tbms:
            
                if state.connected_tbms[vin] is websocket:
                
                    del state.connected_tbms[vin]
    
                    state.add_log(
                        f"[WS][VEHICLE_OFFLINE] vin={vin} removed; online vehicles={len(state.connected_tbms)}"
                    )
