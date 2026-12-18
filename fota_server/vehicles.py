"""Registered vehicle routes and operator approval/rejection of connected TBMs."""

from datetime import datetime
import json
from zoneinfo import ZoneInfo

from fastapi import APIRouter
import psycopg2

from . import database, state

router = APIRouter(tags=["Vehicles"])

INVENTORY_FIELDS = (
    ("ecu_id", 43, 2),
    ("sgw_serial_number", 45, 15),
    ("hw_part_number", 60, 46),
    ("sgw_scomo_id", 6, 33),
    ("unified_sw_part_number", 39, 57),
    ("proxi_model_yr", 96, 8),
)


def validate_inventory(value: object) -> dict[str, dict[str, str | int]]:
    """Validate the manifest contract before storing device-provided inventory."""
    if not isinstance(value, dict) or set(value) != {name for name, _, _ in INVENTORY_FIELDS}:
        raise ValueError("Inventory must contain all six manifest fields")
    result: dict[str, dict[str, str | int]] = {}
    for name, offset, length in INVENTORY_FIELDS:
        field = value[name]
        if not isinstance(field, dict) or field.get("offset") != offset or field.get("length") != length:
            raise ValueError(f"Invalid inventory offset or length for {name}")
        text, hex_text = field.get("ansi"), field.get("hex")
        if (not isinstance(text, str) or len(text) != length
                or not isinstance(hex_text, str) or len(hex_text) > length * 3):
            raise ValueError(f"Invalid inventory text or hex for {name}")
        try:
            raw = bytes.fromhex(hex_text)
            valid = len(raw) == length and raw.decode("cp1252") == text
        except ValueError as exc:
            raise ValueError(f"Invalid inventory bytes for {name}") from exc
        if not valid:
            raise ValueError(f"Inventory text and bytes do not match for {name}")
        result[name] = {"offset": offset, "length": length, "hex": raw.hex(" ").upper(), "ansi": text}
    return result


@router.delete("/registered_tbm/{vin}")
async def delete_registered_tbm(
    vin: str
):  
    database.ensure_connection()

    database.cursor.execute(
        """
        DELETE
        FROM registered_tbms
        WHERE vin=%s
        RETURNING vin
        """,
        (vin,)
    )
    deleted = database.cursor.fetchone()

    database.conn.commit()

    state.add_log(
        f"[VEHICLE][DELETED] vin={vin}" if deleted else f"[VEHICLE][VIN_NOT_FOUND] delete requested for vin={vin}"
    )

    return {
        "status": "deleted"
    }


@router.get("/registered_tbm/{vin}")
async def get_tbm(
    vin: str
):
    database.ensure_connection()
    database.cursor.execute("""

    SELECT

    vin,

    sgw_version,

    spaak_version,

    inventory,

    added_on

    FROM registered_tbms

    WHERE vin = %s

    """,

    (vin,)
    )

    row = database.cursor.fetchone()

    if not row:

        state.add_log(f"[VEHICLE][VIN_NOT_FOUND] version lookup for vin={vin}")

        return {
            "status": "not_found"
        }

    return {

    "vin": row[0],

    "sgw_version": row[1],

    "spaak_version": row[2],

    "inventory": json.loads(row[3]) if row[3] is not None else None,

    "added_on": row[4],

    "vehicle_connected": vin in state.connected_tbms

}


@router.get("/pending")
async def pending():

    return {
        "pending": list(
            state.pending_tbms.keys()
        )
    }


@router.get("/tbms")
async def tbms():

    return {
        "online_tbms": list(
            state.connected_tbms.keys()
        )
    }


@router.post("/register_tbm")
async def register_tbm(
    vin: str,
    sgw_version: str,
    spaak_version: str
):
    database.ensure_connection()
    try:
        
        database.cursor.execute(
            """
            INSERT INTO registered_tbms
            (
                vin,
                sgw_version,
                spaak_version,
                added_on
            )
            VALUES
            (
                %s,
                %s,
                %s,
                %s
            )
            """,
            (
                vin,
                sgw_version,
                spaak_version,
                datetime.now(ZoneInfo("Asia/Kolkata"))
            )
        )

        database.conn.commit()

        state.add_log(
            f"[VEHICLE][REGISTERED] vin={vin} sgw={sgw_version} spaak={spaak_version}"
        )

        return {
            "status": "success"
        }

    except psycopg2.IntegrityError:

        database.conn.rollback()

        state.add_log(f"[VEHICLE][ALREADY_EXISTS] vin={vin} registration skipped")

        return {
            "status": "already_exists"
        }


@router.get("/registered_tbms")
async def get_registered_tbms():
    database.ensure_connection()
    database.cursor.execute("""
    SELECT

        vin,

        sgw_version,

        spaak_version,

        added_on

    FROM registered_tbms

    ORDER BY added_on DESC

    """)

    rows = database.cursor.fetchall()

    result = []

    for row in rows:

        result.append({

            "vin": row[0],

            "sgw_version": row[1],

            "spaak_version": row[2],

            "added_on": row[3]

        })

    return result


@router.post("/approve/{vin}")
async def approve(vin: str):
    """Persist a pending VIN before moving its socket into the approved registry."""

    if vin not in state.pending_tbms:

        state.add_log(f"[APPROVAL][NOT_PENDING] approve requested for vin={vin}")

        return {
            "status": "not_found"
        }

    ws = state.pending_tbms[vin]
    
    try:
        database.ensure_connection()
        database.cursor.execute(
            """
            INSERT INTO registered_tbms
            (
                vin,
                sgw_version,
                spaak_version,
                added_on,
                inventory
            )
            VALUES
            (
                %s,
                %s,
                %s,
                %s,
                %s
            )
            ON CONFLICT (vin)
            DO UPDATE SET inventory=COALESCE(EXCLUDED.inventory, registered_tbms.inventory)
            """,
            (
                vin,
                "1.0",
                "1.0",
                datetime.now(ZoneInfo("Asia/Kolkata")),
                json.dumps(state.pending_inventory[vin], ensure_ascii=True)
                if vin in state.pending_inventory else None
            )
        )

        database.conn.commit()

    except Exception as e:

        state.add_log(
            f"[APPROVAL][DB_ERROR] vin={vin} {type(e).__name__}: {e}"
        )

        return {
            "status": "db_error",
            "message": str(e)
        }

    del state.pending_tbms[vin]
    state.pending_inventory.pop(vin, None)

    state.connected_tbms[vin] = ws

    await ws.send_text(
        json.dumps({
            "type": "approved"
        })
    )

    state.add_log(
        f"[APPROVAL][APPROVED] vin={vin} approved and registered; online vehicles={len(state.connected_tbms)}"
    )

    return {
        "status": "approved"
    }


@router.post("/reject/{vin}")
async def reject(vin: str):

    if vin not in state.pending_tbms:

        state.add_log(f"[APPROVAL][NOT_PENDING] reject requested for vin={vin}")

        return {
            "status": "not_found"
        }

    ws = state.pending_tbms[vin]

    await ws.send_text(
        json.dumps({
            "type": "rejected"
        })
    )

    await ws.close()

    del state.pending_tbms[vin]
    state.pending_inventory.pop(vin, None)

    state.add_log(
        f"[APPROVAL][REJECTED] vin={vin}"
    )

    return {
        "status": "rejected"
    }
