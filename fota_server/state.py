"""Process-local online-device registries and bounded in-memory server logs."""

from datetime import datetime
from uuid import uuid4

pending_auth = {}
pending_tbms = {}
pending_inventory = {}
connected_tbms = {}
logs = []
log_sequences = []
next_log_sequence = 0
log_generation = uuid4().hex
MAX_LOGS = 2000


def add_log(msg):
    global next_log_sequence

    msg = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {msg}"

    print(msg)

    logs.append(msg)
    next_log_sequence += 1
    log_sequences.append(next_log_sequence)

    if len(logs) > MAX_LOGS:
        logs.pop(0)
        log_sequences.pop(0)


def get_log_updates(generation="", after=0):
    global next_log_sequence
    if len(log_sequences) < len(logs):
        missing_sequences = len(logs) - len(log_sequences)
        log_sequences.extend(range(next_log_sequence + 1, next_log_sequence + missing_sequences + 1))
        next_log_sequence += missing_sequences
    elif len(log_sequences) > len(logs):
        del log_sequences[:len(log_sequences) - len(logs)]

    latest_sequence = log_sequences[-1] if log_sequences else next_log_sequence
    reset = generation != log_generation or after > latest_sequence
    if log_sequences and after < log_sequences[0] - 1:
        reset = True
    entries = [
        {"id": sequence, "message": message}
        for sequence, message in zip(log_sequences, logs)
        if reset or sequence > after
    ]
    return {
        "generation": log_generation,
        "cursor": latest_sequence,
        "reset": reset,
        "entries": entries
    }


def clear_logs():
    global log_generation
    logs.clear()
    log_sequences.clear()
    log_generation = uuid4().hex
