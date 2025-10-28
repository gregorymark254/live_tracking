# globals.py
from typing import Set, Tuple
from fastapi import WebSocket

# (order_id, websocket)
connected_clients: Set[Tuple[str, WebSocket]] = set()
