#!/usr/local/bin/python
"""Patch Synapse Sliding Sync for retention invalidation.

Retention generations are consumed only for explicit room subscriptions. Rooms
that merely appear in a Sliding Sync list (including background/list sync) must
not consume an invalidation, otherwise Element X can keep stale persistent
timeline chunks and never receive a reset when the room is opened later.
"""

from pathlib import Path

import synapse.handlers.sliding_sync

handler_path = Path(synapse.handlers.sliding_sync.__file__)
handler_text = handler_path.read_text()

handler_import = (
    "from synapse_retention.module import (\n"
    "    get_unseen_invalidation_rooms,\n"
    "    should_force_limited,\n"
    ")\n"
)
handler_import_marker = "from synapse.api.constants import "

handler_old = (
    "        relevant_rooms_to_send_map = interested_rooms.relevant_rooms_to_send_map\n"
)
handler_new = (
    "        relevant_rooms_to_send_map = dict(interested_rooms.relevant_rooms_to_send_map)\n"
    "        retention_subscription_rooms = set(\n"
    "            (sync_config.room_subscriptions or {}).keys()\n"
    "        )\n"
    "        force_retention_rooms = await get_unseen_invalidation_rooms(\n"
    "            sync_config.requester, retention_subscription_rooms\n"
    "        )\n"
    "        for room_id in force_retention_rooms:\n"
    "            room_sync_config = relevant_room_map.get(room_id)\n"
    "            if room_sync_config is not None and room_sync_config.timeline_limit > 0:\n"
    "                relevant_rooms_to_send_map[room_id] = room_sync_config\n"
)

room_result_old = (
    "            # Filter out empty room results during incremental sync\n"
    "            if room_sync_result or not from_token:\n"
    "                rooms[room_id] = room_sync_result\n"
)
force_room_reset = (
    "            # Retention invalidation is consumed only by an explicit room\n"
    "            # subscription with a real timeline boundary. A list/background\n"
    "            # sync must leave the generation unseen for the later room open.\n"
    "            if room_id in force_retention_rooms and room_sync_result.prev_batch is not None:\n"
    "                if await should_force_limited(sync_config.requester, room_id):\n"
    "                    # matrix-rust-sdk skips the limited reset when every returned\n"
    "                    # event is already cached (all-duplicates fast path). Force an\n"
    "                    # empty gappy timeline instead: limited=true + prev_batch with\n"
    "                    # no events makes EventCache shrink the stale linked chunk.\n"
    "                    room_sync_result = attr.evolve(\n"
    "                        room_sync_result,\n"
    "                        timeline_events=[],\n"
    "                        bundled_aggregations=None,\n"
    "                        limited=True,\n"
    "                        num_live=0,\n"
    "                    )\n"
    "\n"
)

room_result_new = force_room_reset + (
    "            # Filter out empty room results during incremental sync. Forced\n"
    "            # retention rooms must still be serialized so limited=true reaches\n"
    "            # matrix-rust-sdk and rebuilds its persistent linked chunk.\n"
    "            if room_sync_result or not from_token or room_id in force_retention_rooms:\n"
    "                rooms[room_id] = room_sync_result\n"
)

# Synapse 1.167 keeps every RoomResult for extensions (including sticky events)
# and filters empty results in the REST serializer. Mark only our forced reset
# as a result that must be sent, preserving the normal truthiness rules.
modern_room_result_old = (
    "            rooms[room_id] = room_sync_result\n"
    "\n"
    "        if relevant_rooms_to_send_map:\n"
)
modern_room_result_new = force_room_reset.replace(
    "                        num_live=0,\n",
    "                        num_live=0,\n"
    "                        retention_reset=True,\n",
) + modern_room_result_old
result_field_old = (
    "        highlight_count: int\n"
    "\n"
    "        def __bool__(self) -> bool:\n"
)
result_field_new = result_field_old.replace(
    "        highlight_count: int\n",
    "        highlight_count: int\n"
    "        retention_reset: bool = False\n",
)
result_bool_old = (
    "                self.initial\n"
    "                # We need to let the client know if any of the info has changed\n"
)
result_bool_new = result_bool_old.replace(
    "                self.initial\n",
    "                self.initial\n"
    "                or self.retention_reset\n",
)


def replace_once(text: str, old: str, new: str, description: str) -> str:
    if new in text:
        return text
    if text.count(old) != 1:
        raise SystemExit(f"Unsupported Synapse {description}; refusing to patch")
    return text.replace(old, new, 1)

if handler_import not in handler_text:
    if handler_import_marker not in handler_text:
        raise SystemExit(f"Synapse handler import marker not found in {handler_path}")
    handler_text = handler_text.replace(
        handler_import_marker, handler_import + handler_import_marker, 1
    )

if handler_new not in handler_text:
    if handler_old not in handler_text:
        raise SystemExit(f"Synapse relevant-room marker not found in {handler_path}")
    handler_text = handler_text.replace(handler_old, handler_new, 1)

legacy_layout = room_result_new in handler_text or room_result_old in handler_text
if legacy_layout:
    handler_text = replace_once(
        handler_text, room_result_old, room_result_new, "legacy room result"
    )
else:
    import synapse.types.handlers.sliding_sync

    result_path = Path(synapse.types.handlers.sliding_sync.__file__)
    result_text = result_path.read_text()
    handler_text = replace_once(
        handler_text, modern_room_result_old, modern_room_result_new, "modern room result"
    )
    result_text = replace_once(result_text, result_field_old, result_field_new, "RoomResult fields")
    result_text = replace_once(
        result_text, result_bool_old, result_bool_new, "RoomResult truthiness"
    )
    compile(result_text, str(result_path), "exec")

compile(handler_text, str(handler_path), "exec")
if not legacy_layout:
    result_path.write_text(result_text)
    print(f"patched {result_path}")

handler_path.write_text(handler_text)
print(f"patched {handler_path}")
