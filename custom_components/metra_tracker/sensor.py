"""Sensor platform for Metra train arrivals (Public GTFS API)."""

from __future__ import annotations

import time
from datetime import datetime, timedelta
from typing import Any

from google.transit import gtfs_realtime_pb2

from homeassistant.components.sensor import SensorEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.util.dt import get_time_zone, now as ha_now
from homeassistant.helpers.device_registry import async_get
from homeassistant.util import slugify

from .const import (
    DOMAIN,
    CONF_API_TOKEN,
    CONF_LINE,
    DEFAULT_SCAN_INTERVAL,
    CONF_ORIGIN_STATION,
    CONF_DEST_STATION,
)

from .utils import (
    async_ensure_schedule_zip,
    async_build_route_context,
    _LOGGER,
)

from .schedule import async_get_next_scheduled_trips


# Live-position slots. Sized from Metra's own GTFS static schedule by counting
# maximum concurrent trips per route:
#
#   ME      14 @ 07:20      BNSF    13 @ 07:15      UP-N   10 @ 17:32
#   UP-NW   14 @ 07:07      RI      10 @ 07:04      UP-W   10 @ 18:25
#   MD-N     9 @ 07:05      MD-W     9 @ 17:22      SWS     5 @ 07:27
#   NCS      4 @ 07:10      HC       2 @ 06:25
#
# Worst case is 14 (ME and UP-NW at morning rush), so 18 leaves genuine
# headroom on every line rather than sitting exactly at the limit. The route
# filter follows ctx.route_id, so this must cover whichever line is configured
# - not just UP-W. Empty slots cost nothing: no API calls, no work, just an
# entity reporting 'idle'.
#
# Per-trip entities are not an option: Metra publishes 662 UP-W trips and
# 1,780 on ME across all service patterns.
LIVE_TRAIN_SLOTS = 18

# The /positions endpoint is SYSTEM-WIDE and takes no route parameter: one
# request returns every reporting vehicle on every line, and each coordinator
# filters to its own route afterwards. Measured 2026-09-03: 172 vehicles
# across 9 routes in a single response.
#
# So the number of identical requests scaled with the number of config
# entries. Two entries is the normal case, not an edge case - the integration
# is directional, so a user typically has "home -> downtown" and the reverse -
# and a second line doubles it again.
#
# The cache is therefore keyed on the FEED, not the route. One request per
# cycle for the whole integration, however many entries or lines exist.
#
# Two designs were tried and rejected:
#   - Gating the fetch on live-slot ownership. Simpler, and wrong: the
#     non-owning entry's arrival sensors would silently lose their
#     latitude/longitude, so one direction would appear on the map and the
#     other would not.
#   - Keying the cache per route. Plausible, and wrong for the same reason the
#     problem exists: two entries on different lines get different keys and
#     make two identical system-wide requests.
#
# TTL sits just under DEFAULT_SCAN_INTERVAL so a sibling polling within the
# same cycle reuses the result while nothing is ever carried across two
# cycles. Staleness stays visible regardless: position_age_s is computed from
# the feed's own timestamps, not from when we fetched.
_POSITIONS_CACHE_KEY = "_positions_feed_cache"
_POSITIONS_CACHE_TTL = max(1, DEFAULT_SCAN_INTERVAL - 5)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Metra Tracker sensors from a config entry."""
    coordinator = MetraArrivalsCoordinator(hass, entry)
    # Store per-entry data under hass.data[DOMAIN][entry_id]
    hass.data.setdefault(DOMAIN, {}).setdefault(entry.entry_id, {})[
        "coordinator"
    ] = coordinator
    await coordinator.async_config_entry_first_refresh()

    device_registry = async_get(hass)
    device = device_registry.async_get_or_create(
        config_entry_id=entry.entry_id,
        configuration_url="https://metra.com/metra-gtfs-api",
        identifiers={(DOMAIN, entry.entry_id)},
        manufacturer="Metra",
        name=entry.title,
    )

    trainsensors = [
        MetraTrainSensor(coordinator, entry, 1, device),
        MetraTrainSensor(coordinator, entry, 2, device),
        MetraTrainSensor(coordinator, entry, 3, device),
    ]
    async_add_entities(trainsensors, update_before_add=True)

    # Live position entities. Additive: the three arrival sensors above are
    # untouched, and anything consuming them keeps working unchanged.
    # Live positions belong to the ROUTE, not to this entry. Ben's design is
    # directional - a user typically adds "my station -> downtown" AND
    # "downtown -> my station", both on the same line - so creating live slots
    # per entry would duplicate every train. Exactly one entry per route_id
    # owns them; the rest skip.
    route_id = (entry.data.get(CONF_LINE) or "").strip()
    owners = hass.data.setdefault(DOMAIN, {}).setdefault("_live_owner", {})
    if route_id and owners.get(route_id) in (None, entry.entry_id):
        owners[route_id] = entry.entry_id

        # Entities are named from the ROUTE, not entry.title, so their ids stay
        # stable if ownership ever moves to a sibling entry.
        live_device = device_registry.async_get_or_create(
            config_entry_id=entry.entry_id,
            configuration_url="https://metra.com/metra-gtfs-api",
            identifiers={(DOMAIN, f"live_{route_id}")},
            manufacturer="Metra",
            # Device name is the bare route id on purpose. HA composes
            # "<device name> <entity name>", so "UP-W" + "Live Train 2" gives
            # sensor.up_w_live_train_2. Naming the device "UP-W Live Trains"
            # produced sensor.up_w_live_trains_up_w_live_train_2.
            name=route_id,
        )
        livesensors = [
            MetraLiveTrainSensor(coordinator, entry, slot, live_device, route_id)
            for slot in range(1, LIVE_TRAIN_SLOTS + 1)
        ]
        async_add_entities(livesensors, update_before_add=True)
        _LOGGER.debug("Entry %s owns live positions for route %s",
                      entry.entry_id, route_id)
    else:
        _LOGGER.debug(
            "Route %s already served by entry %s; skipping live slots for %s",
            route_id, owners.get(route_id), entry.entry_id,
        )

    hass.data[DOMAIN][entry.entry_id].update(
        {"device": device, "sensors": trainsensors}
    )


class MetraArrivalsCoordinator(DataUpdateCoordinator):
    """Fetch realtime updates and merge with static schedule to return next 3 trains."""

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            update_interval=timedelta(seconds=DEFAULT_SCAN_INTERVAL),
        )
        self._api_token = (entry.data.get(CONF_API_TOKEN) or "").strip()

        # Stored as route_id (per GTFS)
        self._route_id = (entry.data.get(CONF_LINE) or "").strip()

        # Stored as stop_id codes
        self._origin_stop_id = (entry.data.get(CONF_ORIGIN_STATION) or "").strip()
        self._destination_stop_id = (entry.data.get(CONF_DEST_STATION) or "").strip()

        self._tz = get_time_zone("America/Chicago")
        self._ctx = None  # RouteContext, built lazily

        # Sticky trip_id -> slot assignment. Without stickiness the slot order
        # reshuffles whenever a train enters or leaves service, and map markers
        # jump between entities instead of moving smoothly.
        self._slot_by_trip: dict[str, int] = {}

    @property
    def ctx(self):
        """Expose RouteContext to sensors."""
        return self._ctx

    async def _fetch_realtime_by_trip(self, session) -> dict[str, dict[str, Any]]:
        """Return realtime predictions indexed by trip_id for our configured route."""
        if not self._api_token:
            return {}

        url = f"https://gtfspublic.metrarr.com/gtfs/public/tripupdates?api_token={self._api_token}"
        realtime: dict[str, dict[str, Any]] = {}

        async with session.get(url, timeout=15) as response:
            if response.status != 200:
                raise RuntimeError(f"Realtime request failed HTTP {response.status}")

            raw_bytes = await response.read()

            feed_cls = getattr(gtfs_realtime_pb2, "FeedMessage", None)
            if feed_cls is None:
                raise RuntimeError(
                    "gtfs_realtime_pb2.FeedMessage not found. "
                    "Install/upgrade gtfs-realtime-bindings."
                )
            feed = feed_cls()  # type: ignore[operator]
            feed.ParseFromString(raw_bytes)

        ctx = self._ctx
        if ctx is None:
            return {}

        for entity in feed.entity:
            if not entity.HasField("trip_update"):
                continue

            tu = entity.trip_update
            trip = tu.trip

            if (trip.route_id or "").strip() != ctx.route_id:
                continue

            trip_id = (trip.trip_id or "").strip()
            if not trip_id:
                continue

            live_dep: datetime | None = None
            live_arr: datetime | None = None
            live_delay_min: int | None = None

            for stu in tu.stop_time_update:
                stop_id = (stu.stop_id or "").strip()

                # ORIGIN: prefer departure.time, fallback arrival.time
                if stop_id == ctx.origin_stop_id:
                    ts = 0
                    if stu.HasField("departure") and getattr(stu.departure, "time", 0):
                        ts = int(stu.departure.time)
                        if getattr(stu.departure, "delay", None) is not None:
                            live_delay_min = int(stu.departure.delay) // 60
                    elif stu.HasField("arrival") and getattr(stu.arrival, "time", 0):
                        ts = int(stu.arrival.time)
                        if getattr(stu.arrival, "delay", None) is not None:
                            live_delay_min = int(stu.arrival.delay) // 60

                    if ts:
                        live_dep = datetime.fromtimestamp(ts, tz=self._tz)

                # DESTINATION: prefer arrival.time, fallback departure.time
                if stop_id == ctx.destination_stop_id:
                    ts = 0
                    if stu.HasField("arrival") and getattr(stu.arrival, "time", 0):
                        ts = int(stu.arrival.time)
                    elif stu.HasField("departure") and getattr(
                        stu.departure, "time", 0
                    ):
                        ts = int(stu.departure.time)

                    if ts:
                        live_arr = datetime.fromtimestamp(ts, tz=self._tz)

            if live_dep or live_arr:
                realtime[trip_id] = {
                    "live_dep_dt": live_dep,
                    "live_arr_dt": live_arr,
                    "delay_min": live_delay_min,
                }

        return realtime

    def _assign_slots(
        self, positions_by_trip: dict[str, dict[str, Any]]
    ) -> list[dict[str, Any] | None]:
        """Place live trains into stable slots.

        A trip keeps its slot for the whole of its run; the slot is released
        only once the trip stops appearing in the feed. Trains are NOT filtered
        by movement - Metra reports speed 0 for everything, and a halted train
        is exactly when its position matters most.
        """
        live_ids = set(positions_by_trip)

        # release slots whose trip has finished
        for trip_id in [t for t in self._slot_by_trip if t not in live_ids]:
            del self._slot_by_trip[trip_id]

        taken = set(self._slot_by_trip.values())
        for trip_id in sorted(live_ids):
            if trip_id in self._slot_by_trip:
                continue
            free = next(
                (i for i in range(LIVE_TRAIN_SLOTS) if i not in taken), None
            )
            if free is None:
                _LOGGER.debug(
                    "More than %s live trains; %s not shown",
                    LIVE_TRAIN_SLOTS, trip_id,
                )
                break
            self._slot_by_trip[trip_id] = free
            taken.add(free)

        slots: list[dict[str, Any] | None] = [None] * LIVE_TRAIN_SLOTS
        for trip_id, idx in self._slot_by_trip.items():
            data = dict(positions_by_trip[trip_id])
            data["trip_id"] = trip_id
            slots[idx] = data
        return slots

    async def _fetch_positions_feed(self, session) -> dict[str, dict[str, Any]]:
        """Return EVERY reporting vehicle in the /positions feed, by trip_id.

        Deliberately unfiltered. The endpoint takes no route parameter - one
        request returns the whole system - so filtering here would mean every
        route fetching the same payload separately. Each record carries its own
        route_id and _positions_for_route selects from it.

        Mirrors _fetch_realtime_by_trip but reads the sibling /positions feed,
        which carries VehiclePosition records (lat/lon/bearing) rather than
        StopTimeUpdates. Both feeds key on trip_id, so positions join directly
        onto the trips already being tracked.

        Failures are swallowed and logged: position data is a bonus, and a
        problem here must never take the arrival times down with it.
        """
        if not self._api_token:
            return {}

        url = (
            "https://gtfspublic.metrarr.com/gtfs/public/positions"
            f"?api_token={self._api_token}"
        )
        positions: dict[str, dict[str, Any]] = {}

        try:
            async with session.get(url, timeout=15) as response:
                if response.status != 200:
                    _LOGGER.debug("Positions request failed HTTP %s", response.status)
                    return {}
                raw_bytes = await response.read()

            feed_cls = getattr(gtfs_realtime_pb2, "FeedMessage", None)
            if feed_cls is None:
                return {}
            feed = feed_cls()  # type: ignore[operator]
            feed.ParseFromString(raw_bytes)
        except Exception:  # noqa: BLE001
            _LOGGER.debug("Could not fetch/decode positions feed.", exc_info=True)
            return {}

        feed_ts = int(getattr(feed.header, "timestamp", 0) or 0)

        for entity in feed.entity:
            if not entity.HasField("vehicle"):
                continue

            veh = entity.vehicle
            trip = veh.trip

            # Most vehicles in this feed carry an EMPTY route_id - 143 of 172
            # in a sample taken 2026-09-03 - and cannot be attributed to a
            # line at all. Dropped here rather than per route, since no route
            # filter would ever claim them.
            route_id = (trip.route_id or "").strip()
            if not route_id:
                continue

            trip_id = (trip.trip_id or "").strip()
            if not trip_id:
                continue

            pos = veh.position
            lat = getattr(pos, "latitude", None)
            lon = getattr(pos, "longitude", None)
            if not lat or not lon:
                continue

            veh_ts = int(getattr(veh, "timestamp", 0) or 0)
            positions[trip_id] = {
                "route_id": route_id,
                "latitude": round(float(lat), 6),
                "longitude": round(float(lon), 6),
                "bearing": (
                    round(float(pos.bearing)) if getattr(pos, "bearing", None) else None
                ),
                # Metra does not set speed AT ALL - measured 0 of 28 attributed
                # vehicles, 2026-09-05. Protobuf returns 0 for an unset field,
                # so the falsy check below maps it to None correctly; the
                # earlier note that Metra "leaves speed at 0" described the
                # symptom rather than the cause.
                "speed": (
                    round(float(pos.speed), 1) if getattr(pos, "speed", None) else None
                ),
                "vehicle_label": (veh.vehicle.label or veh.vehicle.id or "").strip()
                or None,
                "current_stop_id": (veh.stop_id or "").strip() or None,
                "position_age_s": (feed_ts - veh_ts) if (feed_ts and veh_ts) else None,
            }

        return positions

    async def _positions_for_route(self, session) -> dict[str, dict[str, Any]]:
        """Positions for this route, from a feed fetched once per cycle.

        The /positions endpoint is system-wide and takes no route parameter, so
        the cache is keyed on the FEED, not on the route. Every coordinator in
        the integration shares one request per cycle no matter how many config
        entries or how many different lines are configured.

        Keying it per route looked reasonable and was wrong: two entries on
        different lines got different cache keys and made two identical
        system-wide requests, which is the exact configuration this was
        supposed to fix.
        """
        cache = self.hass.data.setdefault(DOMAIN, {})
        now = time.monotonic()
        cached = cache.get(_POSITIONS_CACHE_KEY)
        if cached is not None and (now - cached[0]) < _POSITIONS_CACHE_TTL:
            feed = cached[1]
        else:
            feed = await self._fetch_positions_feed(session)
            # Cached even when empty. A failed or empty fetch is a real answer
            # for this cycle, and retrying it once per sibling coordinator is
            # the behaviour being removed.
            cache[_POSITIONS_CACHE_KEY] = (now, feed)

        route_id = self._route_id
        return {
            trip_id: {k: v for k, v in rec.items() if k != "route_id"}
            for trip_id, rec in feed.items()
            if rec.get("route_id") == route_id
        }

    async def _async_update_data(self) -> dict[str, Any]:
        current_time = ha_now(self._tz)

        try:
            session = async_get_clientsession(self.hass)

            # Ensure schedule.zip exists
            try:
                await async_ensure_schedule_zip(self.hass, session)
            except Exception:  # noqa: BLE001
                _LOGGER.debug("Could not ensure schedule.zip cache.", exc_info=True)

            # Build RouteContext once (uses cached schedule.zip)
            if self._ctx is None:
                self._ctx = await async_build_route_context(
                    self.hass,
                    session,
                    route_id=self._route_id,
                    origin_stop_id=self._origin_stop_id,
                    destination_stop_id=self._destination_stop_id,
                )

            ctx = self._ctx
            if ctx is None:
                return {"error": "RouteContext not initialized"}

            # 1) Scheduled: next trips INCLUDING tomorrow (lookahead_days)
            scheduled = await async_get_next_scheduled_trips(
                self.hass,
                session,
                route_short_or_id=ctx.route_id,  # schedule.py can resolve short/id
                start_stop_id=ctx.origin_stop_id,
                end_stop_id=ctx.destination_stop_id,
                now_local=current_time,
                limit=3,
                lookahead_days=7,
            )

            # 2) Realtime overlay
            realtime_by_trip = await self._fetch_realtime_by_trip(session)

            # 2b) Live vehicle positions overlay (best-effort, shared per route)
            positions_by_trip = await self._positions_for_route(session)

            trains: list[dict[str, Any]] = []

            for s in scheduled:
                trip_id = s["trip_id"]

                sched_dep_dt: datetime = s["scheduled_departure_dt"]
                sched_arr_dt: datetime | None = s.get("scheduled_arrival_dt")

                live = realtime_by_trip.get(trip_id, {})
                live_dep_dt: datetime | None = live.get("live_dep_dt")
                live_arr_dt: datetime | None = live.get("live_arr_dt")

                dep_dt = live_dep_dt or sched_dep_dt
                arr_dt = live_arr_dt or sched_arr_dt

                is_live = bool(live_dep_dt or live_arr_dt)

                delay_min = live.get("delay_min")
                if delay_min is None and live_dep_dt:
                    delay_min = int((live_dep_dt - sched_dep_dt).total_seconds() // 60)

                trains.append(
                    {
                        # Primary times (used by sensor state)
                        "start_time": dep_dt.strftime("%H:%M"),
                        "end_time": arr_dt.strftime("%H:%M") if arr_dt else None,
                        "start_full": dep_dt.isoformat(),
                        "end_full": arr_dt.isoformat() if arr_dt else None,
                        "date": dep_dt.date(),
                        "trip_id": trip_id,
                        "is_live": is_live,
                        # Schedule baseline
                        "scheduled_start_time": sched_dep_dt.strftime("%H:%M"),
                        "scheduled_end_time": (
                            sched_arr_dt.strftime("%H:%M") if sched_arr_dt else None
                        ),
                        "scheduled_start_full": sched_dep_dt.isoformat(),
                        "scheduled_end_full": (
                            sched_arr_dt.isoformat() if sched_arr_dt else None
                        ),
                        "delay_min": delay_min,
                        # Extra info from schedule.py
                        "trip_headsign": s.get("trip_headsign"),
                        "direction_id": s.get("direction_id"),
                        "service_id": s.get("service_id"),
                        "route_id": s.get("route_id") or ctx.route_id,
                        # Live position, when this trip is actually moving.
                        # Absent entirely when not running, so the map does not
                        # show a stale marker.
                        **(positions_by_trip.get(trip_id) or {}),
                    }
                )

            # Best-effort fallback: realtime-only if schedule lookup yields nothing
            if not trains and realtime_by_trip:
                fallback: list[dict[str, Any]] = []
                for trip_id, live in realtime_by_trip.items():
                    live_dep = live.get("live_dep_dt")
                    live_arr = live.get("live_arr_dt")
                    if not live_dep:
                        continue
                    if (live_dep - current_time).total_seconds() < -300:
                        continue

                    fallback.append(
                        {
                            "start_time": live_dep.strftime("%H:%M"),
                            "end_time": (
                                live_arr.strftime("%H:%M") if live_arr else None
                            ),
                            "start_full": live_dep.isoformat(),
                            "end_full": live_arr.isoformat() if live_arr else None,
                            "date": live_dep.date(),
                            "trip_id": trip_id,
                            "is_live": True,
                            "scheduled_start_time": None,
                            "scheduled_end_time": None,
                            "scheduled_start_full": None,
                            "scheduled_end_full": None,
                            "delay_min": live.get("delay_min"),
                            "route_id": ctx.route_id,
                            **(positions_by_trip.get(trip_id) or {}),
                        }
                    )

                fallback.sort(key=lambda x: x["start_full"])
                trains = fallback[:3]

            return {
                "trains": trains,
                "live_trains": self._assign_slots(positions_by_trip),
                "count": len(trains),
                "last_update": current_time.isoformat(),
                "line_name": ctx.route_label,
                "start_station_name": ctx.stop_display(ctx.origin_stop_id),
                "end_station_name": ctx.stop_display(ctx.destination_stop_id),
            }

        except Exception as ex:  # noqa: BLE001
            _LOGGER.exception("Error fetching or decoding GTFS data: %s", ex)
            return {"error": str(ex)}


class MetraLiveTrainSensor(SensorEntity):
    """One slot in the live-position pool: a train currently on the route.

    State is the train number when a train occupies the slot, otherwise
    'idle'. Latitude/longitude are published only when occupied, so Home
    Assistant's map plots the train while it runs and shows nothing - rather
    than a stale marker - once it has finished.
    """

    _attr_icon = "mdi:train-variant"
    _attr_should_poll = False
    # Without this the device name is prepended to a name that already
    # contains it, doubling the prefix in the entity id.
    _attr_has_entity_name = True

    def __init__(self, coordinator, entry: ConfigEntry, slot: int, device,
                 route_id: str = "") -> None:
        self._coordinator = coordinator
        self._slot = slot
        self._route_id = route_id
        # Named and keyed by ROUTE so the ids survive a change of owning entry.
        # Entity name carries ONLY the distinguishing part; HA prepends the
        # device name (the route id).
        self._attr_name = f"Live Train {slot}"
        self._attr_unique_id = f"{DOMAIN}_live_{route_id or entry.entry_id}_{slot}"
        self._device = device

    @property
    def device_info(self):
        return {"identifiers": self._device.identifiers}

    def _train(self) -> dict[str, Any] | None:
        slots = (self._coordinator.data or {}).get("live_trains") or []
        if self._slot - 1 < len(slots):
            return slots[self._slot - 1]
        return None

    @property
    def state(self) -> str:
        train = self._train()
        if not train:
            return "idle"
        return train.get("vehicle_label") or train.get("trip_id") or "running"

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        train = self._train()
        if not train:
            return {"slot": self._slot, "occupied": False}

        attrs: dict[str, Any] = {
            "slot": self._slot,
            "occupied": True,
            "trip_id": train.get("trip_id"),
            "vehicle_label": train.get("vehicle_label"),
            "bearing": train.get("bearing"),
            "speed": train.get("speed"),
            "current_stop_id": train.get("current_stop_id"),
            "position_age_s": train.get("position_age_s"),
            "last_update": (self._coordinator.data or {}).get("last_update"),
            "line_name": (self._coordinator.data or {}).get("line_name"),
        }
        # HA's map keys on these exact attribute names.
        if train.get("latitude") is not None and train.get("longitude") is not None:
            attrs["latitude"] = train["latitude"]
            attrs["longitude"] = train["longitude"]
        return attrs

    @property
    def available(self) -> bool:
        return self._coordinator.last_update_success and "error" not in (
            self._coordinator.data or {}
        )

    async def async_added_to_hass(self) -> None:
        self.async_on_remove(
            self._coordinator.async_add_listener(self.async_write_ha_state)
        )


class MetraTrainSensor(SensorEntity):
    """Representation of an individual upcoming Metra train."""

    _attr_icon = "mdi:train"
    _attr_has_entity_name = True

    def __init__(
        self,
        coordinator: MetraArrivalsCoordinator,
        entry: ConfigEntry,
        train_number: int,
        device,
    ) -> None:
        self._coordinator = coordinator
        self._train_number = train_number
        self._entry = entry
        self._attr_unique_id = f"metra_{entry.entry_id}_train_{train_number}"
        self._device = device

        ctx = coordinator.ctx
        if ctx is not None:
            self._attr_name = ctx.entity_name(train_number)

            start_disp = ctx.stop_display(ctx.origin_stop_id)
            end_disp = ctx.stop_display(ctx.destination_stop_id)
            # Clean entity_id for new installs
            self._attr_suggested_object_id = slugify(
                f"{ctx.route_label}_{start_disp}_{end_disp}_{train_number}"
            )
        else:
            self._attr_name = f"Train {train_number}"

    @property
    def device_info(self):
        return {
            "identifiers": self._device.identifiers,
            "name": self._device.name,
            "manufacturer": self._device.manufacturer,
        }

    @property
    def state(self) -> str:
        if not self.available:
            return "Unavailable"

        trains = (self._coordinator.data or {}).get("trains", [])
        if len(trains) >= self._train_number:
            train = trains[self._train_number - 1]
            today = ha_now(self._coordinator._tz).date()
            date_str = (
                " (Tomorrow)" if train.get("date") and train["date"] != today else ""
            )
            end_time = train.get("end_time")
            if end_time:
                return f"{train['start_time']} → {end_time}{date_str}"
            return f"{train['start_time']}{date_str}"

        return "No upcoming trains"

    @property
    def extra_state_attributes(self) -> dict[str, Any]:
        if not self.available:
            return {}

        base_attrs: dict[str, Any] = {
            "last_update": (self._coordinator.data or {}).get("last_update"),
            "train_number": self._train_number,
            "departure_station": (self._coordinator.data or {}).get(
                "start_station_name"
            ),
            "arrival_station": (self._coordinator.data or {}).get("end_station_name"),
            "line_name": (self._coordinator.data or {}).get("line_name"),
        }

        trains = (self._coordinator.data or {}).get("trains", [])
        if len(trains) >= self._train_number:
            train = trains[self._train_number - 1]
            base_attrs.update(
                {
                    "departure_time": train.get("start_time"),
                    "arrival_time": train.get("end_time"),
                    "departure_full": train.get("start_full"),
                    "arrival_full": train.get("end_full"),
                    "trip_id": train.get("trip_id"),
                    # field for understanding if there are realtime updates or not
                    "is_live": train.get("is_live", False),
                    # schedule baseline + delay
                    "scheduled_departure_time": train.get("scheduled_start_time"),
                    "scheduled_arrival_time": train.get("scheduled_end_time"),
                    "scheduled_departure_full": train.get("scheduled_start_full"),
                    "scheduled_arrival_full": train.get("scheduled_end_full"),
                    "delay_min": train.get("delay_min"),
                    # extra relevant info
                    "trip_headsign": train.get("trip_headsign"),
                    "direction_id": train.get("direction_id"),
                    "service_id": train.get("service_id"),
                    "route_id": train.get("route_id"),
                }
            )

            # Live position. Only published when the train is actually
            # reporting - HA's map keys on the literal attribute names
            # 'latitude' and 'longitude', and will plot this entity
            # automatically once both are present.
            if train.get("latitude") is not None and train.get("longitude") is not None:
                base_attrs.update(
                    {
                        "latitude": train.get("latitude"),
                        "longitude": train.get("longitude"),
                        "bearing": train.get("bearing"),
                        "speed": train.get("speed"),
                        "vehicle_label": train.get("vehicle_label"),
                        "current_stop_id": train.get("current_stop_id"),
                        "position_age_s": train.get("position_age_s"),
                    }
                )

        return base_attrs

    @property
    def available(self) -> bool:
        return self._coordinator.last_update_success and "error" not in (
            self._coordinator.data or {}
        )

    async def async_added_to_hass(self) -> None:
        await super().async_added_to_hass()
        self.async_on_remove(
            self._coordinator.async_add_listener(self.async_write_ha_state)
        )

    @property
    def should_poll(self) -> bool:
        return False
