"""The Metra Tracker integration."""

from __future__ import annotations

import logging

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant

from .const import DOMAIN

_LOGGER = logging.getLogger(__name__)

PLATFORMS = [Platform.SENSOR]


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up Metra Tracker from a config entry."""
    hass.data.setdefault(DOMAIN, {})
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry.

    If this entry owned the live-position slots for its route, release the
    claim and reload a sibling entry on the same route so live tracking moves
    across rather than disappearing. Without this, deleting the entry that
    happened to be set up first would silently remove live positions from a
    working configuration.
    """
    unloaded = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if not unloaded:
        return False

    domain_data = hass.data.get(DOMAIN, {})
    domain_data.pop(entry.entry_id, None)

    route_id = (entry.data.get("line") or "").strip()

    owners = domain_data.get("_live_owner", {})
    if route_id and owners.get(route_id) == entry.entry_id:
        owners.pop(route_id, None)
        sibling = next(
            (
                e
                for e in hass.config_entries.async_entries(DOMAIN)
                if e.entry_id != entry.entry_id
                and (e.data.get("line") or "").strip() == route_id
            ),
            None,
        )
        if sibling is not None:
            _LOGGER.debug(
                "Live positions for %s moving from %s to %s",
                route_id, entry.entry_id, sibling.entry_id,
            )
            hass.async_create_task(
                hass.config_entries.async_reload(sibling.entry_id)
            )

    return True
