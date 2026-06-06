"""
Load Playlist Handler Module

Handles load_playlist message processing and decision engine coordination.
Extracted from ws_client.py to centralize load playlist logic.
"""

import logging
import time
from typing import Dict, Any, Optional, List
from ...contracts.playlist_item import normalize_playlist, validate_playlist


class LoadPlaylistHandler:
    """
    Handles load_playlist message processing and decision engine coordination.
    
    Processes playlist updates, validates data, and coordinates
    with the decision engine for optimal loading behavior.
    """
    
    def __init__(self, logger: logging.Logger, ws_client):
        self.logger = logger
        self.ws_client = ws_client
    
    async def _should_auto_play(self, items: List[Dict[str, Any]], now_uuid: Optional[str], reason: Optional[str] = None) -> bool:
        """
        Determine if auto-play should be triggered.
        
        Returns:
            True if auto-play should happen, False otherwise
        """
        # Don't auto-play on skip
        if reason == 'skip':
            self.logger.info("[AUTO_PLAY] Skip reason - no auto-play")
            return False
        
        # Don't auto-play if playlist is empty
        if len(items) == 0 or not now_uuid:
            self.logger.info("[AUTO_PLAY] Empty playlist or no now_playing - no auto-play")
            return False
        
        # Check if already playing
        current_play_state = getattr(self.ws_client, '_current_play_state', None)
        current_uuid = getattr(self.ws_client._now_playing, 'now_playing_uuid', None) if hasattr(self.ws_client, '_now_playing') else None
        
        if current_play_state == 'PLAYING' and current_uuid == now_uuid:
            self.logger.info("[AUTO_PLAY] Already playing this song - no auto-play needed")
            return False
        
        # Check tablet pairing status
        tablet_paired = getattr(self.ws_client, '_tablet_paired', False)
        boot_mode = getattr(self.ws_client, '_boot_mode', False)
        idle_locked = getattr(self.ws_client, '_idle_locked', False)
        idle_mode = getattr(self.ws_client, '_idle_mode', 'off')
        
        # Auto-play conditions:
        # 1. Tablet paired - always auto-play
        if tablet_paired:
            self.logger.info("[AUTO_PLAY] Tablet paired - will auto-play")
            return True
        
        # 2. Not in boot mode AND not idle locked AND not in promo mode
        if not boot_mode and not idle_locked and idle_mode != 'promo':
            self.logger.info("[AUTO_PLAY] Normal mode - will auto-play")
            return True
        
        self.logger.info(f"[AUTO_PLAY] Not auto-playing: boot_mode={boot_mode}, idle_locked={idle_locked}, idle_mode={idle_mode}, tablet_paired={tablet_paired}")
        return False
    
    async def _execute_auto_play(self, items: List[Dict[str, Any]], now_uuid: str, now_id: Optional[int] = None):
        """
        Execute auto-play for the now_playing item.
        """
        # Find the now_playing item
        target_item = None
        for item in items:
            item_uuid = item.get('playlist_uuid') or item.get('uuid')
            if item_uuid == now_uuid:
                target_item = item
                break
            # Also check by id if uuid not found
            if now_id and item.get('playlist_id') == now_id:
                target_item = item
                break
        
        if not target_item:
            self.logger.warning(f"[AUTO_PLAY] Could not find now_playing item with uuid={now_uuid}")
            return
        
        url = target_item.get('url') or target_item.get('file_path')
        if not url:
            self.logger.warning(f"[AUTO_PLAY] No URL for item: {target_item.get('title')}")
            return
        
        self.logger.info(f"[AUTO_PLAY] 🎵 Auto-playing: {target_item.get('title', 'Unknown')}")
        
        # Get player controller
        player_controller = getattr(self.ws_client, 'player_controller', None)
        if player_controller:
            try:
                # Use synchronous call since we're in async context
                await player_controller.play_url_or_file(
                    url,
                    is_youtube=target_item.get('is_youtube', False),
                    current_item=target_item,
                    source="auto_play"
                )
                self.logger.info(f"[AUTO_PLAY] ✅ Playback initiated")
            except Exception as e:
                self.logger.error(f"[AUTO_PLAY] Failed to start playback: {e}")
    
    async def handle(self, message_dict: Dict[str, Any]) -> bool:
        """
        Handle load_playlist message.
        
        Args:
            message_dict: Parsed load_playlist message dictionary
            
        Returns:
            True if handled successfully, False otherwise
        """
        try:
            # 📊 Handle both legacy format and command-based format
            data = message_dict.get('data', message_dict.get('payload', message_dict))
            
            if not data:
                self.logger.warning("[LOAD_PLAYLIST] No data/payload in load_playlist message")
                return False
            
            # Extract and validate playlist
            items = data.get("items") or data.get("playlist", [])
            if not isinstance(items, list):
                self.logger.warning(f"[LOAD_PLAYLIST] Invalid items format: {type(items)}")
                return False
            
            # Log successful parsing
            self.logger.info(f"[LOAD_PLAYLIST] 📥 Received {len(items)} items in payload")
            
            # Normalize and validate playlist
            normalized_items = normalize_playlist(items)
            if not validate_playlist(normalized_items):
                self.logger.error("[LOAD_PLAYLIST] Playlist validation failed")
                return False
            
            self.logger.info(f"[LOAD_PLAYLIST] ✅ Normalized {len(normalized_items)} items successfully")
            
            # Extract metadata
            now_uuid = data.get("now_playing_uuid")
            now_id = data.get("now_playing_id") 
            revision = data.get("revision", 0)
            current_index = data.get("current_index")
            incoming_revision = revision
            
            self.logger.info(
                f"[LOAD_PLAYLIST] Received {len(items)} items from server "
                f"(now_id={now_id} now_uuid={now_uuid} rev={incoming_revision})"
            )
            
            # Store last load_playlist payload for SSOT
            self.ws_client._last_load_playlist_payload = data.copy()
            
            # 🎯 PATCH: Empty playlist must override revision gate/debounce
            # Detect empty payload: len(items)==0 and now_playing_uuid is None and now_playing_id is None
            is_empty_payload = (
                len(items) == 0 and 
                now_uuid is None and 
                now_id is None
            )
            
            # 🎯 EOF LOCK: Release EOF lock when server sends IDLE state
            if now_uuid is None:
                player_controller = getattr(self.ws_client, 'player_controller', None)
                if (player_controller and 
                    hasattr(player_controller, '_eof_lock_active') and 
                    player_controller._eof_lock_active):
                    player_controller._eof_lock_active = False
                    self.logger.info("[EOF_LOCK] released by server IDLE state")
                    
                    # 🎯 Clear MPV property for Lua
                    try:
                        if hasattr(player_controller, 'mpv') and player_controller.mpv:
                            player_controller.mpv.set_property("user-data/eof-lock-active", "false")
                            self.logger.info("[EOF_LOCK] cleared MPV property for Lua")
                    except Exception as e:
                        self.logger.warning(f"[EOF_LOCK] Failed to clear MPV property: {e}")
            
            # 🎯 BOOT MODE: Handle initial connection
            if hasattr(self.ws_client, '_boot_mode') and self.ws_client._boot_mode:
                self.logger.info("[BOOT_MODE] load_playlist received during boot mode")
                
                # Apply playlist state first
                await self._apply_playlist_state_sync_only(
                    items=items,
                    now_uuid=now_uuid,
                    now_id=now_id,
                    revision=incoming_revision
                )
                
                # Check if tablet already paired
                tablet_paired = getattr(self.ws_client, '_tablet_paired', False)
                
                if tablet_paired:
                    self.logger.info("[BOOT_MODE] Tablet already paired - exiting boot mode and auto-playing")
                    self.ws_client._boot_mode = False
                    
                    # Now auto-play the now_playing item
                    if now_uuid and len(items) > 0:
                        if await self._should_auto_play(items, now_uuid, data.get('reason')):
                            await self._execute_auto_play(items, now_uuid, now_id)
                    return True
                else:
                    self.logger.info("[BOOT_MODE] No tablet paired yet - staying in boot mode (no auto-play)")
                    await self._force_stopped_state_with_lua(source="boot_mode_playlist_load")
                    return True

            # 🎯 HYBRID IDLE: Mark activity if playlist has items
            if len(items) > 0 and hasattr(self.ws_client, 'mark_activity'):
                self.ws_client.mark_activity("load_playlist_non_empty")
                # 🛡️ PLAYLIST EMPTY GUARD: Reset flag when playlist has items
                self.ws_client._playlist_is_empty = False
            
            # 🛑 HARD IDLE LOCK: Check if idle lock is enabled and release if valid new playlist
            if hasattr(self.ws_client, '_idle_locked') and self.ws_client._idle_locked:
                # Allow idle lock release only if:
                # - items.length > 0
                # - now_playing_uuid != None  
                # - reason is NOT "skip"
                if (len(items) > 0 and now_uuid is not None and 
                    data.get('reason') != 'skip'):
                    self.ws_client._idle_locked = False
                    self.logger.info(f"[IDLE_LOCK] released (reason=new_play_request)")
                    
                    # 🎯 AUTO-PLAY: Start playback after idle lock release
                    if now_uuid and len(items) > 0:
                        if await self._should_auto_play(items, now_uuid, data.get('reason')):
                            await self._execute_auto_play(items, now_uuid, now_id)
                else:
                    # 🎯 FIX: Process state data but block playback only
                    self.logger.info(f"[IDLE_LOCK] idle lock active: processing load_playlist state only (no playback)")
                    
                    # Always update: revision, playlist snapshot, ssot state, lua state
                    await self._apply_playlist_state_sync_only(
                        items=items,
                        now_uuid=now_uuid,
                        now_id=now_id,
                        revision=incoming_revision
                    )
                    
                    # If locked, do not start playback even if server sent now_playing
                    await self._force_stopped_state_with_lua(source="load_playlist_idle_lock_state_sync")
                    return True
            
            # 🎯 HYBRID IDLE: Block empty playlist loads when in promo mode
            if (hasattr(self.ws_client, '_idle_mode') and 
                self.ws_client._idle_mode == 'promo' and 
                len(items) == 0):
                self.logger.info(f"[IDLE_LOCK] blocking empty playlist (promo active)")
                return True
            
            if is_empty_payload:
                self.logger.info("[LOAD_PLAYLIST] 🎯 EMPTY playlist detected - bypassing revision gate/debounce")
                # Handle empty playlist deterministically
                await self.ws_client._handle_empty_playlist(data)
                return True
            
            # Debounce check - re-enabled for production
            current_time = time.time()
            if (current_time - self.ws_client._last_load_playlist_time < self.ws_client._load_playlist_cooldown and
                normalized_items == self.ws_client._last_playlist_hash):
                self.logger.info("[LOAD_PLAYLIST] Debounce: same playlist, skipped")
                return True
            
            # Update debounce tracking
            self.ws_client._last_load_playlist_time = current_time
            self.ws_client._last_playlist_hash = normalized_items
            
            # Use decision engine
            decision_data = {
                'items': normalized_items,
                'now_uuid': now_uuid,
                'now_id': now_id,
                'revision': incoming_revision,
                'current_revision': self.ws_client._last_revision,
                'last_revision': self.ws_client._last_revision,
                'current_uuid': self.ws_client._now_playing.now_playing_uuid,
                'current_playlist': getattr(self.ws_client.player_controller, 'current_playlist', []),
                'current_index': getattr(self.ws_client.player_controller, 'current_index', None)
            }
            
            decision_result = self.ws_client.decision_engine.decide_load_action(
                data=decision_data,
                incoming_items=normalized_items
            )
            
            decision = decision_result.get('decision', 'RELOAD_FILE')
            current_item = decision_result.get('current_item')
            current_index = decision_result.get('current_index')
            should_emit_events = decision_result.get('should_emit_events', True)
            
            self.logger.info(f"[LOAD_PLAYLIST] Using decision: {decision} current_item={current_item is not None} current_index={current_index} should_emit_events={should_emit_events}")
            
            # 🛑 HARD IDLE LOCK: Block SWITCH decisions when idle lock is active
            if (hasattr(self.ws_client, '_idle_locked') and self.ws_client._idle_locked and 
                decision in ['SWITCH', 'RELOAD', 'RELOAD_FILE']):
                self.logger.info(f"[IDLE_LOCK] blocking playback restart (source=decision_engine) decision={decision}")
                return True
            
            # 🎯 HYBRID IDLE: Block SWITCH decisions when in promo mode
            if (hasattr(self.ws_client, '_idle_mode') and 
                self.ws_client._idle_mode == 'promo' and 
                decision in ['SWITCH', 'RELOAD', 'RELOAD_FILE']):
                self.logger.info(f"[IDLE_LOCK] blocking autoplay (promo active) decision={decision}")
                return True
            
            # Handle special case where MPV is empty but item has URL
            if decision == 'SWITCH' and 'mpv_empty_has_url' in decision_result.get('reason', []):
                self.logger.info("[LOAD_PLAYLIST] 🔄 MPV empty but item has URL - forcing load")
                # Force load the URL directly instead of going through load_playlist_v2
                if current_item:
                    url = current_item.get('url') or current_item.get('file_path')
                    if url:
                        self.logger.info(f"[LOAD_PLAYLIST] 🎵 Forcing direct load: {url}")
                        await self.player_controller.play_url_or_file(
                            url,
                            is_youtube=current_item.get('is_youtube', False),
                            current_item=current_item
                        )
                        return True
                else:
                    self.logger.warning("[LOAD_PLAYLIST] ⚠️ No URL available in current_item")
                    return False
            
            # Log before execution for SWITCH decisions
            if decision in ['SWITCH', 'RELOAD', 'RELOAD_FILE']:
                item_title = current_item.get('title', 'Unknown') if current_item else 'None'
                self.logger.info(f"[LOAD_PLAYLIST] 🎵 executing {decision}: loading {item_title}...")
                
                # 🎯 EOF LOCK: Release EOF lock when server commands play
                player_controller = getattr(self.ws_client, 'player_controller', None)
                if (player_controller and 
                    hasattr(player_controller, '_eof_lock_active') and 
                    player_controller._eof_lock_active):
                    player_controller._eof_lock_active = False
                    self.logger.info("[EOF_LOCK] released by server play")
                    
                    # 🎯 Clear MPV property for Lua
                    try:
                        if hasattr(player_controller, 'mpv') and player_controller.mpv:
                            player_controller.mpv.set_property("user-data/eof-lock-active", "false")
                            self.logger.info("[EOF_LOCK] cleared MPV property for Lua")
                    except Exception as e:
                        self.logger.warning(f"[EOF_LOCK] Failed to clear MPV property: {e}")
            
            # Apply decision using existing load_playlist_v2 logic
            # This preserves all existing behavior while using the router
            result = await self._execute_load_playlist_v2(
                items=normalized_items,
                now_uuid=now_uuid,
                now_id=now_id,
                revision=incoming_revision,
                decision=decision,
                current_item=current_item,
                current_index=current_index,
                should_emit_events=should_emit_events
            )
            
            # Log after execution
            if decision in ['SWITCH', 'RELOAD', 'RELOAD_FILE']:
                self.logger.info(f"[LOAD_PLAYLIST] ✅ {decision} completed")
            
            # 🎯 AUTO-PLAY: Start playback if conditions are met
            # Only auto-play if this is a normal load_playlist (not already handled by special cases)
            if (len(items) > 0 and now_uuid and 
                not getattr(self.ws_client, '_boot_mode', False) and
                not getattr(self.ws_client, '_idle_locked', False) and
                decision not in ['IGNORE', 'DEBOUNCE']):
                
                should_play = await self._should_auto_play(items, now_uuid, data.get('reason'))
                
                if should_play:
                    # Check if not already playing
                    current_uuid = getattr(self.ws_client._now_playing, 'now_playing_uuid', None) if hasattr(self.ws_client, '_now_playing') else None
                    if current_uuid != now_uuid:
                        await self._execute_auto_play(items, now_uuid, now_id)
                    else:
                        self.logger.info(f"[AUTO_PLAY] Already playing now_playing song, skipping")
            
            return result
            
        except Exception as e:
            self.logger.error(f"[LOAD_PLAYLIST] Error processing load playlist: {e}", exc_info=True)
            return False
    
    async def _execute_load_playlist_v2(self, items: List[Dict[str, Any]], now_uuid: Optional[str],
                                now_id: Optional[int], revision: int, decision: str,
                                current_item: Optional[Dict[str, Any]], current_index: Optional[int],
                                should_emit_events: bool) -> bool:
        """
        Execute load playlist v2 logic (moved from original ws_client).

        This method contains the exact same logic as the original,
        just relocated to the handler module.
        """
        try:
            # This is the exact same logic as the original load_playlist_v2 method
            # All the complex decision handling, MPV commands, and state updates
            # are preserved here - just moved location.

            # For brevity in this refactor, I'll call the original method
            # since it contains all the complex logic that we want to preserve
            result = await self.ws_client._load_playlist_v2_original(
                payload=items,
                data={
                    'now_uuid': now_uuid,
                    'now_id': now_id,
                    'revision': revision,
                    'current_item': current_item,
                    'current_index': current_index,
                    'should_emit_events': should_emit_events
                },
                decision_result={
                    'decision': decision,
                    'current_item': current_item,
                    'current_index': current_index,
                    'should_emit_events': should_emit_events
                }
            )
            return result

        except Exception as e:
            self.logger.error(f"[LOAD_PLAYLIST_V2] Error executing: {e}", exc_info=True)
            return False

    async def _apply_playlist_state_sync_only(self, items: List[Dict[str, Any]], now_uuid: Optional[str],
                                              now_id: Optional[int], revision: int):
        """
        Apply playlist state synchronization without triggering playback.
        
        This ensures decoder stays in sync with server state even during idle lock.
        """
        try:
            # Update revision tracking
            if revision > 0:
                self.ws_client._last_revision = revision
                self.logger.info(f"[IDLE_LOCK] Updated revision to {revision}")
            
            # Update playlist snapshot
            if hasattr(self.ws_client.player_controller, 'current_playlist'):
                self.ws_client.player_controller.current_playlist = items
                self.logger.info(f"[IDLE_LOCK] Updated playlist snapshot with {len(items)} items")
            
            # Update now_playing state (but don't trigger playback)
            if now_uuid:
                self.ws_client._now_playing.update_authoritative(
                    uuid=now_uuid,
                    song_id=now_id,
                    source="load_playlist_idle_lock"
                )
                self.logger.info(f"[IDLE_LOCK] Updated now_playing: uuid={now_uuid} id={now_id}")
            
            self.logger.info(f"[IDLE_LOCK] ✅ State sync completed (no playback)")
            
        except Exception as e:
            self.logger.error(f"[IDLE_LOCK] Failed to sync state: {e}", exc_info=True)

    async def _force_stopped_state_with_lua(self, source: str = "idle_lock"):
        """
        Force STOPPED state and push Lua state update during idle lock.
        
        This ensures Lua overlay shows correct idle state while preventing playback.
        """
        try:
            # Force play_state to STOPPED
            self.ws_client._current_play_state = "STOPPED"
            
            # Push Lua state to maintain overlay
            if hasattr(self.ws_client, '_emit_lua_state_update'):
                await self.ws_client._emit_lua_state_update(source=source, force=True)
                self.logger.info(f"[IDLE_LOCK] Pushed Lua state: source={source}")
            
            self.logger.info(f"[IDLE_LOCK] ✅ Forced STOPPED state with Lua update")
            
        except Exception as e:
            self.logger.error(f"[IDLE_LOCK] Failed to force stopped state: {e}", exc_info=True)
