#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
Sonic Auto DJ for Kodi music playback using Plex Sonic Analysis.
"""
from collections import deque
from logging import getLogger
import random
from threading import Lock
from typing import Deque, Dict, List, Optional, Set, Tuple

from .plex_db import PlexDB
from . import app
from . import backgroundthread
from . import json_rpc as js
from . import plex_functions
from . import utils
from . import variables as v

LOG = getLogger('PLEX.auto_dj')

HISTORY_MAX_LEN: int = 150
RECENT_ARTISTS_MAX_LEN: int = 30
SONIC_QUERY_LIMIT: int = 50
RANDOM_FALLBACK_LIMIT: int = 40


def _int_setting(name: str, default: int, minimum: int, maximum: int) -> int:
    """Read an integer PKC setting, clamped to [minimum, maximum]."""
    try:
        value: int = int(utils.settings(name))
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, value))


def _distance_thresholds(base_distance: float) -> List[float]:
    """Build deduplicated progressive maxDistance thresholds up to 1.0."""
    thresholds: List[float] = []
    for candidate in (base_distance, min(1.0, base_distance + 0.25), 1.0):
        rounded: float = round(candidate, 2)
        if rounded not in thresholds:
            thresholds.append(rounded)
    return thresholds


class AutoDJ:
    """
    Continuously queues sonically similar tracks into Kodi's audio playlist
    when playback nears the end of the queue (works for single songs and
    albums alike).
    """

    def __init__(self) -> None:
        self._lock: Lock = Lock()
        self.session_active: bool = False
        self._history: Deque[int] = deque(maxlen=HISTORY_MAX_LEN)
        self._recent_artists: Deque[int] = deque(maxlen=RECENT_ARTISTS_MAX_LEN)

    @property
    def is_active(self) -> bool:
        """True if active via session toggle or always-on setting."""
        return (
            self.session_active
            or utils.settings('enableAutoDJ') == 'true'
        )

    def start_session(
        self,
        kodi_id: Optional[int] = None,
        kodi_type: Optional[str] = None,
    ) -> None:
        """
        Activate an on-demand Auto DJ session from the context menu.

        If audio is already playing the selected song/album, keeps playback
        going and immediately tops up the queue. Otherwise starts playing the
        selected song/album and lets PlayBackStart trigger the top-up.
        """
        self.session_active = True
        audio_playing: bool = (
            v.KODI_AUDIO_PLAYER_ID in app.PLAYSTATE.active_players
        )
        same_item: bool = False
        if audio_playing and kodi_id is not None:
            status: dict = app.PLAYSTATE.player_states[v.KODI_AUDIO_PLAYER_ID]
            if (
                kodi_type == v.KODI_TYPE_SONG
                and status.get('kodi_id') == int(kodi_id)
            ):
                same_item = True
            elif kodi_type == v.KODI_TYPE_ALBUM:
                same_item = self._is_playing_album(
                    status.get('kodi_id'), int(kodi_id)
                )

        if audio_playing and (kodi_id is None or same_item):
            LOG.info('Enabling Auto DJ for active audio playback')
            info: dict = js.get_player_props(v.KODI_AUDIO_PLAYER_ID)
            pos: int = info.get('position', 0)
            pos = pos if pos != -1 else 0
            task = backgroundthread.FunctionAsTask(
                self.top_up_queue, None, pos
            )
            backgroundthread.BGThreader.addTask(task)
        elif kodi_id is not None and kodi_type in (
            v.KODI_TYPE_SONG,
            v.KODI_TYPE_ALBUM,
        ):
            LOG.info('Starting Auto DJ playback for %s %s', kodi_type, kodi_id)
            with self._lock:
                self._history.clear()
                self._recent_artists.clear()
            app.PLAYQUEUES.audio.clear()
            item_key: str = (
                'songid' if kodi_type == v.KODI_TYPE_SONG else 'albumid'
            )
            js.playlist_add(
                v.KODI_AUDIO_PLAYER_ID, {item_key: int(kodi_id)}
            )
            app.APP.player.play(app.PLAYQUEUES.audio.kodi_pl, None, False, 0)

        utils.dialog(
            'notification',
            heading='{plex}',
            message=utils.lang(39733),
            icon='{plex}',
            time=3000,
        )

    def stop_session(self) -> None:
        """Stop an on-demand Auto DJ session and reset session history."""
        LOG.info('Stopping Auto DJ session')
        with self._lock:
            self.session_active = False
            self._history.clear()
            self._recent_artists.clear()
        utils.dialog(
            'notification',
            heading='{plex}',
            message=utils.lang(39734),
            icon='{plex}',
            time=3000,
        )

    def on_playback_stopped(self) -> None:
        """Reset session state when audio playback stops completely."""
        with self._lock:
            self.session_active = False
            self._history.clear()
            self._recent_artists.clear()

    def on_track_started(self, plex_id: Optional[int], pos: int) -> None:
        """
        Called by KodiMonitor when an audio track begins playing.
        Records history and schedules an async queue top-up if active.
        """
        if plex_id is not None:
            self._record_played_plex_id(plex_id)
        if not self.is_active:
            return
        task = backgroundthread.FunctionAsTask(self.top_up_queue, None, pos)
        backgroundthread.BGThreader.addTask(task)

    def top_up_queue(self, current_pos: int) -> None:
        """
        Ensure at least autoDJQueueSize upcoming tracks exist in Kodi's audio
        playlist after current_pos, seeding from the last track in the queue.
        """
        if not self.is_active or not app.CONN.online:
            return
        if not self._lock.acquire(blocking=False):
            LOG.debug('Auto DJ top_up_queue already running; skipping')
            return
        try:
            queue_size: int = _int_setting('autoDJQueueSize', 5, 1, 15)
            max_distance: float = (
                _int_setting('autoDJMaxDistance', 25, 5, 100) / 100.0
            )
            artist_cooldown: int = _int_setting(
                'autoDJArtistCooldown', 4, 0, 20
            )
            items: list = js.playlist_get_items(v.KODI_AUDIO_PLAYER_ID)
            if not items:
                return
            remaining: int = len(items) - 1 - current_pos
            if remaining >= queue_size:
                LOG.debug(
                    'Auto DJ: %s upcoming tracks >= target %s, nothing to add',
                    remaining,
                    queue_size,
                )
                return

            queued_kodi_ids: Set[int] = {
                int(entry['id'])
                for entry in items
                if entry.get('id') is not None
            }
            needed: int = queue_size - remaining

            with PlexDB(lock=False) as plexdb:
                seed_track: Optional[dict] = self._seed_from_playlist(
                    plexdb, items, artist_cooldown
                )
                if not seed_track:
                    LOG.debug(
                        'Auto DJ: could not resolve seed track from queue'
                    )
                    return
                seed_plex_id: int = seed_track['plex_id']
                for _ in range(needed):
                    if not self.is_active:
                        break
                    next_track: Optional[dict] = self._pick_next_track(
                        plexdb,
                        seed_plex_id,
                        queued_kodi_ids,
                        max_distance,
                        artist_cooldown,
                    )
                    if not next_track:
                        LOG.debug('Auto DJ: no candidate track found')
                        break
                    kodi_song_id: int = int(next_track['kodi_id'])
                    reply: dict = js.playlist_add(
                        v.KODI_AUDIO_PLAYER_ID, {'songid': kodi_song_id}
                    )
                    if reply and 'error' in reply:
                        LOG.error(
                            'Auto DJ: failed to queue song %s: %s',
                            kodi_song_id,
                            reply,
                        )
                        break
                    queued_kodi_ids.add(kodi_song_id)
                    self._record_track(next_track)
                    seed_plex_id = next_track['plex_id']
                    LOG.info(
                        'Auto DJ queued track plex_id=%s (kodi_id=%s)',
                        next_track['plex_id'],
                        kodi_song_id,
                    )
        finally:
            self._lock.release()

    def _is_playing_album(
        self, playing_kodi_id: Optional[int], album_kodi_id: int
    ) -> bool:
        """Check whether the playing song belongs to album_kodi_id."""
        if playing_kodi_id is None:
            return False
        with PlexDB(lock=False) as plexdb:
            track: Optional[dict] = plexdb.item_by_kodi_id(
                playing_kodi_id, v.KODI_TYPE_SONG
            )
        return bool(track and track.get('parent_id') == album_kodi_id)

    def _record_played_plex_id(self, plex_id: int) -> None:
        with self._lock:
            if plex_id not in self._history:
                self._history.append(plex_id)
            with PlexDB(lock=False) as plexdb:
                track: Optional[dict] = plexdb.song(plex_id)
            if track and track.get('artist_id') is not None:
                self._recent_artists.append(track['artist_id'])

    def _record_track(self, track: dict) -> None:
        plex_id: int = track['plex_id']
        if plex_id not in self._history:
            self._history.append(plex_id)
        artist_id: Optional[int] = track.get('artist_id')
        if artist_id is not None:
            self._recent_artists.append(artist_id)

    def _seed_from_playlist(
        self,
        plexdb: PlexDB,
        items: list,
        artist_cooldown: int,
    ) -> Optional[dict]:
        """
        Resolve the last synced song in the Kodi playlist as the sonic seed,
        and ensure tail artists are represented in the cooldown window.
        """
        seed_track: Optional[dict] = None
        tail_artists: List[int] = []
        tail_limit: int = max(artist_cooldown, 1)
        for entry in reversed(items):
            entry_id = entry.get('id')
            if entry_id is None:
                continue
            track: Optional[dict] = plexdb.item_by_kodi_id(
                int(entry_id), v.KODI_TYPE_SONG
            )
            if not track:
                continue
            if seed_track is None:
                seed_track = track
            if track['plex_id'] not in self._history:
                self._history.append(track['plex_id'])
            if (
                len(tail_artists) < tail_limit
                and track.get('artist_id') is not None
            ):
                tail_artists.append(track['artist_id'])
            if seed_track is not None and len(tail_artists) >= tail_limit:
                break
        for artist_id in reversed(tail_artists):
            if not self._recent_artists or (
                self._recent_artists[-1] != artist_id
            ):
                self._recent_artists.append(artist_id)
        return seed_track

    def _cooldown_artists(self, artist_cooldown: int) -> Set[int]:
        if artist_cooldown <= 0:
            return set()
        return set(list(self._recent_artists)[-artist_cooldown:])

    def _pick_next_track(
        self,
        plexdb: PlexDB,
        seed_plex_id: int,
        queued_kodi_ids: Set[int],
        max_distance: float,
        artist_cooldown: int,
    ) -> Optional[dict]:
        """
        Select a sonically similar track using progressive maxDistance
        widening, artist cooldown, session history filtering, and weighted
        random sampling. Falls back to a random synced library track if PMS
        returns no sonic candidates.
        """
        cooldown_artists: Set[int] = self._cooldown_artists(artist_cooldown)
        history_set: Set[int] = set(self._history)

        for threshold in _distance_thresholds(max_distance):
            xml = plex_functions.get_sonically_similar_tracks(
                seed_plex_id,
                limit=SONIC_QUERY_LIMIT,
                max_distance=threshold,
            )
            if xml is None:
                continue
            candidates: List[Tuple[dict, float]] = self._extract_candidates(
                plexdb, xml, queued_kodi_ids, history_set, threshold
            )
            if not candidates:
                continue
            preferred: List[Tuple[dict, float]] = [
                (track, dist)
                for track, dist in candidates
                if track.get('artist_id') not in cooldown_artists
            ]
            pool: List[Tuple[dict, float]] = preferred or candidates
            weights: List[float] = [
                max(0.05, 1.0 - dist) for _, dist in pool
            ]
            return random.choices(pool, weights=weights, k=1)[0][0]

        return self._pick_random_fallback(
            plexdb, queued_kodi_ids, history_set, cooldown_artists
        )

    @staticmethod
    def _extract_candidates(
        plexdb: PlexDB,
        xml: object,
        queued_kodi_ids: Set[int],
        history_set: Set[int],
        default_distance: float,
    ) -> List[Tuple[dict, float]]:
        candidates: List[Tuple[dict, float]] = []
        seen: Set[int] = set()
        for elem in xml:
            raw_id: Optional[str] = elem.get('ratingKey')
            if not raw_id:
                continue
            try:
                cand_plex_id: int = int(raw_id)
            except ValueError:
                continue
            if cand_plex_id in history_set or cand_plex_id in seen:
                continue
            track: Optional[dict] = plexdb.song(cand_plex_id)
            if not track or int(track['kodi_id']) in queued_kodi_ids:
                continue
            try:
                distance: float = float(
                    elem.get('distance', default_distance)
                )
            except (TypeError, ValueError):
                distance = default_distance
            seen.add(cand_plex_id)
            candidates.append((track, distance))
        return candidates

    @staticmethod
    def _pick_random_fallback(
        plexdb: PlexDB,
        queued_kodi_ids: Set[int],
        history_set: Set[int],
        cooldown_artists: Set[int],
    ) -> Optional[dict]:
        """Fallback to a random synced track if sonic analysis has no match."""
        tracks: List[Dict] = plexdb.random_songs(limit=RANDOM_FALLBACK_LIMIT)
        valid: List[Dict] = [
            track
            for track in tracks
            if track
            and int(track['kodi_id']) not in queued_kodi_ids
            and track['plex_id'] not in history_set
        ]
        if not valid:
            return None
        preferred: List[Dict] = [
            track
            for track in valid
            if track.get('artist_id') not in cooldown_artists
        ]
        return random.choice(preferred or valid)


AUTO_DJ: AutoDJ = AutoDJ()
