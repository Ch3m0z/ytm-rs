//! A phone casting here from the YouTube Music app (`crate::ytcast`): the songs it casts
//! become the queue, and what it adds or takes out of its queue follows here.
//!
//! The song asked for is looked up alone and starts at once; the phone's other songs are
//! looked up after it and join the queue around it as they arrive.

use std::time::Duration;

use crate::backend::{CastPart, Req};
use crate::link::Link;
use crate::model::Track;

use super::{Action, App};

/// The songs a phone cast, as it last listed them.
#[derive(Default)]
pub(super) struct CastQueue {
    ids: Vec<String>,
    /// Lookups are numbered: an answer for an older cast is dropped.
    ask: u64,
}

impl App {
    pub(super) fn cast_play(&mut self, ids: Vec<String>, index: usize, start: Duration) {
        let Some(id) = ids.get(index).cloned() else { return };
        if self.jam.guest() {
            log::info!("cast: ignored, this is someone else's jam");
            return;
        }
        // The same list, another song in it (picked in the phone's queue): a jump.
        if ids == self.cast_queue.ids
            && let Some(at) = self.queue.entries.iter().position(|e| e.track.id == id)
        {
            if Some(at) != self.queue.index {
                self.apply(Action::QueueJump(at));
            } else if start > Duration::from_secs(1) {
                self.seek_to(start);
            }
            return;
        }
        self.cast_queue.ids = ids;
        self.cast_queue.ask += 1;
        self.backend.request(Req::CastTracks { ids: vec![id], ask: self.cast_queue.ask, part: CastPart::First { index, start } });
    }

    pub(super) fn cast_update(&mut self, ids: Vec<String>) {
        if ids == self.cast_queue.ids || self.jam.guest() || self.cast_queue.ids.is_empty() {
            return;
        }
        let old = std::mem::replace(&mut self.cast_queue.ids, ids.clone());
        // Taken out on the phone: out here too, unless it's playing.
        let gone: Vec<&String> = old.iter().filter(|id| !ids.contains(id)).collect();
        for id in gone {
            if let Some(i) = self.queue.entries.iter().enumerate().position(|(i, e)| e.track.id == *id && Some(i) != self.queue.index) {
                let _ = self.queue.remove(i);
            }
        }
        // Added on the phone: each goes after the song before it there.
        let added: Vec<(String, Option<String>)> = ids
            .iter()
            .enumerate()
            .filter(|(_, id)| !old.contains(id))
            .map(|(i, id)| (id.clone(), i.checked_sub(1).map(|p| ids[p].clone())))
            .collect();
        if added.is_empty() {
            self.prefetch_next();
            return;
        }
        let (ids, after): (Vec<String>, Vec<Option<String>>) = added.into_iter().unzip();
        self.backend.request(Req::CastTracks { ids, ask: self.cast_queue.ask, part: CastPart::Added { after } });
    }

    pub(super) fn on_cast_tracks(&mut self, ask: u64, part: CastPart, tracks: Vec<Option<Track>>) {
        if ask != self.cast_queue.ask {
            return;
        }
        match part {
            CastPart::First { index, start } => {
                let Some(track) = tracks.into_iter().next().flatten() else {
                    self.toast(crate::tr!("link-not-found"));
                    return;
                };
                let link = Link::Song { id: track.id.clone(), list: None, start: (start >= Duration::from_secs(1)).then(|| start.as_secs() as u32) };
                self.play_from_link(&link, |app| app.play_list(vec![track], 0));
                // The rest of the phone's list, around it.
                let ids = &self.cast_queue.ids;
                let before: Vec<String> = ids[..index.min(ids.len())].to_vec();
                let after: Vec<String> = ids.get(index + 1..).map(<[String]>::to_vec).unwrap_or_default();
                if !after.is_empty() {
                    self.backend.request(Req::CastTracks { ids: after, ask, part: CastPart::After });
                }
                if !before.is_empty() {
                    self.backend.request(Req::CastTracks { ids: before, ask, part: CastPart::Before });
                }
            }
            CastPart::After => {
                for t in tracks.into_iter().flatten() {
                    self.queue.enqueue(t);
                }
                self.prefetch_next();
            }
            CastPart::Before => {
                for (gap, t) in tracks.into_iter().flatten().enumerate() {
                    self.queue.insert_at(gap, t);
                }
            }
            CastPart::Added { after } => {
                for (t, prev) in tracks.into_iter().zip(after) {
                    let Some(t) = t else { continue };
                    let at = prev.and_then(|p| self.queue.entries.iter().rposition(|e| e.track.id == p));
                    match at {
                        Some(at) => self.queue.insert_at(at + 1, t),
                        None => {
                            self.queue.enqueue(t);
                        }
                    }
                }
                self.prefetch_next();
            }
        }
    }
}
