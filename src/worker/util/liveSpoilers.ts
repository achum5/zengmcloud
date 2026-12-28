// RESULTS NOT TO SHOW YET.
//
// The score bar and the ticker are on every page, so a game playing out live -
// this device's own, or a league-mate's broadcast - must not have its final
// in either until it has played out. That used to rest entirely on one flag
// (liveGameInProgress) freezing both bars, and the flag has many hands on it:
// a live page closing, a reconnect, a watch walked out of, a result arriving
// before its broadcast. Any of them dropping it for a moment let the bars
// repaint with the final, and the bar then froze WITH the spoiler in it.
//
// So the data feeding the bars leaves those games out as well: a game in this
// set reads as not played yet, whatever the flag is doing. The sync layer says
// which games those are (see connect.ts - its own module, like liveWatchGate,
// to keep the bars' code free of the sync imports).

import type { LocalStateUI } from "../../common/types.ts";

//
// Two kinds, because they end differently (see util/liveGameGate.ts):
// `watching` - this device's own live game, the one it is watching or being
// asked about, a result held for a broadcast on its way - stays out until this
// screen has played it out; `room` - every other game a league mate is
// playing live - until it is over on theirs, or (regular season) a day has
// been simmed past it.
export type LiveSpoilerSets = {
	watching: ReadonlySet<number>;
	room: ReadonlySet<number>;
};

let provider: (() => LiveSpoilerSets) | undefined;

export const setLiveSpoilerProvider = (
	fn: (() => LiveSpoilerSets) | undefined,
) => {
	provider = fn;
};

const NONE: ReadonlySet<number> = new Set();
const NO_SETS: LiveSpoilerSets = { watching: NONE, room: NONE };

// Games shown live by the clock rather than by somebody's screen: a game
// simmed into the file at its tip-off and played out on the clock from then
// (real-clock auto play) - whoever simmed it, and whether the day it was on
// has been closed since. Each one is `watching` (see above) till the clock
// says its live part is over, with no day sim showing it early: nothing is
// to be seen of it before then. The clock's side tells the bars when one
// ends (sync/connect.ts recheckLiveSpoilers).
let clockProvider: (() => ReadonlySet<number>) | undefined;

export const setLiveClockProvider = (
	fn: (() => ReadonlySet<number>) | undefined,
) => {
	clockProvider = fn;
};

const clockGids = (): ReadonlySet<number> => {
	try {
		return clockProvider?.() ?? NONE;
	} catch {
		return NONE;
	}
};

export const liveSpoilerSets = (): LiveSpoilerSets => {
	let sets: LiveSpoilerSets;
	try {
		sets = provider?.() ?? NO_SETS;
	} catch {
		sets = NO_SETS;
	}
	const clock = clockGids();
	if (clock.size === 0) {
		return sets;
	}
	return { watching: new Set([...sets.watching, ...clock]), room: sets.room };
};

export const liveSpoilerGids = (): ReadonlySet<number> => {
	const { watching, room } = liveSpoilerSets();
	if (room.size === 0) {
		return watching;
	}
	if (watching.size === 0) {
		return room;
	}
	return new Set([...watching, ...room]);
};

type BarGame = LocalStateUI["games"][number];

// A game still playing out, as the bar shows one not played yet: no score, no
// overtime, and the series standing as it was going in (a game row stores it
// as it stood after - this game's win already counted).
export const unplayed = (game: BarGame): BarGame => {
	const [a, b] = game.teams;
	const winner =
		a.pts === undefined || b.pts === undefined || a.pts === b.pts
			? undefined
			: a.pts > b.pts
				? 0
				: 1;
	return {
		...game,
		overtimes: 0,
		teams: game.teams.map((t, i) => ({
			...t,
			pts: undefined,
			sPts: undefined,
			playoffs: t.playoffs
				? {
						...t.playoffs,
						won: Math.max(0, t.playoffs.won - (winner === i ? 1 : 0)),
						lost: Math.max(
							0,
							t.playoffs.lost - (winner !== undefined && winner !== i ? 1 : 0),
						),
					}
				: undefined,
		})) as BarGame["teams"],
	};
};

// The bar's games with any still playing out shown as not played. When one is,
// nothing after it goes on the bar either: the next game's series record would
// give away who won.
export const hideLiveResults = (
	games: BarGame[],
	hidden: ReadonlySet<number> = liveSpoilerGids(),
): BarGame[] => {
	if (hidden.size === 0) {
		return games;
	}
	const out: BarGame[] = [];
	for (const game of games) {
		if (hidden.has(game.gid)) {
			out.push(unplayed(game));
			break;
		}
		out.push(game);
	}
	return out;
};

// A news story about one of these games: game stories link its box score.
const GAME_LINK = /game_log\/[^"/]+\/\d+\/(\d+)/g;

// A story about a game, whichever: it links one's box score.
export const linksAGame = (text: string | undefined): boolean =>
	!!text && /game_log\/[^"/]+\/\d+\/\d+/.test(text);

export const gamesLinked = (text: string | undefined): number[] =>
	[...(text ?? "").matchAll(GAME_LINK)].map((m) => Number(m[1]));

// The newest news story on this device from before a live game's result was
// here: the result came with everything its tip-off worked out - a clinch, a
// series, the season's end - and every story after this one may be one of
// those (see eventAfterLiveTipOff in liveGameGate.ts). Kept from the moment
// the result arrives (sync/changeset.ts noticeLiveResults) or this device's
// own live sim starts (game/play.ts); this device only, never synced.
const eventMarks = new Map<number, number>();

export const noteLiveEventMark = (gid: number, eid: number) => {
	if (eventMarks.has(gid)) {
		return;
	}
	eventMarks.set(gid, eid);
	// (A season's worth of live games at the most.)
	if (eventMarks.size > 200) {
		const oldest = eventMarks.keys().next().value;
		if (oldest !== undefined) {
			eventMarks.delete(oldest);
		}
	}
};

export const liveEventMark = (gid: number): number | undefined =>
	eventMarks.get(gid);

export const mentionsHiddenGame = (
	text: string | undefined,
	hidden: ReadonlySet<number> = liveSpoilerGids(),
): boolean => {
	if (!text || hidden.size === 0) {
		return false;
	}
	for (const m of text.matchAll(GAME_LINK)) {
		if (hidden.has(Number(m[1]))) {
			return true;
		}
	}
	return false;
};
