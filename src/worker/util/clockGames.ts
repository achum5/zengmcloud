// THE GAMES BEING PLAYED OUT BY THE LEAGUE'S CLOCK, on this device.
//
// Under auto play's real clock every game is simmed at its tip, into the file
// and out to the room, and is live on every device from then till the clock
// says it's over (common/clockGame.ts) - whoever simmed it, whether this
// device was here at the time, and whether the day has ended since. Nothing
// is sent to say so: it's in the game's row, and which games are live is
// worked out from the rows here and the time, whenever it's asked. So a
// device that slept, reloaded or came in late, or whose connection is down,
// has the same games live as every other.
//
// The league's cache keeps this up (db/Cache.ts): a row that comes in - this
// device's own sim, a league mate's, the league's file being opened - is
// known here in the same breath, before anything can read it. A sim here says
// so sooner still, as the game's other rows are written before its own
// (expectClockGames).
//
// Its own module, free of the rest of the worker: the cache is under
// everything.

import {
	clockGame,
	clockGameLive,
	type ClockGame,
} from "../../common/clockGame.ts";
import { roomNow } from "../../common/roomClock.ts";
import type { Game } from "../../common/types.ts";

type ClockRow = Pick<
	Game,
	| "gid"
	| "day"
	| "onClock"
	| "periodEnds"
	| "playoffs"
	| "scoring"
	| "numPeriods"
> & { season?: number; teams: { tid: number }[] };

export type LiveClockGame = ClockGame & {
	gid: number;
	day: number | undefined;
	playoffs: boolean;
	// Home then away.
	tids: [number, number];
	// Its row isn't in the cache yet: until when to go on expecting it.
	expectedTill?: number;
};

const games = new Map<number, LiveClockGame>();

let onChange: (() => void) | undefined;

// Told whenever a game that's live comes in or goes away (sync/clockLive.ts).
export const setClockGamesListener = (fn: (() => void) | undefined) => {
	onChange = fn;
};

const toLive = (row: ClockRow): LiveClockGame | undefined => {
	const game = clockGame(row);
	return (
		game && {
			...game,
			gid: row.gid,
			day: row.day,
			playoffs: row.playoffs === true,
			tids: [row.teams[0]!.tid, row.teams[1]!.tid],
		}
	);
};

// A game's row, as it goes into the cache.
export const noteClockGame = (row: ClockRow) => {
	const game = row.onClock ? toLive(row) : undefined;
	if (game && clockGameLive(game, roomNow())) {
		games.set(row.gid, game);
		onChange?.();
	} else if (games.delete(row.gid)) {
		onChange?.();
	}
};

export const forgetClockGame = (gid: number) => {
	if (games.delete(gid)) {
		onChange?.();
	}
};

// The cache's games all read again: these are the ones there are.
export const resetClockGames = () => {
	games.clear();
	onChange?.();
};

// Games simmed here, about to be written.
const EXPECTED_MS = 60_000;
export const expectClockGames = (rows: Iterable<ClockRow>) => {
	const now = roomNow();
	for (const row of rows) {
		const game = toLive(row);
		if (game && clockGameLive(game, now)) {
			games.set(row.gid, { ...game, expectedTill: now + EXPECTED_MS });
		}
	}
	onChange?.();
};

export const liveClockGames = (now = roomNow()): LiveClockGame[] => {
	const live: LiveClockGame[] = [];
	for (const [gid, game] of games) {
		if (
			!clockGameLive(game, now) ||
			(game.expectedTill !== undefined && now > game.expectedTill)
		) {
			games.delete(gid);
		} else {
			live.push(game);
		}
	}
	return live;
};

export const liveClockGame = (gid: number, now = roomNow()) => {
	const game = games.get(gid);
	return game && clockGameLive(game, now) ? game : undefined;
};

export const liveClockGids = (): ReadonlySet<number> =>
	new Set(liveClockGames().map(({ gid }) => gid));

// Results of games simmed by the clock are being written right now, on this
// device: what they gave rise to is around before their rows are.
export const writingClockGames = () =>
	liveClockGames().some((game) => game.expectedTill !== undefined);

// For a page about to read the league: waits out the moment those results are
// partly written, when a man's line can have a game in it that isn't here to
// be taken back out (liveGameShown.ts).
const WRITTEN_WAIT_MS = 5000;
export const clockGamesWritten = async () => {
	const till = Date.now() + WRITTEN_WAIT_MS;
	while (writingClockGames() && Date.now() < till) {
		await new Promise((resolve) => {
			setTimeout(resolve, 20);
		});
	}
};

// When the last of the games live now is over.
export const clockGamesLiveTill = (): number | undefined => {
	let till: number | undefined;
	for (const { endsAt } of liveClockGames()) {
		till = Math.max(till ?? endsAt, endsAt);
	}
	return till;
};
