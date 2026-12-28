// THE GAMES LIVE BY THE LEAGUE'S CLOCK, ON SCREEN.
//
// Which games those are, and where each one is, every device works out for
// itself from their rows and the room's time (util/clockGames.ts,
// common/clockGame.ts). Here is what goes with that: the tick that keeps it
// moving, each game as the header's live scores have it, and the play-by-play
// of each, put up in the room by the device that simmed it so that any other
// can watch it. connect.ts puts these together with the live games league
// mates play on their own screens.

import {
	clockGameScore,
	elamFrom,
	type ClockGame,
} from "../../../common/clockGame.ts";
import { roomNow } from "../../../common/roomClock.ts";
import { isAllStarGame } from "../../../common/specialGames.ts";
import type { FrozenRatings, MpLiveGame } from "../../../common/types.ts";
import type { LiveClockGame } from "../../util/clockGames.ts";
import g from "../../util/g.ts";
import {
	compressSerialized,
	decompressSerialized,
	deserializeChangeset,
	serializeChangeset,
} from "./serialize.ts";

// THE TICK. Only while a game is live; on the second, so that every device's
// clocks turn over together; and a few times a second for one being watched,
// whose plays come up as they happen.
const TICK_MS = 1000;
const WATCH_TICK_MS = 250;
// A game came in or went: soon, and once for a whole night's of them.
const CHANGE_MS = 50;

export const createClockTicker = ({
	live,
	watching,
	onTick,
	now = roomNow,
}: {
	// Whether there's anything to tick for.
	live: () => boolean;
	watching: () => boolean;
	onTick: () => void;
	now?: () => number;
}) => {
	let timer: ReturnType<typeof setTimeout> | undefined;
	const arm = (ms: number) => {
		clearTimeout(timer);
		timer = setTimeout(tick, ms);
		// (In Node, where the tests run, no reason to stay up.)
		(timer as { unref?: () => void }).unref?.();
	};
	const tick = () => {
		timer = undefined;
		try {
			onTick();
		} catch (error) {
			console.error("Live games by the clock failed", error);
		}
		if (timer === undefined && live()) {
			const every = watching() ? WATCH_TICK_MS : TICK_MS;
			arm(every - (((now() % every) + every) % every));
		}
	};
	return {
		// What there is to show has changed.
		changed: () => arm(CHANGE_MS),
		stop: () => {
			clearTimeout(timer);
			timer = undefined;
		},
	};
};

// What a live game is known by next to any other's (startedAt, elsewhere the
// moment its simmer pressed play): the same on every device, and no two alike.
export const clockStartedAt = ({
	gid,
	tipAt,
}: Pick<LiveClockGame, "gid" | "tipAt">) => tipAt + (gid % 4096) / 4096;

export const untimedFrom = (game: ClockGame & Pick<LiveClockGame, "tids">) => {
	const rest = {
		quarterLength: g.get("quarterLength"),
		elamMinutes: g.get("elamMinutes"),
	};
	return g.get(isAllStarGame(...game.tids) ? "elamASG" : "elam")
		? elamFrom(game, { ...rest, elamOvertime: false })
		: g.get("elamOvertime")
			? elamFrom(game, { ...rest, elamOvertime: true })
			: Infinity;
};

export const clockGameLabel = ({ tids }: Pick<LiveClockGame, "tids">) => {
	if (isAllStarGame(...tids)) {
		return "All-Star Game";
	}
	const teams = g.get("teamInfoCache");
	const [home, away] = tids.map((tid) => teams[tid]?.abbrev);
	return home && away ? `${away} @ ${home}` : "";
};

// Each as the header has it: this device's own team's first, and then as they
// tipped.
export const clockGamesShown = (
	games: readonly LiveClockGame[],
	now: number,
	watchingGid: number | undefined,
): MpLiveGame[] => {
	const mine = (game: LiveClockGame) =>
		game.tids.includes(g.get("userTid")) ? 0 : 1;
	return games
		.toSorted((a, b) => mine(a) - mine(b) || a.tipAt - b.tipAt || a.gid - b.gid)
		.map((game) => ({
			gid: game.gid,
			label: clockGameLabel(game),
			startedAt: clockStartedAt(game),
			...(isAllStarGame(...game.tids) ? {} : { tids: game.tids }),
			score: clockGameScore(game, now, untimedFrom(game)),
			paused: false,
			gameOver: false,
			watching: game.gid === watchingGid,
		}));
};

// THE PLAY-BY-PLAY OF EACH, for whoever watches: all a device needs besides
// the game's row, which it has. The device that simmed a game keeps it, and
// puts it up in the room till the game is over - tried again while it's live,
// whatever the connection is doing meanwhile.
export type ClockGamePlays = {
	playByPlay: any[];
	// The men as they were at tip-off (courtRatings.ts).
	frozenRatings?: FrozenRatings;
};

export type ClockGameTransport = {
	publishClockGame?(
		gid: number,
		serialized: string,
		until: number,
	): Promise<void>;
	fetchClockGame?(gid: number): Promise<string | undefined>;
	clearOldClockGames?(now: number): Promise<void>;
};

const SHARE_RETRY_MS = 15_000;

export const createClockGamePlays = ({
	transport,
	clearsOld = () => true,
	endsAt,
	now = roomNow,
	log,
}: {
	transport: () => ClockGameTransport | undefined;
	// (A league's own server does it itself.)
	clearsOld?: () => boolean;
	// When a game's live part is over; undefined: it is.
	endsAt: (gid: number) => number | undefined;
	now?: () => number;
	log?: (event: string, data: Record<string, unknown>) => void;
}) => {
	// Simmed here, packed.
	const own = new Map<number, string>();
	// The ones the room hasn't got yet.
	const toShare = new Set<number>();
	// Fetched from the room, packed: asked for as a game is staged ahead of
	// being watched (court3d/ahead.ts), and again as it's opened. (Each till
	// when its game is over: played again some other way, it's another.)
	const fetched = new Map<number, { packed: string; endsAt: number }>();
	// Being fetched: whoever else wants it waits for that.
	const fetching = new Map<number, Promise<string | undefined>>();
	let sharing = false;
	let retryAt = -Infinity;
	let clearing = false;

	const clearOld = async () => {
		const to = transport();
		if (clearing || !to?.clearOldClockGames || !clearsOld()) {
			return;
		}
		clearing = true;
		try {
			await to.clearOldClockGames(now());
		} catch {
			// Next time, here or on another device.
		} finally {
			clearing = false;
		}
	};

	const share = async () => {
		const to = transport();
		if (sharing || toShare.size === 0 || !to?.publishClockGame) {
			return;
		}
		sharing = true;
		try {
			for (const gid of toShare) {
				const until = endsAt(gid);
				const packed = own.get(gid);
				if (until !== undefined && packed !== undefined) {
					await to.publishClockGame(gid, packed, until);
				}
				toShare.delete(gid);
			}
			// (Any left up by a device that's gone.)
			void clearOld();
		} catch (error) {
			retryAt = now() + SHARE_RETRY_MS;
			log?.("clock:share-failed", { left: toShare.size, error: String(error) });
		} finally {
			sharing = false;
		}
	};

	return {
		// Simmed here just now.
		add: async (gid: number, plays: ClockGamePlays) => {
			own.set(gid, await compressSerialized(serializeChangeset(plays)));
			toShare.add(gid);
		},
		share,
		// Every so often: what's still to be put up, and what's over taken down.
		tick: () => {
			if (now() >= retryAt) {
				void share();
			}
			let over = false;
			for (const gid of own.keys()) {
				if (endsAt(gid) === undefined) {
					own.delete(gid);
					toShare.delete(gid);
					over = true;
				}
			}
			if (over) {
				void clearOld();
			}
			for (const gid of fetched.keys()) {
				if (endsAt(gid) === undefined) {
					fetched.delete(gid);
				}
			}
		},
		// Undefined: nobody has put it up (yet).
		get: async (gid: number): Promise<ClockGamePlays | undefined> => {
			const till = endsAt(gid);
			const had = fetched.get(gid);
			let packed =
				own.get(gid) ?? (had?.endsAt === till ? had?.packed : undefined);
			if (packed === undefined) {
				let coming = fetching.get(gid);
				if (!coming) {
					coming = Promise.resolve(transport()?.fetchClockGame?.(gid)).finally(
						() => {
							fetching.delete(gid);
						},
					);
					fetching.set(gid, coming);
				}
				packed = await coming;
				if (packed !== undefined && till !== undefined) {
					fetched.set(gid, { packed, endsAt: till });
				}
			}
			return packed === undefined
				? undefined
				: deserializeChangeset(await decompressSerialized(packed));
		},
	};
};
