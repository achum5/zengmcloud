import type { CourtSwitches, FrozenRatings } from "../../common/types.ts";
import { storyOf } from "../core/game/gameStories.ts";
import { idb } from "../db/index.ts";

// The ratings the 3D game plays each man by - how fast he is, how high he
// gets up, how he handles it, shoots it, defends (see CourtRatings in
// ui/views/LiveGame/court3d/director.ts): his, as of the game's season.
export const COURT_RATING_KEYS = [
	"ovr",
	"hgt",
	"stre",
	"spd",
	"jmp",
	"endu",
	"ins",
	"dnk",
	"ft",
	"fg",
	"tp",
	"oiq",
	"diq",
	"drb",
	"pss",
	"reb",
	// (Not a rating: how heavy he is, pounds.)
	"weight",
] as const;

// Football's (see field3d/ratings.ts): how fast he is, how strong, how hard
// to bring down, how sure his hands - by what he does.
export const FIELD_RATING_KEYS = [
	"ovr",
	"hgt",
	"stre",
	"spd",
	"endu",
	"elu",
	"bsc",
	"rtr",
	"hnd",
	"thv",
	"thp",
	"tha",
	"rbk",
	"pbk",
	"pcv",
	"tck",
	"prs",
	"rns",
	"kpw",
	"kac",
	"ppw",
	"pac",
] as const;

export const courtRatingsOf = (
	players: { pid: number; ratings: { season: number }[]; weight?: number }[],
	season: number,
	keys: readonly string[] = COURT_RATING_KEYS,
): Record<number, Record<string, number>> => {
	const out: Record<number, Record<string, number>> = {};
	for (const p of players) {
		// (A game from before his first season here: as he first was.)
		const r = p.ratings.findLast((x) => x.season <= season) ?? p.ratings[0];
		if (!r) {
			continue;
		}
		const row: Record<string, number> = {};
		for (const k of keys) {
			const v =
				k === "weight"
					? p.weight
					: (r as unknown as Record<string, unknown>)[k];
			if (typeof v === "number" && Number.isFinite(v)) {
				row[k] = v;
			}
		}
		out[p.pid] = row;
	}
	return out;
};

export const courtRatingsFor = async (
	pids: Iterable<number>,
	season: number,
	keys: readonly string[] = COURT_RATING_KEYS,
): Promise<Record<number, Record<string, number>>> => {
	const want = [...new Set(pids)].filter((pid) => pid >= 0);
	return want.length === 0
		? {}
		: courtRatingsOf(
				await idb.merged.players.getAll({ pids: want }),
				season,
				keys,
			);
};

// THE SAME MEN ON EVERY DEVICE, AND EVERY TIME. Read as above, a man's
// ratings are this device's copy of him as of now: lowered by an injury since,
// changed in Customize Player, a step behind on a league mate's device still
// syncing - each staging the game from other men. So each game keeps them as
// they stood at tip-off, with its replay and its recap plays, and the 3D game
// is staged from those wherever and whenever it is watched.
export const freezeRatings = (
	rated: Record<number, Record<string, number>>,
	keys: readonly string[] = COURT_RATING_KEYS,
): FrozenRatings => {
	const of: Record<number, number[]> = {};
	for (const [pid, row] of Object.entries(rated)) {
		of[Number(pid)] = keys.map((k) => row[k] ?? Number.NaN);
	}
	return { keys: [...keys], of };
};

export const thawRatings = (
	frozen: FrozenRatings,
): Record<number, Record<string, number>> => {
	const out: Record<number, Record<string, number>> = {};
	for (const [pid, values] of Object.entries(frozen.of)) {
		const row: Record<string, number> = {};
		frozen.keys.forEach((k, i) => {
			const v = values[i];
			if (typeof v === "number" && Number.isFinite(v)) {
				row[k] = v;
			}
		});
		out[Number(pid)] = row;
	}
	return out;
};

// This device's 3D switches, as its page last said (see the UI's
// court3d/switches.ts) - kept with each game it sims. (Not said: none kept,
// each device staging it its own way, as before.)
let switchesHere: CourtSwitches | undefined;
export const setCourtSwitches = (switches: CourtSwitches) => {
	switchesHere = {
		possession: switches.possession === true,
		step: switches.step !== false,
	};
};

// Every game's men at tip-off, read in one go (for a day's games, before any
// of their results - injuries, ratings lost - are written).
export const ratingsAtTipOff = async (
	games: { gid: number; pids: number[] }[],
	season: number,
	era = 1,
): Promise<Map<number, FrozenRatings>> => {
	const out = new Map<number, FrozenRatings>();
	if (games.length === 0) {
		return out;
	}
	const rated = await courtRatingsFor(
		games.flatMap((x) => x.pids),
		season,
	);
	for (const { gid, pids } of games) {
		const mine: Record<number, Record<string, number>> = {};
		for (const pid of pids) {
			if (rated[pid]) {
				mine[pid] = rated[pid];
			}
		}
		out.set(gid, {
			...freezeRatings(mine),
			...(switchesHere ? { switches: { ...switchesHere } } : {}),
			...(era === 1 ? {} : { era }),
		});
	}
	return out;
};

// The ones a game kept (its replay's, its recap plays' or its story's), if it
// kept any.
export const frozenRatingsOf = async (
	gid: number,
): Promise<FrozenRatings | undefined> => {
	try {
		const kept =
			(await idb.cache.liveGamePlayByPlay.get(gid))?.ratings ??
			(await idb.cache.recapReels.get(gid))?.ratings;
		if (kept) {
			return kept;
		}
		// (A replay not in memory: on disk.)
		const replay = await (idb.league as any).get("liveGamePlayByPlay", gid);
		return replay?.ratings ?? (await storyOf(gid))?.ratings;
	} catch {
		return undefined;
	}
};
