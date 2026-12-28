import { isSchoolTid } from "../../common/college.ts";
import { PLAYER } from "../../common/constants.ts";
import { env } from "../util/env.ts";
import { local, lock, sim } from "../util/index.ts";
import type Cache from "./Cache.ts";
import { foldRow, isFolded, kindOf, lastUsed } from "./foldedRows.ts";

// WHAT A PHONE'S CACHE KEEPS FOLDED (foldedRows.ts): the college level's
// players (thousands, looked at a school at a time) and the season's box
// scores (every loop over the games reads their dates and scores, hardly any
// their players). Pros are left open: every page and every trade idea reads
// them. A little at a time, while nothing else is going on.

const PLAYERS = kindOf([
	"stats",
	"ratings",
	"face",
	"contracts",
	"salaries",
	"injuries",
	"awards",
	"relatives",
	"statsTids",
]);
const GAMES = kindOf([
	"onFloor",
	"shifts",
	"stints",
	"scoring",
	"flow",
	"scorers",
	"shiftSecs",
]);
const BOX_SCORES = kindOf(["players"]);

// A row somebody has just been given or opened is left alone this long: they
// may hold a part of it and still be working on it.
const LEFT_ALONE_MS = 60_000;

const SLICE_MS = 6;
const BETWEEN_SLICES_MS = 40;

export const mayBeFolded = (store: "games" | "players", row: any) =>
	store === "games" || isSchoolTid(row.tid) || row.tid === PLAYER.COLLEGE;

const quiet = (cache: Cache) =>
	cache._status === "full" &&
	!cache._stopAutoFlush &&
	!sim.isActive() &&
	!lock.get("newPhase") &&
	!local.autoPlayUntil;

const isFree = (cache: Cache, store: "games" | "players", row: any) =>
	!cache._dirtyRecords[store].has(store === "games" ? row.gid : row.pid) &&
	Date.now() - lastUsed(row) >= LEFT_ALONE_MS;

const foldGame = (game: any) => {
	foldRow(game, GAMES);
	for (const t of game.teams ?? []) {
		foldRow(t, BOX_SCORES);
	}
};

// Rows just read from the database, given to nobody yet. A phone reads them
// some at a time (Cache.ts getData) and folds those before it reads more: the
// room the opened ones took is then used again by the next, where a whole
// league read at once and folded after leaves the memory full of holes.
export const foldLoaded = <T extends object>(
	store: "games" | "players",
	rows: T[],
): T[] => {
	if (env.mobile) {
		for (const row of rows) {
			if (!mayBeFolded(store, row)) {
				continue;
			}
			if (store === "games") {
				foldGame(row);
			} else {
				foldRow(row, PLAYERS);
			}
		}
	}
	return rows;
};

const folding = new WeakSet<Cache>();

export const foldAway = async (cache: Cache, now = env.mobile) => {
	if (!now || folding.has(cache) || !quiet(cache)) {
		return;
	}

	const todo: (() => void)[] = [];
	for (const p of Object.values<any>(cache._data.players)) {
		if (
			mayBeFolded("players", p) &&
			!isFolded(p) &&
			isFree(cache, "players", p)
		) {
			todo.push(() => {
				if (isFree(cache, "players", p)) {
					foldRow(p, PLAYERS);
				}
			});
		}
	}
	for (const game of Object.values<any>(cache._data.games)) {
		if (!isFree(cache, "games", game)) {
			continue;
		}
		for (const [row, kind] of [
			[game, GAMES],
			...(game.teams ?? []).map((t: object) => [t, BOX_SCORES]),
		] as const) {
			if (!isFolded(row) && Date.now() - lastUsed(row) >= LEFT_ALONE_MS) {
				todo.push(() => {
					if (isFree(cache, "games", game)) {
						foldRow(row, kind);
					}
				});
			}
		}
	}

	folding.add(cache);
	try {
		let i = 0;
		while (i < todo.length && quiet(cache)) {
			const end = performance.now() + SLICE_MS;
			while (i < todo.length && performance.now() < end) {
				todo[i]!();
				i += 1;
			}
			await new Promise((resolve) => setTimeout(resolve, BETWEEN_SLICES_MS));
		}
	} finally {
		folding.delete(cache);
	}
};
