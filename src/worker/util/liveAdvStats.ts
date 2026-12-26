// THE ADVANCED STATS AS THEY STOOD BEFORE A GAME STILL BEING PLAYED LIVE.
//
// PER, win shares, VORP, BPM, the rating and percentage stats are worked out
// from the whole league's season totals after every day and written onto each
// player's season row (advStats.ts), so a game played in full at its tip-off
// is in every player's numbers by the end of its day - his own, and everyone
// else's through the league averages. liveGameShown.ts takes the hidden games
// back out of the totals; this works the advanced stats out again from those
// totals, the same way advStats does, so what a page shows is what they were
// before those games. Display only, never saved.

import { isCollegeGid, SCHOOL_TID_OFFSET } from "../../common/college.ts";
import type { Game, LiveShown, Player } from "../../common/types.ts";
import { last } from "../../common/utils.ts";
import { idb } from "../db/index.ts";
import { team } from "../core/index.ts";
import { statsRowIsCurrent } from "../core/player/statsRowIsCurrent.ts";
import { withCollegeRules } from "../core/collegeLevel/rules.ts";
import { ADV_TEAM_STATS, computeAdvStats } from "./advStats.basketball.ts";
import { PLAYER_STATS } from "./advStatsCommon.ts";
import g from "./g.ts";
import { seasonImpactStats } from "./seasonImpactStats.ts";
import helpers from "./helpers.ts";
import { processPlayerStats } from "./processPlayerStats.ts";

// Each player's advanced stats as shown and the team whose row they go on, by
// `${pid}:${college}:${playoffs}` (college: 1 for a school player's row).
export type ShownAdvStats = Map<
	string,
	{
		tid: number;
		values: Record<string, number>;
		// Those that are his whole season whoever he played for, on every row
		// of it (advStatsSave's seasonStats).
		seasonValues?: Record<string, number>;
	}
>;

export const advKey = (pid: number, college: boolean, playoffs: boolean) =>
	`${pid}:${college ? 1 : 0}:${playoffs ? 1 : 0}`;

type HiddenGame = Pick<Game, "gid" | "playoffs" | "teams">;

// The kinds of season the hidden games are in - pro or college, regular
// season or playoffs - with the games of each.
const kindsOf = (games: Iterable<HiddenGame>) => {
	const kinds = new Map<
		string,
		{ college: boolean; playoffs: boolean; games: HiddenGame[] }
	>();
	for (const game of games) {
		const college = isCollegeGid(game.gid);
		const playoffs = !!game.playoffs;
		const key = `${college}:${playoffs}`;
		const kind = kinds.get(key) ?? { college, playoffs, games: [] };
		kind.games.push(game);
		kinds.set(key, kind);
	}
	return [...kinds.values()];
};

// Whose player each one was at tip-off: a team's side of a game lists
// everybody on its roster then. A game may still be live when he's traded or
// let go (or somebody else comes in for him), which isn't part of how it
// stood going into it.
const rostersAtTipOff = (games: readonly HiddenGame[]) => {
	const tidByPid = new Map<number, number>();
	const tids = new Set<number>();
	for (const game of [...games].sort((a, b) => a.gid - b.gid)) {
		for (const t of game.teams) {
			tids.add(t.tid);
			for (const { pid } of (t.players ?? []) as { pid: number }[]) {
				if (!tidByPid.has(pid)) {
					tidByPid.set(pid, t.tid);
				}
			}
		}
	}
	return { tidByPid, tids };
};

// The row advStats writes a player's numbers to: a pro's newest, a school
// player's newest of the kind (advStatsCommon.getPlayers).
export const advRowIndex = (
	stats: readonly any[],
	tid: number,
	college: boolean,
	playoffs: boolean,
) => {
	if (college) {
		return stats.findLastIndex((row) => statsRowIsCurrent(row, tid, playoffs));
	}
	const i = stats.length - 1;
	return i >= 0 && statsRowIsCurrent(stats[i], tid, playoffs) ? i : -1;
};

// Basketball's (the other sports keep their stored numbers). Never throws:
// on any trouble the pages show the stored numbers.
export const shownAdvStats = async (
	base: LiveShown,
	games: Iterable<HiddenGame>,
): Promise<ShownAdvStats | undefined> => {
	if (__SPORT !== "basketball") {
		return;
	}
	try {
		const out: ShownAdvStats = new Map();
		const season = g.get("season");
		for (const { college, playoffs, games: hidden } of kindsOf(games)) {
			const atTipOff = rostersAtTipOff(hidden);
			// (Who advStatsCommon.getPlayers counts, and anybody let go since
			// one of the games.)
			const playersRaw = (await idb.cache.players.indexGetAll("playersByTid", [
				college ? SCHOOL_TID_OFFSET : 0,
				Infinity,
			])) as Player[];
			const pids = new Set(playersRaw.map((p) => p.pid));
			for (const pid of atTipOff.tidByPid.keys()) {
				const p = pids.has(pid) ? undefined : await idb.cache.players.get(pid);
				if (p) {
					playersRaw.push(p);
				}
			}
			const shownRaw: Player[] = [];
			const players: {
				pid: number;
				ratings: { pos: string };
				stats: Record<string, unknown>;
				tid: number;
			}[] = [];
			for (const raw of playersRaw) {
				const tid = atTipOff.tidByPid.get(raw.pid);
				if (tid === undefined && atTipOff.tids.has(raw.tid)) {
					// (Joined since the game.)
					continue;
				}
				const p = base.player(raw);
				const i = advRowIndex(p.stats, tid ?? p.tid, college, playoffs);
				const ps = i >= 0 ? p.stats[i] : undefined;
				if (!ps || ps.season !== season) {
					continue;
				}
				const stats = processPlayerStats(ps, PLAYER_STATS, "totals") as Record<
					string,
					unknown
				>;
				for (const key in stats) {
					const value = stats[key];
					if (value !== null && typeof value === "object") {
						stats[key] = helpers.deepCopy(value);
					}
				}
				shownRaw.push(p as Player);
				players.push({
					pid: p.pid,
					ratings: { pos: last(p.ratings).pos },
					stats,
					tid: tid ?? p.tid,
				});
			}
			if (players.length === 0) {
				continue;
			}
			const teams = await team.getFormattedAll({
				attrs: ["tid"],
				stats: ADV_TEAM_STATS,
				season,
				playoffs,
				regularSeason: !playoffs,
				statType: "totals",
				addDummySeason: true,
				active: true,
				college,
				liveShown: base,
			});
			const updated = college
				? withCollegeRules(() => computeAdvStats(players, teams as any))
				: computeAdvStats(players, teams as any);
			if (!updated) {
				continue;
			}
			const hiddenGids = new Set(hidden.map((game) => game.gid));
			const impact = college
				? undefined
				: seasonImpactStats({
						players: shownRaw,
						games: (await idb.cache.games.getAll()).filter(
							(game) => !hiddenGids.has(game.gid),
						),
						playoffs,
					});
			const keys = Object.keys(updated);
			for (const [i, { pid, tid }] of players.entries()) {
				// (After a night only the schools' players who played it have
				// theirs written: collegeLevel/sim.ts.)
				if (college && !atTipOff.tidByPid.has(pid)) {
					continue;
				}
				const values: Record<string, number> = {};
				for (const key of keys) {
					const value = (updated as Record<string, any>)[key][i];
					if (!Number.isNaN(value)) {
						values[key] = value;
					}
				}
				out.set(advKey(pid, college, playoffs), {
					tid,
					values,
					seasonValues: impact?.get(pid),
				});
			}
		}
		return out;
	} catch (error) {
		console.error("Live game advanced stats failed", error);
		return;
	}
};

// A player with the advanced stats shown put on his rows (copies).
export const withShownAdvStats = <P extends Pick<Player<any>, "pid" | "stats">>(
	p: P,
	adv: ShownAdvStats,
): P => {
	let stats: any[] | undefined;
	for (const college of [false, true]) {
		for (const playoffs of [false, true]) {
			const shown = adv.get(advKey(p.pid, college, playoffs));
			if (!shown) {
				continue;
			}
			const i = advRowIndex(stats ?? p.stats, shown.tid, college, playoffs);
			if (i < 0) {
				continue;
			}
			stats ??= [...p.stats];
			stats[i] = { ...stats[i], ...shown.values };
			if (shown.seasonValues) {
				const { season } = stats[i];
				stats = stats.map((row) =>
					row.season === season && row.playoffs === playoffs
						? { ...row, ...shown.seasonValues }
						: row,
				);
			}
		}
	}
	return stats ? { ...p, stats } : p;
};
