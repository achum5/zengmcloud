import { idb } from "../db/index.ts";
import { g, helpers } from "../util/index.ts";
import { season as seasonCore } from "../core/index.ts";
import { getLiveGate, liveScheduleRow } from "../util/liveGameGate.ts";
import { makeAbbrevsUnique, setTeamInfo } from "../views/gameLog.ts";
import { getTopPlayers, getUpcoming } from "../views/schedule.ts";
import { collegeScheduleShown } from "../core/collegeLevel/proDays.ts";
import { isCollegeGid } from "../../common/college.ts";
import { isAllStarTid } from "../../common/specialGames.ts";
import { processPlayerStats } from "../../common/processPlayerStats.ts";
import { orderBy } from "../../common/utils.ts";
import type {
	LinkPreview,
	LinkPreviewGame,
	LinkPreviewPlayer,
	LinkPreviewTarget,
	LinkPreviewTeam,
} from "../../common/linkPreview.ts";
import type { Game } from "../../common/types.ts";

// WHAT A LINK'S QUICK LOOK SHOWS (see ui/util/linkPreview.ts), worked out
// from the same rows the pages it opens read: a game's box score, or before
// tip-off its schedule row as the schedule pages have it (getUpcoming).

const PLAYERS_PER_TEAM = 3;

// The game's best three on each side, by Game Score (basketball).
const gameLeaders = (players: any[]): LinkPreviewPlayer[] => {
	if (__SPORT !== "basketball") {
		return [];
	}
	return orderBy(
		players
			.filter((p) => p.min > 0)
			.map((p) => {
				const s = processPlayerStats(p, ["pts", "trb", "ast", "gmsc"]);
				return {
					player: {
						pid: p.pid,
						name: p.name,
						pos: p.pos,
						pts: s.pts,
						trb: s.trb,
						ast: s.ast,
					},
					gmsc: s.gmsc as number,
				};
			}),
		"gmsc",
		"desc",
	)
		.slice(0, PLAYERS_PER_TEAM)
		.map((row) => row.player);
};

const playedGame = async (game: Game): Promise<LinkPreviewGame> => {
	const allStars = isAllStarTid(game.teams[0].tid)
		? await idb.merged.allStars.get(game.season)
		: undefined;
	const teams = helpers.deepCopy(game.teams) as any[];
	for (const i of [0, 1] as const) {
		await setTeamInfo(teams[i], i, allStars, game);
	}
	makeAbbrevsUnique(teams as [any, any]);

	const overtime = helpers.overtimeText(game.overtimes, game.numPeriods);
	return {
		kind: "game",
		gid: game.gid,
		season: game.season,
		date: game.date,
		day: game.day,
		status: "final",
		overtime: overtime === "" ? undefined : overtime,
		numPeriods: game.numPeriods ?? 4,
		playoffs: game.playoffs,
		teams: teams.map((t): LinkPreviewTeam => ({
			tid: t.tid,
			abbrev: t.abbrev ?? "",
			region: t.region ?? "",
			name: t.name ?? "",
			imgURL: t.imgURL || undefined,
			imgURLSmall: t.imgURLSmall,
			won: t.won,
			lost: t.lost,
			tied: t.tied,
			otl: t.otl,
			playoffs: t.playoffs,
			rank: t.rank,
			pts: t.pts,
			ptsQtrs: t.ptsQtrs,
			players: gameLeaders(t.players),
		})) as [LinkPreviewTeam, LinkPreviewTeam],
		spread: game.spread,
	};
};

// Each side's three best by rating, with their averages, as the Daily
// Schedule's cards pick them (getTopPlayers).
const keyPlayers = async (
	tids: [number, number],
	day: number | undefined,
): Promise<[LinkPreviewPlayer[], LinkPreviewPlayer[]]> => {
	if (__SPORT !== "basketball" || tids.some((tid) => tid < 0)) {
		return [[], []];
	}
	const top = await getTopPlayers<any[]>(
		undefined,
		PLAYERS_PER_TEAM,
		day,
		tids,
	);
	if (top.type !== "byTid") {
		return [[], []];
	}
	const of = (tid: number) =>
		orderBy(top.playersByTid[tid] ?? [], (p: any) => p.ratings.ovr, "desc").map(
			(p: any): LinkPreviewPlayer => ({
				pid: p.pid,
				name: p.name,
				pos: p.ratings.pos,
				pts: p.stats.pts ?? 0,
				trb: p.stats.trb ?? 0,
				ast: p.stats.ast ?? 0,
				injury:
					p.injury.gamesRemaining > 0
						? {
								type: p.injury.type,
								// (Days on the calendar, as the roster's badge.)
								gamesRemaining:
									p.injury.daysRemaining ?? p.injury.gamesRemaining,
							}
						: undefined,
			}),
		);
	return [of(tids[0]), of(tids[1])];
};

// A team as a schedule row has it: its name and logo from the league's (a
// school's come with the row).
const branding = (t: {
	tid: number;
	branding?: {
		abbrev: string;
		region: string;
		name: string;
		imgURL?: string;
		imgURLSmall?: string;
	};
}) => {
	const info = t.branding ?? g.get("teamInfoCache")[t.tid];
	return {
		abbrev: info?.abbrev ?? "",
		region: info?.region ?? "",
		name: info?.name ?? "",
		imgURL: info?.imgURL || undefined,
		imgURLSmall: info?.imgURLSmall,
	};
};

const upcomingGame = async (
	row: {
		date?: string;
		day: number;
		gid: number;
		season: number;
		spread?: number;
		total?: number;
		national?: { network: string };
		teams: [any, any];
	},
	status: "live" | "upcoming",
): Promise<LinkPreviewGame> => {
	const players = await keyPlayers(
		[row.teams[0].tid, row.teams[1].tid],
		row.day,
	);
	return {
		kind: "game",
		gid: row.gid,
		season: row.season,
		date: row.date,
		day: row.day,
		status,
		numPeriods: g.get("numPeriods"),
		playoffs: !!row.teams[0].playoffs || undefined,
		teams: row.teams.map((t, i): LinkPreviewTeam => ({
			tid: t.tid,
			...branding(t),
			won: t.won,
			lost: t.lost,
			tied: t.tied,
			otl: t.otl,
			playoffs: t.playoffs,
			rank: t.rank,
			players: players[i]!,
		})) as [LinkPreviewTeam, LinkPreviewTeam],
		spread: row.spread,
		total: row.total,
		network: row.national?.network,
	};
};

const gamePreview = async (
	gid: number,
): Promise<LinkPreviewGame | undefined> => {
	// Being played live in the room: as it stood at tip-off, no score.
	const gate = await getLiveGate();
	if (gate.hidden.has(gid)) {
		const live = gate.games.get(gid);
		return live ? upcomingGame(liveScheduleRow(live), "live") : undefined;
	}

	const game = await idb.merged.games.get(gid);
	if (game) {
		return playedGame(game);
	}

	// Still to come: its row as the schedule pages show it.
	const schedule = isCollegeGid(gid)
		? await collegeScheduleShown()
		: await seasonCore.getSchedule();
	const row = schedule.find((game) => game.gid === gid);
	// (Not the All-Star Game or the trade deadline's row.)
	if (!row || row.homeTid < 0 || row.awayTid < 0) {
		return undefined;
	}
	const upcoming = (
		await getUpcoming({ tid: row.homeTid, day: row.day, withTotals: true })
	).find((game) => game.gid === gid);
	return upcoming ? upcomingGame(upcoming, "upcoming") : undefined;
};

export const linkPreview = async (
	target: LinkPreviewTarget,
): Promise<LinkPreview | undefined> => {
	try {
		if (target.kind === "game") {
			return await gamePreview(target.gid);
		}
	} catch (error) {
		// (A quick look is never worth an error: the link still opens.)
		console.error("Link preview failed", error);
	}
	return undefined;
};
