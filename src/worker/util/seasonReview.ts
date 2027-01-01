import { PHASE, PLAYER } from "../../common/constants.ts";
import type {
	Game,
	Player,
	PlayerFeat,
	TeamSeason,
} from "../../common/types.ts";
import {
	atLevel,
	isCollegeEvent,
	isCollegeGid,
	isSchoolTid,
} from "../../common/college.ts";
import {
	clinchPlays,
	rankYearPlays,
	type YearCandidate,
} from "../../common/yearPlays.ts";
import { idb } from "../db/index.ts";
import { player } from "../core/index.ts";
import { g, helpers } from "./index.ts";
import {
	GamesPlayedCache,
	getCategoriesAndStats,
	iterateAllPlayersWithStats,
	getCategoryRequirementFactors,
	playerMeetsCategoryRequirements,
} from "../views/leaders.ts";
import { roundLabel } from "../views/playoffSeries.ts";
import { hubPlayOf, type HubPlay } from "../views/dailyScheduleHub.ts";

// THE SEASON IN REVIEW: a finished season told a slide at a time - the
// champions and their run, the awards and how the voting went, the races,
// the playoffs, the leaders, the best games, the streaks, the rookies and
// breakouts, the moves, the injuries, the plays of the year in 3D, the
// user's own season and the players who retired. Everything on it is the
// league's own record.

export type ReviewTeam = {
	tid: number;
	abbrev: string;
	region: string;
	name: string;
	imgURL: string | undefined;
	colors: [string, string, string];
	won: number;
	lost: number;
	tied: number;
	otl: number;
};

export type ReviewStat = { label: string; value: string };

export type ReviewPlayer = {
	pid: number;
	name: string;
	tid: number;
	abbrev: string;
	// The team's colors that season, for the slide behind him.
	colors: [string, string, string] | undefined;
	stats: ReviewStat[];
};

// A playoff series from one team's side.
export type ReviewSeries = {
	round: string;
	opp: ReviewTeam;
	won: number;
	lost: number;
	seed?: number;
	oppSeed?: number;
};

// A player named in passing: no line of his own.
export type ReviewName = { pid: number; name: string; abbrev: string };

// A play kept for the year (common/yearPlays.ts), as a game page shows one.
export type ReviewPlay = HubPlay & {
	colors: [string, string, string] | undefined;
	// Home, away.
	abbrevs: [string, string];
	playoffs: boolean;
};

export type SeasonReview = {
	season: number;
	champion?: ReviewTeam & {
		seed?: number;
		// The finals, from the champion's side.
		finals?: { opp: ReviewTeam; won: number; lost: number };
		// Every round of the run, first to last.
		path: ReviewSeries[];
		// The best of the game that won it, if its plays are kept.
		clinch: ReviewPlay[];
	};
	awards: {
		name: string;
		// The MVP and the playoffs' own MVP get a slide each.
		big: boolean;
		note: string;
		player: ReviewPlayer;
		// Who finished behind him in the voting, in order.
		ballot: ReviewName[];
	}[];
	// The best and worst records, and who went up and down the most since
	// last season (by winning percentage).
	standings: {
		best: ReviewTeam[];
		worst?: ReviewTeam;
		risers: { team: ReviewTeam; before: ReviewTeam }[];
		fallers: { team: ReviewTeam; before: ReviewTeam }[];
	};
	playoffs?: {
		series: number;
		sweeps: number;
		// Series that went the distance.
		deciders: number;
		// Series won by the team with the worse regular season, the biggest
		// gap first.
		upsets: {
			round: string;
			winner: ReviewTeam;
			loser: ReviewTeam;
			won: number;
			lost: number;
		}[];
	};
	leaders: { label: string; value: string; player: ReviewPlayer }[];
	// The best single games of the year (the league's feats).
	bestGames: (ReviewPlayer & {
		line: ReviewStat[];
		opp: string;
		result: string;
		playoffs: boolean;
	})[];
	// From the season's box scores, if they are still kept.
	streaks: {
		won?: { team: ReviewTeam; n: number };
		lost?: { team: ReviewTeam; n: number };
		blowout?: { winner: ReviewTeam; loser: ReviewTeam; score: string };
		shootout?: { home: ReviewTeam; away: ReviewTeam; score: string };
	};
	// The best rookies, and where they were picked.
	rookies: (ReviewPlayer & { pick: string; ws: number })[];
	// The biggest jumps in scoring from last season.
	breakouts: (ReviewPlayer & { before: number; after: number })[];
	// The trades and signings that built the season: last offseason's and
	// this season's, the biggest first.
	trades: {
		teams: { team: ReviewTeam; got: string[] }[];
		pid?: number;
	}[];
	signings: (ReviewPlayer & { amount: number; exp: number })[];
	injuries: (ReviewPlayer & { type: string; games: number })[];
	// The plays of the year, biggest first.
	plays: ReviewPlay[];
	user?: ReviewTeam & {
		result: string;
		seed?: number;
		before?: ReviewTeam;
		streak?: number;
		best?: ReviewPlayer & { ws: number };
	};
	retired: (ReviewPlayer & { from: number; to: number; ws: number })[];
	hallOfFame: ReviewName[];
};

const ws = (rows: Player["stats"], tid?: number) =>
	rows.reduce(
		(sum, row) =>
			!row.playoffs && (tid === undefined || row.tid === tid)
				? sum + (row.ows ?? 0) + (row.dws ?? 0)
				: sum,
		0,
	);

const winPct = (t: ReviewTeam) => {
	const gp = t.won + t.lost + t.tied + t.otl;
	return gp > 0 ? (t.won + 0.5 * t.tied) / gp : 0;
};

// The trades and signings that made the season: last offseason's (the
// season before's events, in its offseason phases) and this season's own.
const isOffseasonPhase = (phase: number | undefined) =>
	phase !== undefined && phase >= PHASE.DRAFT_LOTTERY;
const seasonMoves = async (season: number) => {
	const before = await idb.merged.events.getAll({ season: season - 1 });
	const during = await idb.merged.events.getAll({ season });
	return [
		...before.filter((event) => isOffseasonPhase((event as any).phase)),
		...during.filter(
			(event) =>
				(event as any).phase !== undefined &&
				!isOffseasonPhase((event as any).phase),
		),
	].filter((event) => !isCollegeEvent(event));
};

// How big a single game was (as the box score picks its best player).
const gameScoreOf = (stats: Record<string, number | undefined>) => {
	const n = (key: string) => stats[key] ?? 0;
	return helpers.gameScore({
		pts: n("pts"),
		fg: n("fg"),
		fga: n("fga"),
		fta: n("fta"),
		ft: n("ft"),
		orb: n("orb"),
		drb: n("drb"),
		stl: n("stl"),
		ast: n("ast"),
		blk: n("blk"),
		pf: n("pf"),
		tov: n("tov"),
	});
};

const NUM_BEST_GAMES = 4;
const NUM_ROOKIES = 3;
const NUM_BREAKOUTS = 3;
const NUM_TRADES = 2;
const NUM_SIGNINGS = 3;
const NUM_INJURIES = 3;
const NUM_UPSETS = 2;
const NUM_BALLOT = 4;
// (Enough of a season, each side of a jump, for it to be one.)
const BREAKOUT_GP = 20;
// (And enough games out for an injury to have changed a season.)
const INJURY_GAMES = 20;

export const getSeasonReview = async (
	season: number,
): Promise<SeasonReview | undefined> => {
	if (__SPORT !== "basketball") {
		return;
	}
	const awards = await idb.merged.awards.get(season);
	if (!awards) {
		return;
	}

	const teamInfoCache = g.get("teamInfoCache");
	const teamOf = (rows: TeamSeason[], tid: number): ReviewTeam | undefined => {
		const ts = rows.find((row) => row.tid === tid);
		if (!ts) {
			return;
		}
		return {
			tid,
			abbrev: ts.abbrev ?? teamInfoCache[tid]?.abbrev ?? "",
			region: ts.region ?? teamInfoCache[tid]?.region ?? "",
			name: ts.name ?? teamInfoCache[tid]?.name ?? "",
			imgURL: ts.imgURL ?? teamInfoCache[tid]?.imgURL,
			colors: ts.colors,
			won: ts.won,
			lost: ts.lost,
			tied: ts.tied,
			otl: ts.otl,
		};
	};
	const teamSeasons = (await idb.merged.teamSeasons.getAll({ season })).filter(
		(ts) => !isSchoolTid(ts.tid),
	);
	const lastSeasons = (
		await idb.merged.teamSeasons.getAll({ season: season - 1 })
	).filter((ts) => !isSchoolTid(ts.tid));
	const reviewTeam = (tid: number) => teamOf(teamSeasons, tid);
	const abbrevOf = (tid: number) => reviewTeam(tid)?.abbrev ?? "";

	const numGamesPlayoffSeries = g.get("numGamesPlayoffSeries", season);
	const numRounds = numGamesPlayoffSeries.length;
	const playoffSeries = await idb.merged.playoffSeries.get(season);
	const labelOf = async (
		round: number,
		matchup: { home: { cid: number }; away?: { cid: number } },
	) =>
		roundLabel(
			season,
			round,
			numRounds,
			matchup.away && matchup.home.cid === matchup.away.cid
				? matchup.home.cid
				: undefined,
		);
	// A team's series in a round: its side, the other's.
	const seriesOf = (round: number, tid: number) => {
		const matchup = playoffSeries?.series[round]?.find(
			(m) => m.home.tid === tid || m.away?.tid === tid,
		);
		if (!matchup?.away) {
			return;
		}
		const mine = matchup.home.tid === tid ? matchup.home : matchup.away;
		const theirs = mine === matchup.home ? matchup.away : matchup.home;
		return { matchup, mine, theirs };
	};

	// The champions, their run, and who they beat for it.
	let champion: SeasonReview["champion"];
	const champTs = teamSeasons.find((ts) => ts.playoffRoundsWon === numRounds);
	if (champTs) {
		const team = reviewTeam(champTs.tid)!;
		const path: ReviewSeries[] = [];
		for (let round = 0; round < numRounds; round++) {
			const series = seriesOf(round, team.tid);
			const opp = series ? reviewTeam(series.theirs.tid) : undefined;
			if (!series || !opp) {
				continue;
			}
			path.push({
				round: await labelOf(round, series.matchup),
				opp,
				won: series.mine.won,
				lost: series.theirs.won,
				seed: series.mine.seed,
				oppSeed: series.theirs.seed,
			});
		}
		const finals = path.at(-1);
		champion = {
			...team,
			seed: path[0]?.seed,
			finals: finals
				? { opp: finals.opp, won: finals.won, lost: finals.lost }
				: undefined,
			path,
			clinch: [],
		};
	}

	// How the playoffs went: sweeps, series that went the distance, and the
	// upsets, by the regular season.
	let playoffs: SeasonReview["playoffs"];
	if (playoffSeries) {
		let series = 0;
		let sweeps = 0;
		let deciders = 0;
		const upsets: (NonNullable<SeasonReview["playoffs"]>["upsets"][number] & {
			gap: number;
		})[] = [];
		for (const [round, matchups] of playoffSeries.series.entries()) {
			const numGames = numGamesPlayoffSeries[round] ?? 1;
			const need = Math.ceil(numGames / 2);
			for (const matchup of matchups) {
				if (!matchup.away) {
					continue;
				}
				const [winner, loser] =
					matchup.home.won >= need
						? [matchup.home, matchup.away]
						: matchup.away.won >= need
							? [matchup.away, matchup.home]
							: [];
				if (!winner || !loser) {
					continue;
				}
				series += 1;
				if (numGames > 1 && loser.won === 0) {
					sweeps += 1;
				}
				if (numGames > 1 && winner.won + loser.won === numGames) {
					deciders += 1;
				}
				const w = reviewTeam(winner.tid);
				const l = reviewTeam(loser.tid);
				if (w && l && winPct(w) < winPct(l)) {
					upsets.push({
						round: await labelOf(round, matchup),
						winner: w,
						loser: l,
						won: winner.won,
						lost: loser.won,
						gap: winPct(l) - winPct(w),
					});
				}
			}
		}
		if (series > 0) {
			playoffs = {
				series,
				sweeps,
				deciders,
				upsets: upsets
					.sort((a, b) => b.gap - a.gap)
					.slice(0, NUM_UPSETS)
					.map(({ gap: _gap, ...upset }) => upset),
			};
		}
	}

	// The races: the best and worst records, and the biggest moves since last
	// season.
	const byPct = teamSeasons
		.map((ts) => reviewTeam(ts.tid)!)
		.filter((t) => t.won + t.lost + t.tied + t.otl > 0)
		.sort((a, b) => winPct(b) - winPct(a) || b.won - a.won);
	const moves = byPct.flatMap((team) => {
		const before = teamOf(lastSeasons, team.tid);
		return before && before.won + before.lost + before.tied + before.otl > 0
			? [{ team, before, by: winPct(team) - winPct(before) }]
			: [];
	});
	const standings: SeasonReview["standings"] = {
		best: byPct.slice(0, 3),
		worst: byPct.length > 3 ? byPct.at(-1) : undefined,
		risers: moves
			.filter((m) => m.by > 0)
			.sort((a, b) => b.by - a.by)
			.slice(0, 2)
			.map(({ team, before }) => ({ team, before })),
		fallers: moves
			.filter((m) => m.by < 0)
			.sort((a, b) => a.by - b.by)
			.slice(0, 2)
			.map(({ team, before }) => ({ team, before })),
	};

	const line = async (
		pid: number,
		tid: number,
		seasonType: "regularSeason" | "playoffs",
	): Promise<ReviewPlayer | undefined> => {
		const p = await idb.merged.players.get(pid);
		if (!p) {
			return;
		}
		const p2 = await player.format(p, {
			attrs: ["name"],
			stats: ["gp", "pts", "trb", "ast"],
			season,
			seasonType,
			mergeStats: "totOnly",
			showNoStats: true,
		});
		if (!p2) {
			return;
		}
		const one = (value: number | undefined) =>
			value === undefined ? "-" : value.toFixed(1);
		return {
			pid,
			name: p2.name,
			tid,
			abbrev: abbrevOf(tid),
			colors: reviewTeam(tid)?.colors,
			stats: [
				{ label: "PTS", value: one(p2.stats.pts) },
				{ label: "REB", value: one(p2.stats.trb) },
				{ label: "AST", value: one(p2.stats.ast) },
			],
		};
	};
	const nameOf = async (pid: number): Promise<ReviewName | undefined> => {
		const p = await idb.merged.players.get(pid);
		if (!p) {
			return;
		}
		const row = p.stats.findLast(
			(row) => row.season === season && !isSchoolTid(row.tid),
		);
		return {
			pid,
			name: `${p.firstName} ${p.lastName}`.trim(),
			abbrev: row ? abbrevOf(row.tid) : "",
		};
	};

	// The individual awards, in the league's own order, each with the ballot
	// behind its winner. Of the series awards, only the finals: its MVP gets a
	// slide, with his line from the series.
	const awardRows: SeasonReview["awards"] = [];
	for (const award of awards.awards) {
		const series = typeof award.statRange === "number";
		if (
			award.numTeams !== undefined ||
			(award.group !== undefined && !series) ||
			(series && award.statRange !== -1)
		) {
			continue;
		}
		const winner = award.winner[0];
		if (!winner || winner.pid === undefined) {
			continue;
		}
		const playoffsAward = award.statRange !== undefined;
		const p = await line(
			winner.pid,
			winner.tid,
			playoffsAward ? "playoffs" : "regularSeason",
		);
		if (!p) {
			continue;
		}
		const overrides = series ? winner.statOverrides : undefined;
		if (overrides) {
			p.stats = (["pts", "trb", "ast"] as const).map((stat, i) => ({
				label: p.stats[i]!.label,
				value:
					typeof overrides[stat] === "number"
						? overrides[stat].toFixed(1)
						: p.stats[i]!.value,
			}));
		}
		const ballot: ReviewName[] = [];
		for (const other of award.winner.slice(1, 1 + NUM_BALLOT)) {
			if (other?.pid === undefined) {
				continue;
			}
			const name = await nameOf(other.pid);
			if (name) {
				ballot.push(
					other.tid === undefined
						? name
						: { ...name, abbrev: abbrevOf(other.tid) || name.abbrev },
				);
			}
		}
		awardRows.push({
			name: award.name,
			big: playoffsAward || award.shortName === "MVP",
			note: series
				? "Per game in the finals"
				: playoffsAward
					? "Per game in the playoffs"
					: "Per game",
			player: p,
			ballot,
		});
	}

	// The league leaders, by the same requirements as the Leaders page.
	const { categories } = getCategoriesAndStats();
	const wanted = [
		{ stat: "pts", label: "Points" },
		{ stat: "trb", label: "Rebounds" },
		{ stat: "ast", label: "Assists" },
		{ stat: "stl", label: "Steals" },
		{ stat: "blk", label: "Blocks" },
		{ stat: "tp", label: "Threes" },
	] as const;
	const cats = wanted.flatMap((w) => {
		const cat = categories.find((c) => c.stat === w.stat);
		return cat ? [{ ...w, cat }] : [];
	});
	const gamesPlayedCache = new GamesPlayedCache();
	const requirementFactors = getCategoryRequirementFactors();
	await gamesPlayedCache.loadSeasons([season], false);
	const formatOptions = {
		attrs: ["pid", "name"],
		// (Covers the requirements too: games and the stat's own total.)
		stats: [
			"abbrev",
			"tid",
			"gp",
			"min",
			"pts",
			"trb",
			"ast",
			"stl",
			"blk",
			"tp",
		],
		season,
		seasonType: "regularSeason",
		mergeStats: "totOnly",
		statType: "perGame",
	} as const;
	const abbrevs = await player.loadAbbrevs(formatOptions);
	const format = player.createFormatter(formatOptions, abbrevs);

	const best = cats.map(() => ({ value: -Infinity, pid: -1, tid: -1 }));
	const userTid = g.get("userTid");
	const userBest = { ws: -Infinity, pid: -1 };
	const rookies: { pid: number; tid: number; ws: number; pick: string }[] = [];
	const breakouts: {
		pid: number;
		tid: number;
		before: number;
		after: number;
	}[] = [];
	const hurt: {
		pid: number;
		tid: number;
		type: string;
		games: number;
		weight: number;
	}[] = [];
	await iterateAllPlayersWithStats(season, (pRaw) => {
		const rows = pRaw.stats.filter(
			(row) => row.season === season && !row.playoffs,
		);
		const teamWS = ws(rows, userTid);
		if (rows.some((row) => row.tid === userTid) && teamWS > userBest.ws) {
			userBest.ws = teamWS;
			userBest.pid = pRaw.pid;
		}

		// His season beside the one before, and his first, and what he
		// missed of it.
		const tid = rows.at(-1)?.tid;
		const sum = (list: typeof rows, key: "gp" | "pts") =>
			list.reduce((total, row) => total + (row[key] ?? 0), 0);
		const gp = sum(rows, "gp");
		if (tid !== undefined && gp > 0) {
			const firstSeason = !pRaw.stats.some(
				(row) => !row.playoffs && row.season < season,
			);
			if (firstSeason) {
				rookies.push({
					pid: pRaw.pid,
					tid,
					ws: ws(rows),
					pick:
						pRaw.draft.round > 0 && pRaw.draft.year === season - 1
							? helpers.draftSlot(pRaw.draft.round, pRaw.draft.pick)
							: pRaw.draft.round > 0
								? `${pRaw.draft.year} ${helpers.draftSlot(pRaw.draft.round, pRaw.draft.pick)}`
								: "Undrafted",
				});
			}
			const last = pRaw.stats.filter(
				(row) => row.season === season - 1 && !row.playoffs,
			);
			const gpBefore = sum(last, "gp");
			if (gp >= BREAKOUT_GP && gpBefore >= BREAKOUT_GP) {
				const after = sum(rows, "pts") / gp;
				const before = sum(last, "pts") / gpBefore;
				if (after > before) {
					breakouts.push({ pid: pRaw.pid, tid, before, after });
				}
			}
		}
		const injury = (pRaw.injuries ?? [])
			.filter((row) => row.season === season)
			.sort((a, b) => b.games - a.games)[0];
		if (injury && injury.games >= INJURY_GAMES && tid !== undefined) {
			const ovr =
				pRaw.ratings.findLast((row) => row.season === season)?.ovr ?? 0;
			hurt.push({
				pid: pRaw.pid,
				tid,
				type: injury.type,
				games: injury.games,
				weight: injury.games * Math.max(0, ovr - 40),
			});
		}

		const p = format(pRaw);
		if (!p) {
			return;
		}
		const stats = p.stats as Record<string, any> | undefined;
		if (!stats) {
			return;
		}
		for (const [i, { cat, stat }] of cats.entries()) {
			const value = stats[stat];
			if (typeof value !== "number" || value <= best[i]!.value) {
				continue;
			}
			if (
				playerMeetsCategoryRequirements({
					career: false,
					cat,
					gamesPlayedCache,
					p,
					playerStats: stats,
					requirementFactors,
					seasonType: "regularSeason",
					season,
					statType: "perGame",
				})
			) {
				best[i] = { value, pid: pRaw.pid, tid: stats.tid };
			}
		}
	});

	const leaders: SeasonReview["leaders"] = [];
	for (const [i, { label }] of cats.entries()) {
		const b = best[i]!;
		if (b.pid < 0) {
			continue;
		}
		const p = await line(b.pid, b.tid, "regularSeason");
		if (p) {
			leaders.push({ label, value: b.value.toFixed(1), player: p });
		}
	}

	const reviewRookies: SeasonReview["rookies"] = [];
	for (const r of rookies.sort((a, b) => b.ws - a.ws).slice(0, NUM_ROOKIES)) {
		const p = await line(r.pid, r.tid, "regularSeason");
		if (p) {
			reviewRookies.push({ ...p, pick: r.pick, ws: r.ws });
		}
	}
	const reviewBreakouts: SeasonReview["breakouts"] = [];
	for (const b of breakouts
		.sort((a, b) => b.after - b.before - (a.after - a.before))
		.slice(0, NUM_BREAKOUTS)) {
		const p = await line(b.pid, b.tid, "regularSeason");
		if (p) {
			reviewBreakouts.push({ ...p, before: b.before, after: b.after });
		}
	}
	const injuries: SeasonReview["injuries"] = [];
	for (const h of hurt
		.filter((h) => h.weight > 0)
		.sort((a, b) => b.weight - a.weight)
		.slice(0, NUM_INJURIES)) {
		const p = await line(h.pid, h.tid, "regularSeason");
		if (p) {
			injuries.push({ ...p, type: h.type, games: h.games });
		}
	}

	// The best single games: the season's feats, by game score.
	const feats = await idb.merged.playerFeats.getAll(undefined, {
		filter: (feat: PlayerFeat) =>
			feat.season === season && feat.tid >= 0 && !isSchoolTid(feat.tid),
	});
	const bestGames: SeasonReview["bestGames"] = feats
		.map((feat) => ({ feat, score: gameScoreOf(feat.stats ?? {}) }))
		.sort((a, b) => b.score - a.score)
		.slice(0, NUM_BEST_GAMES)
		.map(({ feat }) => {
			const st = feat.stats ?? {};
			const statLine: ReviewStat[] = [
				{ label: "PTS", value: String(st.pts ?? 0) },
				{
					label: "REB",
					value: String(st.trb ?? (st.orb ?? 0) + (st.drb ?? 0)),
				},
				{ label: "AST", value: String(st.ast ?? 0) },
			];
			for (const [key, label] of [
				["stl", "STL"],
				["blk", "BLK"],
			] as const) {
				if ((st[key] ?? 0) >= 5) {
					statLine.push({ label, value: String(st[key]) });
				}
			}
			return {
				pid: feat.pid,
				name: feat.name,
				tid: feat.tid,
				abbrev: abbrevOf(feat.tid),
				colors: reviewTeam(feat.tid)?.colors,
				stats: [],
				line: statLine,
				opp: abbrevOf(feat.oppTid),
				result: `${feat.result} ${feat.score}${feat.overtimes > 0 ? (feat.overtimes > 1 ? ` ${feat.overtimes}OT` : " OT") : ""}`,
				playoffs: feat.playoffs,
			};
		});

	// Streaks and the season's biggest nights, from its box scores (if kept).
	const games = (await idb.merged.games.getAll({ season })).filter(
		(game) =>
			!game.playoffs &&
			game.teams.length === 2 &&
			game.teams.every((t) => t.tid >= 0 && !isSchoolTid(t.tid)),
	);
	games.sort((a, b) => (a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid);
	const runs = new Map<
		number,
		{ w: number; l: number; maxW: number; maxL: number }
	>();
	let blowout: { game: Game; margin: number } | undefined;
	let shootout: { game: Game; total: number } | undefined;
	for (const game of games) {
		const [t0, t1] = game.teams;
		const margin = Math.abs(t0.pts - t1.pts);
		const total = t0.pts + t1.pts;
		if (!blowout || margin > blowout.margin) {
			blowout = { game, margin };
		}
		if (!shootout || total > shootout.total) {
			shootout = { game, total };
		}
		for (const [me, them] of [
			[t0, t1],
			[t1, t0],
		] as const) {
			const run = runs.get(me.tid) ?? { w: 0, l: 0, maxW: 0, maxL: 0 };
			if (me.pts > them.pts) {
				run.w += 1;
				run.l = 0;
			} else if (me.pts < them.pts) {
				run.l += 1;
				run.w = 0;
			} else {
				run.w = 0;
				run.l = 0;
			}
			run.maxW = Math.max(run.maxW, run.w);
			run.maxL = Math.max(run.maxL, run.l);
			runs.set(me.tid, run);
		}
	}
	const streaks: SeasonReview["streaks"] = {};
	const longest = (key: "maxW" | "maxL") => {
		let top: { tid: number; n: number } | undefined;
		for (const [tid, run] of runs) {
			if (!top || run[key] > top.n) {
				top = { tid, n: run[key] };
			}
		}
		const team = top ? reviewTeam(top.tid) : undefined;
		return top && team && top.n >= 2 ? { team, n: top.n } : undefined;
	};
	streaks.won = longest("maxW");
	streaks.lost = longest("maxL");
	const scoreOf = (game: Game) => {
		const [w, l] =
			game.teams[0].pts >= game.teams[1].pts
				? [game.teams[0], game.teams[1]]
				: [game.teams[1], game.teams[0]];
		return {
			w,
			l,
			score: `${w.pts}-${l.pts}${game.overtimes > 0 ? (game.overtimes > 1 ? ` ${game.overtimes}OT` : " OT") : ""}`,
		};
	};
	if (blowout) {
		const { w, l, score } = scoreOf(blowout.game);
		const winner = reviewTeam(w.tid);
		const loser = reviewTeam(l.tid);
		if (winner && loser) {
			streaks.blowout = { winner, loser, score };
		}
	}
	if (shootout) {
		const { score } = scoreOf(shootout.game);
		const home = reviewTeam(shootout.game.teams[0].tid);
		const away = reviewTeam(shootout.game.teams[1].tid);
		if (home && away) {
			streaks.shootout = { home, away, score };
		}
	}

	// The moves: the biggest trades (by the best player in them, as the news
	// weighs them) and the richest signings.
	const events = await seasonMoves(season);
	const trades: SeasonReview["trades"] = [];
	for (const event of events
		.filter((event) => event.type === "trade" && (event.score ?? 0) >= 5)
		.sort((a, b) => (b.score ?? 0) - (a.score ?? 0))
		.slice(0, NUM_TRADES)) {
		if (event.type !== "trade" || !event.teams) {
			continue;
		}
		const sides: SeasonReview["trades"][number]["teams"] = [];
		for (const [k, side] of event.teams.entries()) {
			const team = reviewTeam(event.tids[k]!);
			if (!team) {
				continue;
			}
			sides.push({
				team,
				got: side.assets.map((asset) =>
					"pid" in asset
						? asset.name
						: `${asset.season} ${helpers.ordinal(asset.round)} round pick`,
				),
			});
		}
		if (sides.length === event.teams.length) {
			trades.push({ teams: sides, pid: event.pids[0] });
		}
	}
	const signings: SeasonReview["signings"] = [];
	for (const event of events
		.filter((event) => event.type === "freeAgent" && event.contract)
		.sort(
			(a, b) =>
				((b as any).contract?.amount ?? 0) - ((a as any).contract?.amount ?? 0),
		)
		.slice(0, NUM_SIGNINGS)) {
		if (event.type !== "freeAgent" || !event.contract) {
			continue;
		}
		const p = await line(event.pids[0], event.tids[0], "regularSeason");
		if (p) {
			signings.push({
				...p,
				amount: event.contract.amount,
				exp: event.contract.exp,
			});
		}
	}

	// The plays of the year (common/yearPlays.ts), and the title clincher's.
	const plays: ReviewPlay[] = [];
	const reelRows = (await idb.cache.recapReels.getAll()).filter(
		(row) => row.season === season && !isCollegeGid(row.gid),
	);
	if (reelRows.length > 0) {
		const reelGames = new Map(
			(
				await idb.merged.games.getAll({ gids: reelRows.map((row) => row.gid) })
			).map((game) => [game.gid, game]),
		);
		const rowOf = new Map(reelRows.map((row) => [row.gid, row]));
		const candidates: YearCandidate[] = reelRows.flatMap((row) => {
			const game = reelGames.get(row.gid);
			return game
				? row.reel.plays.map((play) => ({
						gid: row.gid,
						play,
						playoffs: !!game.playoffs,
					}))
				: [];
		});
		const toPlay = (c: YearCandidate): ReviewPlay => {
			const play = hubPlayOf(
				reelGames.get(c.gid) as any,
				rowOf.get(c.gid)!.reel.events,
				c.play,
			);
			return {
				...play,
				...(rowOf.get(c.gid)!.year ? { year: true as const } : {}),
				colors: reviewTeam(play.tid)?.colors,
				abbrevs: [abbrevOf(play.home.tid), abbrevOf(play.away.tid)],
				playoffs: c.playoffs,
			};
		};
		const playoffGids = [...reelGames.values()]
			.filter((game) => game.playoffs)
			.map((game) => game.gid);
		const clinchGid =
			champion && playoffGids.length > 0 ? Math.max(...playoffGids) : undefined;
		// (The biggest of them first.)
		const clinch = clinchPlays(candidates, clinchGid).sort(
			(a, b) => b.play.w - a.play.w,
		);
		if (champion) {
			champion.clinch = clinch.map(toPlay);
		}
		for (const c of rankYearPlays(candidates)) {
			plays.push(toPlay(c));
		}
	}

	// The user's season.
	let user: SeasonReview["user"];
	const userTeam = reviewTeam(userTid);
	const userTs = teamSeasons.find((ts) => ts.tid === userTid);
	if (userTeam && userTs) {
		let result = "Missed the playoffs";
		if (userTs.playoffRoundsWon >= numRounds) {
			result = "Won the title";
		} else if (userTs.playoffRoundsWon >= 0 && playoffSeries) {
			const round = userTs.playoffRoundsWon;
			const series = seriesOf(round, userTid);
			if (series) {
				const label = await labelOf(round, series.matchup);
				result = `Lost to ${abbrevOf(series.theirs.tid)} in the ${label}, ${series.theirs.won}-${series.mine.won}`;
			} else {
				result = "Made the playoffs";
			}
		} else if (userTs.playoffRoundsWon >= 0) {
			result = "Made the playoffs";
		}
		let bestPlayer;
		if (userBest.pid >= 0) {
			const p = await line(userBest.pid, userTid, "regularSeason");
			if (p) {
				bestPlayer = { ...p, ws: userBest.ws };
			}
		}
		const streak = runs.get(userTid)?.maxW;
		user = {
			...userTeam,
			result,
			seed: seriesOf(0, userTid)?.mine.seed,
			before: teamOf(lastSeasons, userTid),
			...(streak !== undefined && streak >= 2 ? { streak } : {}),
			best: bestPlayer,
		};
	}

	// Who retired, the biggest careers first: pro careers (retiredYear is the
	// pro league's retirees; a pro's college seasons aren't counted).
	const retiredRaw = await idb.merged.players.getAll({ retiredYear: season });
	const retired: SeasonReview["retired"] = [];
	for (const p of retiredRaw
		.filter((p) => p.tid === PLAYER.RETIRED)
		.map((p) => atLevel(p, "pro"))
		.map((p) => ({ p, ws: ws(p.stats) }))
		.filter(({ ws }) => ws >= 20)
		.sort((a, b) => b.ws - a.ws)
		.slice(0, 3)) {
		const seasons = p.p.stats.filter((row) => !row.playoffs);
		const lastRow = seasons.at(-1);
		const info = await line(p.p.pid, lastRow?.tid ?? -1, "regularSeason");
		if (info) {
			retired.push({
				...info,
				stats: [
					{
						label: "Seasons",
						value: String(new Set(seasons.map((row) => row.season)).size),
					},
					{ label: "WS", value: p.ws.toFixed(1) },
				],
				from: seasons[0]?.season ?? season,
				to: lastRow?.season ?? season,
				ws: p.ws,
			});
		}
	}

	// And who went into the Hall of Fame.
	const hallOfFame: ReviewName[] = [];
	for (const event of await idb.merged.events.getAll({ season })) {
		const pid = event.pids?.[0];
		if (
			event.type !== "hallOfFame" ||
			pid === undefined ||
			isCollegeEvent(event)
		) {
			continue;
		}
		const p = await idb.merged.players.get(pid);
		if (p) {
			hallOfFame.push({
				pid,
				name: `${p.firstName} ${p.lastName}`.trim(),
				abbrev: "",
			});
		}
	}

	return {
		season,
		champion,
		awards: awardRows,
		standings,
		playoffs,
		leaders,
		bestGames,
		streaks,
		rookies: reviewRookies,
		breakouts: reviewBreakouts,
		trades,
		signings,
		injuries,
		plays,
		user,
		retired,
		hallOfFame,
	};
};
