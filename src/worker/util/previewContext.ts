import { daysBetween } from "../../common/calendarDates.ts";
import { isCollegeGid, isSchoolTid, sidOfTid } from "../../common/college.ts";
import type { Game, LiveShown, Player } from "../../common/types.ts";
import { whoPlaysThrough } from "../core/game/whoSits.ts";
import { getSchoolGames, getSchools } from "../core/collegeLevel/read.ts";
import { glimpse } from "../db/foldedRows.ts";
import { idb } from "../db/index.ts";
import { raceRulesFor, type RecapDayStandings } from "./getDayGamesForRecap.ts";
import type {
	PreviewGame,
	PreviewMan,
	PreviewMeeting,
	PreviewSide,
} from "./gamePreviews.ts";
import {
	careerOnFile,
	clinchedTop,
	doublesOf,
	eliminatedFrom,
	formerTeamOf,
	newTeamOf,
	stretchOf,
	type CareerLine,
	type RaceRow,
} from "./recapCareer.ts";
import {
	homeAwayRecords,
	pastSeasonTotals,
	playerVsOpponent,
	returnFromAbsence,
	type ContextScheduleRow,
	type CountingTotals,
} from "./recapContext.ts";
import { g } from "./index.ts";

// WHAT THE SEASON SAYS OF A NIGHT'S GAMES TO COME (gamePreviews.ts): each
// side's form, splits, rest, scoring and last season; its men's averages,
// streaks, milestones and old clubs; the two teams' meetings; and the race.
// Read fresh off the season's box scores, the rosters and the schedule, none
// of it kept. `games`: the season's played (this level's), without any still
// being played live on this screen, and `liveShown` takes the same ones out
// of the players.

export type PreviewContext = {
	sides: Map<number, Partial<PreviewSide>>;
	games: Map<number, Partial<PreviewGame>>;
};

type ToCome = { gid: number; date?: string; homeTid: number; awayTid: number };

// The men a team's storylines are told of.
const NUM_MEN = 6;
// A scorer has to have played this much of the season to lead it.
const QUALIFIED = 0.6;

const MARKS = {
	pts: { step: 1000, min: 5000 },
	reb: { step: 1000, min: 3000 },
	ast: { step: 1000, min: 3000 },
	tp: { step: 500, min: 1000 },
} as const;
const MARK_STATS = ["pts", "reb", "ast", "tp"] as const;

const totalsOf = (row: any): CountingTotals => ({
	pts: row.pts ?? 0,
	reb: (row.orb ?? 0) + (row.drb ?? 0),
	ast: row.ast ?? 0,
	tp: row.tp ?? 0,
	stl: row.stl ?? 0,
	blk: row.blk ?? 0,
});

// A player's regular season at one level, his clubs together.
const seasonLine = (
	p: Pick<Player, "stats">,
	season: number,
	college: boolean,
) => {
	let gp = 0;
	const sum = { pts: 0, reb: 0, ast: 0, tp: 0 };
	for (const row of p.stats) {
		if (
			row.season === season &&
			!row.playoffs &&
			isSchoolTid(row.tid) === college
		) {
			const t = totalsOf(row);
			gp += row.gp ?? 0;
			for (const key of MARK_STATS) {
				sum[key] += t[key];
			}
		}
	}
	const per = (x: number) => (gp > 0 ? x / gp : 0);
	return {
		gp,
		sum,
		pts: per(sum.pts),
		reb: per(sum.reb),
		ast: per(sum.ast),
		tp: per(sum.tp),
	};
};

// Each key's place among them, 1 first (ties share one).
const placesOf = (rows: [number, number][], fewest = false) => {
	const values = rows.map(([, x]) => x);
	return new Map(
		rows.map(([key, x]) => [
			key,
			1 + values.filter((y) => (fewest ? y < x - 1e-9 : y > x + 1e-9)).length,
		]),
	);
};

const byPlayed = (a: Game, b: Game) =>
	(a.day ?? 0) - (b.day ?? 0) || a.gid - b.gid;

// A game with all that said of it: what the page's own cards say wins.
export const inContext = (
	game: PreviewGame,
	context: PreviewContext,
): PreviewGame => {
	const side = (t: PreviewSide): PreviewSide => {
		const extra = context.sides.get(t.tid);
		if (!extra) {
			return t;
		}
		const men = extra.men ?? [];
		return {
			...extra,
			...t,
			man: men.find((m) => m.pid === t.man?.pid) ?? men[0] ?? t.man,
		};
	};
	return {
		...context.games.get(game.gid),
		...game,
		home: side(game.home),
		away: side(game.away),
	};
};

const streakOf = (tid: number, games: { won: { tid: number } }[]) => {
	const won = games.at(-1)!.won.tid === tid;
	const other = games.findLastIndex((game) => (game.won.tid === tid) !== won);
	return { won, count: games.length - 1 - other };
};

export const previewContext = async ({
	college,
	games: given,
	liveShown,
	playoffs,
	season,
	standings,
	toCome,
}: {
	college: boolean;
	// (A college night's are read a school at a time.)
	games?: readonly Game[];
	liveShown?: LiveShown;
	playoffs: boolean;
	season: number;
	standings?: RecapDayStandings;
	toCome: readonly ToCome[];
}): Promise<PreviewContext> => {
	const out: PreviewContext = { sides: new Map(), games: new Map() };
	if (toCome.length === 0) {
		return out;
	}
	const tids = [...new Set(toCome.flatMap((x) => [x.homeTid, x.awayTid]))];

	let games: Game[];
	if (college) {
		const byGid = new Map<number, Game>();
		for (const tid of tids) {
			for (const game of await getSchoolGames(sidOfTid(tid), season)) {
				byGid.set(game.gid, game);
			}
		}
		games = [...byGid.values()];
	} else {
		games = [...(given ?? [])];
	}
	games = games
		.filter(
			(game) =>
				game.won &&
				game.lost &&
				game.teams[0].tid >= 0 &&
				isCollegeGid(game.gid) === college &&
				!liveShown?.hides(game.gid),
		)
		.sort(byPlayed);
	const schedule: ContextScheduleRow[] = (
		college
			? await idb.cache.collegeSchedule()
			: await idb.cache.schedule.getAll()
	).filter((game) => game.homeTid >= 0 && game.awayTid >= 0);

	const gamesByTid = new Map<number, Game[]>();
	for (const game of games) {
		for (const t of game.teams) {
			gamesByTid.getOrInsertComputed(t.tid, () => []).push(game);
		}
	}

	// ---------------------------------------------------------- THE LEAGUE
	// Points a game scored and allowed, against every team's.
	const per = [...gamesByTid].flatMap(([tid, all]) => {
		const regular = all.filter((game) => !game.playoffs);
		if (regular.length === 0) {
			return [];
		}
		let [pts, opp] = [0, 0];
		for (const { teams } of regular) {
			const i = teams[0].tid === tid ? 0 : 1;
			pts += teams[i].pts;
			opp += teams[1 - i]!.pts;
		}
		return [{ tid, pts: pts / regular.length, opp: opp / regular.length }];
	});
	// (Only the night's schools' games are read: no places among them all.)
	const offense = college
		? undefined
		: placesOf(per.map((t) => [t.tid, t.pts]));
	const defense = college
		? undefined
		: placesOf(
				per.map((t) => [t.tid, t.opp]),
				true,
			);
	const net = college
		? undefined
		: placesOf(per.map((t) => [t.tid, t.pts - t.opp]));

	const league: Partial<PreviewGame> =
		g.get("gender") === "female" ? { women: true } : {};
	let groups: RaceRow[][] = [];
	let race: Awaited<ReturnType<typeof raceRulesFor>>;
	if (!college) {
		league.numGames = g.get("numGames");
		league.numTeams = g.get("numActiveTeams");
		if (standings && !playoffs) {
			const rows = standings.confs.flatMap((conf) =>
				conf.teams.flatMap(({ tid, won, lost }) =>
					tid === undefined ? [] : [{ tid, won, lost }],
				),
			);
			const pct = (t: RaceRow) => t.won / Math.max(1, t.won + t.lost);
			league.mostWins = Math.max(0, ...rows.map((t) => t.won));
			const best = Math.max(0, ...rows.map(pct));
			const leaders = rows.filter((t) => pct(t) >= best - 1e-9);
			if (leaders.length === 1) {
				league.soleLeader = leaders[0]!.tid;
			}
			race = await raceRulesFor(season);
			if (race) {
				groups = race.byConf
					? standings.confs.map((conf) =>
							conf.teams.flatMap(({ tid, won, lost }) =>
								tid === undefined ? [] : [{ tid, won, lost }],
							),
						)
					: [rows];
				if (race.byConf) {
					league.cuts =
						race.reach > race.direct
							? [
									{
										place: race.direct,
										name: "last guaranteed playoff spot",
									},
									{ place: race.reach, name: "last play-in spot" },
								]
							: [{ place: race.direct, name: "last playoff spot" }];
				}
			}
		}
	}

	// ------------------------------------------------------------- THE MEN
	// Everybody's season, for who leads the league in what.
	const everybody = (await idb.cache.players.getAll()).flatMap((p) => {
		const line = seasonLine(
			liveShown ? liveShown.player(p) : p,
			season,
			college,
		);
		return line.gp > 0 ? [{ pid: p.pid, line }] : [];
	});
	const most = Math.max(0, ...everybody.map((x) => x.line.gp));
	const fit = everybody.filter((x) => x.line.gp >= most * QUALIFIED);
	const manPlaces = {
		pts: placesOf(fit.map((x) => [x.pid, x.line.pts])),
		reb: placesOf(fit.map((x) => [x.pid, x.line.reb])),
		ast: placesOf(fit.map((x) => [x.pid, x.line.ast])),
	};

	// (Tonight's men's games, wherever they played them.)
	const rosters = new Map<number, Player[]>();
	const linesByPid = new Map<number, CareerLine[]>();
	for (const tid of tids) {
		const roster = await idb.cache.players.indexGetAll("playersByTid", tid);
		rosters.set(tid, roster);
		for (const p of roster) {
			linesByPid.set(p.pid, []);
		}
	}
	for (const game of games) {
		for (const [i, t] of game.teams.entries()) {
			for (const p of glimpse(t, "players") ?? []) {
				const lines = linesByPid.get(p.pid);
				if (lines && (p.min ?? 0) > 0) {
					lines.push({
						day: game.day ?? 0,
						gid: game.gid,
						playoffs: !!game.playoffs,
						tid: t.tid,
						oppTid: game.teams[1 - i]!.tid,
						row: p,
					});
				}
			}
		}
	}

	const tidSet = new Set(tids);
	const playsThrough = college
		? undefined
		: await whoPlaysThrough(
				(await idb.cache.teams.getAll()).filter((t) => tidSet.has(t.tid)),
				playoffs,
			);
	const mvp = college
		? undefined
		: (await idb.merged.awards.get(season - 1))?.awards.find(
				(award) => award.shortName === "MVP",
			)?.winner[0];
	const mvpPid = mvp && "pid" in mvp ? mvp.pid : undefined;
	const startingSeason = g.get("startingSeason");
	const schools = college ? await getSchools() : undefined;
	const nameOf = (tid: number) =>
		schools
			? schools.get(sidOfTid(tid))?.region
			: g.get("teamInfoCache")[tid]?.name;

	// How long before tonight a game was, on a calendar.
	const daysAgo = (game: Game, date: string | undefined) =>
		date !== undefined && game.date !== undefined
			? { days: daysBetween(game.date, date), date: game.date }
			: {};

	// A team's record in its last few games.
	const recordOver = (tid: number, num: number) => {
		const all = (gamesByTid.get(tid) ?? []).slice(-num);
		const won = all.filter((game) => game.won.tid === tid).length;
		return { won, lost: all.length - won };
	};

	const menOf = (tid: number, oppTid: number) => {
		const men: (PreviewMan & { level: number })[] = [];
		const sits: NonNullable<PreviewSide["out"]> = [];
		for (const raw of rosters.get(tid) ?? []) {
			const p = liveShown ? liveShown.player(raw) : raw;
			const now = seasonLine(p, season, college);
			const was = seasonLine(p, season - 1, college);
			const base = {
				pid: p.pid,
				name: `${p.firstName} ${p.lastName}`.trim(),
				pts: now.pts,
			};
			const { injury } = p;
			const hurt = injury.gamesRemaining > 0;
			const back = hurt
				? undefined
				: returnFromAbsence(
						p.pid,
						tid,
						Infinity,
						Infinity,
						gamesByTid.get(tid) ?? [],
					);
			// (A game or two is no average: last season's, unless he's just out
			// of the rotation.)
			const level =
				now.gp < 3 && (hurt || back || (gamesByTid.get(tid)?.length ?? 0) < 8)
					? Math.max(now.pts, was.pts)
					: now.pts;
			if (hurt && !playsThrough?.(tid, p.pid, injury)) {
				const lastGame = gamesByTid.get(tid)?.at(-1);
				const box = lastGame?.teams
					.find((t) => t.tid === tid)
					?.players?.find((x: any) => x.pid === p.pid);
				sits.push({
					...base,
					type: injury.type,
					...(box?.injury?.newThisGame ? { fresh: true } : {}),
				});
				continue;
			}
			const lines = linesByPid.get(p.pid) ?? [];
			// (A school's tournament games are its season's too.)
			const phase = college
				? lines
				: lines.filter((l) => l.playoffs === playoffs);
			const recent = phase.slice(-5).map((l) => totalsOf(l.row));
			const last = phase.at(-1);
			// (Not one from before he was hurt, or on another club.)
			const justPlayed =
				last && last.gid === gamesByTid.get(tid)?.at(-1)?.gid
					? totalsOf(last.row)
					: undefined;
			const straight = (yes: (t: CountingTotals) => boolean) => {
				let n = 0;
				for (const l of phase.toReversed()) {
					if (!yes(totalsOf(l.row))) {
						break;
					}
					n += 1;
				}
				return n;
			};
			const former = formerTeamOf(
				p,
				tid,
				oppTid,
				season,
				lines,
				Infinity,
				Infinity,
			);
			const debut = newTeamOf(p, tid, season, lines, Infinity, Infinity);
			const versus = playerVsOpponent(
				p.pid,
				tid,
				oppTid,
				Infinity,
				Infinity,
				gamesByTid.get(tid) ?? [],
			);
			const inSeries = playoffs
				? phase
						.filter((l) => l.oppTid === oppTid)
						.map((l) => totalsOf(l.row).pts)
				: [];
			men.push({
				...base,
				tid,
				level,
				reb: now.reb,
				ast: now.ast,
				tp: now.tp,
				ptsRank: manPlaces.pts.get(p.pid),
				rebRank: manPlaces.reb.get(p.pid),
				astRank: manPlaces.ast.get(p.pid),
				...(recent.length === 5
					? { last5: recent.reduce((sum, t) => sum + t.pts, 0) / 5 }
					: {}),
				...(justPlayed
					? {
							lastGame: {
								pts: justPlayed.pts,
								reb: justPlayed.reb,
								ast: justPlayed.ast,
							},
						}
					: {}),
				...(inSeries.length > 0
					? {
							inSeries:
								inSeries.reduce((sum, x) => sum + x, 0) / inSeries.length,
						}
					: {}),
				thirties: straight((t) => t.pts >= 30),
				doubles: straight((t) => doublesOf(t) >= 2),
				...(versus
					? { versus: { games: versus.games, avg: versus.avgPts } }
					: {}),
				...(former ? { former: former.via ? { via: former.via } : {} } : {}),
				...(debut
					? {
							debut: {
								from:
									isSchoolTid(debut.fromTid) === college
										? nameOf(debut.fromTid)
										: undefined,
								pts: debut.midSeason ? now.pts : was.pts,
								...(debut.midSeason ? { midSeason: true as const } : {}),
							},
						}
					: {}),
				...(back
					? { back: { games: back.games, ...recordOver(tid, back.games) } }
					: {}),
				...(!college && !playoffs && careerOnFile(p, season, startingSeason)
					? markOf(p, season, now)
					: {}),
				...(!college &&
				p.draft.year === season - 1 &&
				p.draft.round === 1 &&
				p.draft.pick > 0
					? { rookiePick: p.draft.pick }
					: {}),
				...(p.pid === mvpPid ? { mvp: true as const } : {}),
			});
		}
		men.sort((a, b) => b.level - a.level);
		sits.sort((a, b) => b.pts - a.pts);
		return { men: men.slice(0, NUM_MEN), out: sits.slice(0, 2) };
	};

	// ----------------------------------------------------------- LAST SEASON
	const numRounds = college
		? undefined
		: g.get("numGamesPlayoffSeries", season - 1).length;
	const lastYearOf = async (
		tid: number,
	): Promise<PreviewSide["lastYear"] | undefined> => {
		const row = await idb.merged.teamSeasons.getByTidSeason(tid, season - 1);
		if (!row || row.won + row.lost === 0) {
			return undefined;
		}
		const record = { won: row.won, lost: row.lost };
		const rounds = row.playoffRoundsWon;
		if (numRounds === undefined || rounds === undefined) {
			return record;
		}
		if (rounds === numRounds) {
			return { ...record, exit: "won the title", champion: true };
		}
		const exit =
			rounds < 0
				? "missed the playoffs"
				: rounds === numRounds - 1
					? "lost in the finals"
					: rounds === 0
						? "lost in the first round"
						: rounds === numRounds - 2
							? "lost in the conference finals"
							: "lost in the second round";
		// (Rounds without these names: only what's sure.)
		return numRounds === 4 || rounds <= 0 || rounds === numRounds - 1
			? { ...record, exit }
			: record;
	};
	const lastSeries = (
		college ? undefined : await idb.merged.playoffSeries.get(season - 1)
	)?.series;

	const series = playoffs
		? await idb.cache.playoffSeries.get(season)
		: undefined;

	// ------------------------------------------------------ SIDE BY SIDE
	const sideOf = async (
		tid: number,
		oppTid: number,
		{ date, gid }: ToCome,
	): Promise<Partial<PreviewSide>> => {
		const mine = gamesByTid.get(tid) ?? [];
		const regular = college ? mine : mine.filter((game) => !game.playoffs);
		const last10 = regular.slice(-10);
		const won = last10.filter((game) => game.won.tid === tid).length;
		const prev = mine.at(-1);
		const stretch = playoffs
			? undefined
			: stretchOf(tid, gid, regular, schedule);
		const splits = homeAwayRecords(tid, Infinity, regular);
		const scoring = per.find((t) => t.tid === tid);
		const lastYear = await lastYearOf(tid);
		const side: Partial<PreviewSide> = {
			...menOf(tid, oppTid),
			last10: { won, lost: last10.length - won },
			// (A school's standings don't keep one.)
			...(!playoffs && regular.length > 0
				? { streak: streakOf(tid, regular) }
				: {}),
			atHome: splits.home,
			onRoad: splits.away,
			...(lastYear ? { lastYear } : {}),
		};
		if (scoring && offense && defense) {
			side.offense = { per: scoring.pts, rank: offense.get(tid)! };
			side.defense = { per: scoring.opp, rank: defense.get(tid)! };
			side.net = { per: scoring.pts - scoring.opp, rank: net!.get(tid)! };
		}
		if (prev) {
			side.prev = prevOf(prev, tid, date);
			if (
				date !== undefined &&
				prev.date !== undefined &&
				daysBetween(prev.date, date) === 1
			) {
				side.secondNight = true;
			}
		}
		// The last game that went the other way: what a streak goes back to.
		if (prev && !playoffs) {
			const won = prev.won.tid === tid;
			const other = regular.findLast((game) => (game.won.tid === tid) !== won);
			if (other) {
				const opp = other.teams.find((t) => t.tid !== tid)!;
				side.since = {
					...daysAgo(other, date),
					...(nameOf(opp.tid) ? { opp: nameOf(opp.tid) } : {}),
				};
			}
		}
		if (stretch) {
			// (stretchOf counts tonight's as played.)
			side.stretch = { ...stretch, lost: stretch.lost - 1 };
		}
		const group = groups.find((rows) => rows.some((t) => t.tid === tid));
		if (race && group && group.length > 1) {
			const { direct, reach } = race;
			const numGames = g.get("numGames");
			const after = (win: boolean) =>
				group.map((t) =>
					t.tid === tid || t.tid === oppTid
						? (t.tid === tid) === win
							? { ...t, won: t.won + 1 }
							: { ...t, lost: t.lost + 1 }
						: t,
				);
			const newly = (k: number) =>
				k > 0 &&
				k < group.length &&
				!clinchedTop(group, tid, k, numGames) &&
				clinchedTop(after(true), tid, k, numGames);
			if (newly(1)) {
				side.clinch = "top";
			} else if (newly(direct)) {
				side.clinch = "playoffs";
			} else if (reach > direct && newly(reach)) {
				side.clinch = "playIn";
			}
			if (
				reach < group.length &&
				!eliminatedFrom(group, tid, reach, numGames) &&
				eliminatedFrom(after(false), tid, reach, numGames)
			) {
				side.lastStand = true;
			}
		}
		return side;
	};

	// Its last game: against whom, where, how it went, and who led the way.
	const prevOf = (
		game: Game,
		tid: number,
		date: string | undefined,
	): NonNullable<PreviewSide["prev"]> => {
		const i = game.teams[0].tid === tid ? 0 : 1;
		const mine = game.teams[i];
		const opp = game.teams[1 - i]!;
		const won = game.won.tid === tid;
		// The biggest lead that didn't hold, at halftime or before the last
		// period.
		let swing: { by: number; at: "half" | "last" } | undefined;
		const [a, b] = [mine.ptsQtrs ?? [], opp.ptsQtrs ?? []];
		const periods = game.numPeriods ?? 4;
		if (periods === 4) {
			for (const at of ["half", "last"] as const) {
				const n = at === "half" ? 2 : 3;
				const ahead = a
					.slice(0, n)
					.reduce((sum: number, x: number, j: number) => sum + x - b[j], 0);
				const by = won ? -ahead : ahead;
				if (by > (swing?.by ?? 0)) {
					swing = { by, at };
				}
			}
		}
		const top = (mine.players ?? []).reduce(
			(best: any, p: any) => ((p.pts ?? 0) > (best?.pts ?? 0) ? p : best),
			undefined,
		);
		const region = college
			? undefined
			: g.get("teamInfoCache")[opp.tid]?.region;
		return {
			pts: mine.pts,
			oppPts: opp.pts,
			...(nameOf(opp.tid) ? { opp: nameOf(opp.tid) } : {}),
			...(!game.neutralSite && i === 1 && region ? { in: region } : {}),
			...(game.overtimes > 0 ? { ot: true as const } : {}),
			...daysAgo(game, date),
			...(swing ? { swing } : {}),
			...(top && rosters.get(tid)?.some((p) => p.pid === top.pid)
				? {
						top: {
							pid: top.pid,
							name: top.name,
							pts: top.pts,
							reb: totalsOf(top).reb,
							ast: top.ast ?? 0,
						},
					}
				: {}),
		};
	};

	const titleDrought = async (tid: number) => {
		const rows = (await idb.merged.teamSeasons.getAll({ tid }))
			.filter((ts) => ts.season < season)
			.sort((a, b) => a.season - b.season);
		const title = rows.findLast(
			(ts) =>
				ts.playoffRoundsWon ===
				g.get("numGamesPlayoffSeries", ts.season).length,
		);
		return title
			? { years: season - title.season, since: true }
			: { years: rows.length, since: false };
	};

	for (const x of toCome) {
		const { gid, homeTid, awayTid } = x;
		const isPair = (a: number | undefined, b: number | undefined) =>
			(a === homeTid && b === awayTid) || (a === awayTid && b === homeTid);
		const meetings = (gamesByTid.get(homeTid) ?? [])
			.filter(
				(game) =>
					(college || !!game.playoffs === playoffs) &&
					isPair(game.teams[0].tid, game.teams[1].tid),
			)
			.map((game): PreviewMeeting => {
				const i = game.teams[0].tid === homeTid ? 0 : 1;
				let star: PreviewMeeting["star"];
				for (const t of game.teams) {
					for (const p of t.players ?? []) {
						// (Only a man who'll be there again.)
						if (
							(p.pts ?? 0) > (star?.pts ?? 0) &&
							rosters.get(t.tid)?.some((q) => q.pid === p.pid)
						) {
							star = { pid: p.pid, tid: t.tid, name: p.name, pts: p.pts };
						}
					}
				}
				return {
					home: game.teams[i].pts,
					away: game.teams[1 - i]!.pts,
					homeWon: game.won.tid === game.teams[0].tid,
					...(game.overtimes > 0 ? { ot: true } : {}),
					...(game.date !== undefined ? { date: game.date } : {}),
					...(star ? { star } : {}),
				};
			});

		const extra: Partial<PreviewGame> = { ...league, meetings };
		if (playoffs) {
			const met = (gamesByTid.get(homeTid) ?? []).filter(
				(game) =>
					!game.playoffs && isPair(game.teams[0].tid, game.teams[1].tid),
			);
			extra.regularSeries = {
				home: met.filter((game) => game.won.tid === homeTid).length,
				away: met.filter((game) => game.won.tid === awayTid).length,
			};
		} else {
			extra.meetingsLeft = schedule.filter(
				(row) => row.gid !== gid && isPair(row.homeTid, row.awayTid),
			).length;
		}
		for (const [round, matchups] of (lastSeries ?? []).entries()) {
			for (const { home, away } of matchups) {
				if (away && isPair(home.tid, away.tid) && home.won !== away.won) {
					const [w, l] = home.won > away.won ? [home, away] : [away, home];
					extra.lastPlayoffs = {
						winnerTid: w.tid,
						score: `${w.won}-${l.won}`,
						finals: round === lastSeries!.length - 1,
					};
				}
			}
		}

		const sides = {
			home: await sideOf(homeTid, awayTid, x),
			away: await sideOf(awayTid, homeTid, x),
		};
		if (series && !college) {
			const { currentRound } = series;
			if (currentRound < 0) {
				for (const playIn of series.playIns ?? []) {
					for (const [j, matchup] of playIn.entries()) {
						if (matchup && isPair(matchup.home.tid, matchup.away?.tid)) {
							extra.playIn = {
								kind: j === 0 ? "first" : j === 1 ? "second" : "last",
								...(j === 0
									? {
											seed: Math.min(matchup.home.seed, matchup.away!.seed),
										}
									: {}),
							};
						}
					}
				}
			} else {
				extra.round = currentRound + 1;
				extra.numRounds = series.series.length;
				const matchup = series.series[currentRound]?.find(({ home, away }) =>
					isPair(home.tid, away?.tid),
				);
				if (matchup?.away) {
					const { home, away } = matchup;
					const seed = (tid: number) =>
						home.tid === tid ? home.seed : away.seed;
					// (Seeds in different halves of the bracket don't compare.)
					if (currentRound + 1 < series.series.length) {
						sides.home.seed = seed(homeTid);
						sides.away.seed = seed(awayTid);
					} else {
						sides.home.titleDrought = await titleDrought(homeTid);
						sides.away.titleDrought = await titleDrought(awayTid);
					}
				}
			}
		}
		out.sides.set(homeTid, sides.home);
		out.sides.set(awayTid, sides.away);
		out.games.set(gid, extra);
	}
	return out;
};

// The biggest round career number a normal night gets him to.
const markOf = (
	p: Pick<Player, "stats">,
	season: number,
	now: ReturnType<typeof seasonLine>,
): Pick<PreviewMan, "mark"> => {
	const past = pastSeasonTotals(
		{ stats: p.stats.filter((row: any) => !isSchoolTid(row.tid)) },
		season,
	);
	for (const stat of MARK_STATS) {
		const { step, min } = MARKS[stat];
		const total = past[stat] + now.sum[stat];
		const at = (Math.floor(total / step) + 1) * step;
		const need = at - total;
		if (at >= min && now.gp > 0 && need <= now[stat] * 1.15) {
			return { mark: { stat, at, need } };
		}
	}
	return {};
};
