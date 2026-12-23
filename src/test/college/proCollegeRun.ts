import {
	getCollegeSeasonTournaments,
	schoolPointsNow,
} from "../../worker/core/collegeLevel/read.ts";
import type { SchoolSeason } from "../../common/collegeTypes.ts";
import { PHASE, PLAYER } from "../../common/constants.ts";
import { getCollegeSeasonLines } from "../../worker/core/collegeLevel/read.ts";
import {
	league,
	phase,
	game,
	season as seasonCore,
	freeAgents,
	draft,
} from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { testDefaultSettings } from "../../worker/views/newLeague.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { last } from "../../common/utils.ts";
import { enableCollegeLevel } from "../../worker/core/collegeLevel/index.ts";
import type { Conditions, Player } from "../../common/types.ts";
import { isCollegeEvent, sidOfTid } from "../../common/college.ts";
import { collegeRivalries } from "../../worker/core/collegeLevel/rivalries.ts";
import { collegeLevelPlayers } from "../../worker/core/collegeLevel/players.ts";

// The pro + college probe's league and seasons, shared by the Node probe
// (fake-indexeddb, proCollegeProbe.test.ts) and the browser one (real
// IndexedDB, proCollegeProbe.check.browser.ts).

// A page's id when the probe has the college games' second worker on
// (the browser probe), as a sim started from a page has.
export const conditions = {} as Conditions;

export const createLeague = async (
	lid: number,
	COLLEGE: boolean,
	// League settings from the start (before the schools and their rosters
	// are made).
	extraSettings: Record<string, unknown> = {},
) => {
	idb.cache.stopAutoFlush();
	const settings: Record<string, unknown> = {
		...helpers.deepCopy(testDefaultSettings()),
		...extraSettings,
	};
	await league.createStream({}, {
		confs: last(defaultGameAttributes.confs).value,
		divs: last(defaultGameAttributes.divs).value,
		fromFile: {
			gameAttributes: undefined,
			hasRookieContracts: true,
			maxGid: undefined,
			startingSeason: undefined,
			teams: undefined,
			version: undefined,
		},
		getLeagueOptions: undefined,
		keptKeys: new Set(),
		lid,
		name: "Pro college probe",
		setLeagueCreationStatus: () => {},
		settings,
		shuffleRosters: false,
		startingSeasonFromInput: undefined,
		teamsFromInput: helpers.addPopRank(helpers.getTeamsDefault()),
		tid: 0,
	} as any);
	await league.loadGameAttributes();
	await league.setGameAttributes({
		spectator: true,
		realisticFaces: false,
		collegeLevel: COLLEGE,
		...extraSettings,
	} as any);
	if (COLLEGE) {
		await enableCollegeLevel();
	}
};

const pct = (sorted: number[], q: number) =>
	sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))];

// This season's draft class, as the lottery starts (the college leavers are
// in it by then), and the pro league's talent.
const draftAndPro = async (seasonNum: number) => {
	const prospects = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)
	).filter((p) => p.draft.year === seasonNum);
	const byValue = [...prospects].sort((a, b) => b.value - a.value);
	const at = <T>(list: T[], i: number) => list[Math.min(list.length - 1, i)];
	const top = (n: number, f: (p: (typeof byValue)[number]) => number) => {
		const list = byValue.slice(0, n).map(f);
		return list.length > 0
			? Math.round((10 * list.reduce((a, b) => a + b, 0)) / list.length) / 10
			: 0;
	};
	const pros = await idb.cache.players.indexGetAll("playersByTid", [
		0,
		Infinity,
	]);
	const proOvrs = pros.map((p) => p.ratings.at(-1)!.ovr).sort((a, b) => b - a);
	const byTeam = Map.groupBy(pros, (p) => p.tid);
	let top8 = 0;
	for (const players of byTeam.values()) {
		const ovrs = players
			.map((p) => p.ratings.at(-1)!.ovr)
			.sort((a, b) => b - a);
		top8 += ovrs.slice(0, 8).reduce((a, b) => a + b, 0) / 8;
	}
	// Declarations and withdrawals this season (collegeLevel/declare.ts).
	// (Draft news of schools, as the pros': "draft" events, by their words.)
	const draftNews = (await idb.cache.events.getAll()).filter(
		(e) => e.season === seasonNum && e.type === "draft" && isCollegeEvent(e),
	);
	const NEWS_WORDS = {
		declared: "declared for the draft.",
		withdrew: "withdrew from the draft.",
	};
	const newsCount = (kind: keyof typeof NEWS_WORDS) =>
		draftNews.filter((e) => e.text?.includes(NEWS_WORDS[kind])).length;
	return {
		draft: {
			declared: newsCount("declared"),
			withdrew: newsCount("withdrew"),
			n: prospects.length,
			college: prospects.filter((p) => p.school?.exit === "draft").length,
			// Made-up prospects committed to a school, not there yet.
			committed: prospects.filter((p) => p.school && !p.school.exit).length,
			value: [0, 4, 14, 29, 59].map((i) =>
				Math.round(at(byValue, i)?.value ?? 0),
			),
			ovrTop30: top(30, (p) => p.ratings.at(-1)!.ovr),
			potTop30: top(30, (p) => p.ratings.at(-1)!.pot),
			ageTop30: top(30, (p) => seasonNum - p.born.year),
			// College leavers in the class by class year (1 = freshman), all
			// and in the top 30 by value.
			byYear: [1, 2, 3, 4, 5].map(
				(y) =>
					prospects.filter(
						(p) =>
							p.school?.exit === "draft" &&
							seasonNum - p.school.year0 + 1 === y,
					).length,
			),
			byYearTop30: [1, 2, 3, 4, 5].map(
				(y) =>
					byValue
						.slice(0, 30)
						.filter(
							(p) =>
								p.school?.exit === "draft" &&
								seasonNum - p.school.year0 + 1 === y,
						).length,
			),
		},
		pro: {
			ovr: [
				proOvrs[0],
				pct(proOvrs, 0.05),
				pct(proOvrs, 0.25),
				pct(proOvrs, 0.5),
			],
			top8: Math.round((10 * top8) / byTeam.size) / 10,
			// Last June's draft picks (where the pros' talent comes
			// from), and the pros by age: [players, mean ovr].
			rookies: rookieLine(pros, seasonNum),
			byAge: Object.fromEntries(
				(
					[
						["19-21", 0, 21],
						["22-24", 22, 24],
						["25-28", 25, 28],
						["29+", 29, Infinity],
					] as const
				).map(([label, lo, hi]) => {
					const list = pros.filter((p) => {
						const age = seasonNum - p.born.year;
						return age >= lo && age <= hi;
					});
					return [
						label,
						[list.length, mean(list.map((p) => p.ratings.at(-1)!.ovr))],
					];
				}),
			),
		},
	};
};

const mean = (list: number[]) =>
	list.length > 0
		? Math.round((10 * list.reduce((a, b) => a + b, 0)) / list.length) / 10
		: 0;

const rookieLine = (
	pros: {
		born: { year: number };
		draft: { year: number; round: number };
		ratings: { ovr: number; pot: number }[];
	}[],
	seasonNum: number,
) => {
	// (Taken at the draft lottery: last June's picks, a season on.)
	const rookies = pros.filter(
		(p) => p.draft.year === seasonNum - 1 && p.draft.round > 0,
	);
	return {
		n: rookies.length,
		age: mean(rookies.map((p) => seasonNum - 1 - p.born.year)),
		ovr: mean(rookies.map((p) => p.ratings.at(-1)!.ovr)),
		pot: mean(rookies.map((p) => p.ratings.at(-1)!.pot)),
	};
};

export const snapshot = async (seasonNum: number, COLLEGE: boolean) => {
	const out: Record<string, unknown> = {
		season: seasonNum,
		...(await draftAndPro(seasonNum)),
	};
	// The pro league's three-point share, to set the college one beside.
	let proFga = 0;
	let proTpa = 0;
	for (const ts of await idb.cache.teamStats.getAll()) {
		if (ts.season === seasonNum && !ts.playoffs) {
			proFga += ts.fga;
			proTpa += ts.tpa;
		}
	}
	out.proThreeShare =
		proFga > 0 ? Math.round((1000 * proTpa) / proFga) / 10 : 0;
	if (!COLLEGE) {
		return out;
	}
	// (Schools' rows are pro team seasons and team stats; the probe reads them
	// in the old one-row shape.)
	const points = await schoolPointsNow(seasonNum);
	const schoolSeasons = (await idb.cache.teamSeasons.getAllSchools())
		.filter((ss) => ss.season === seasonNum)
		.map((row) => {
			const ss = row as unknown as SchoolSeason;
			const sid = sidOfTid(ss.tid);
			const p = points.get(sid) ?? { gp: 0, pts: 0, oppPts: 0 };
			return {
				...ss,
				sid,
				gp: ss.won + ss.lost,
				pts: p.pts,
				oppPts: p.oppPts,
				tourneyRoundsWon: ss.playoffRoundsWon,
			};
		});
	const gp = schoolSeasons.map((ss) => ss.gp).sort((a, b) => a - b);
	const winPct = schoolSeasons
		.map((ss) => (ss.gp > 0 ? ss.won / ss.gp : 0))
		.sort((a, b) => a - b);
	let pts = 0;
	let games = 0;
	for (const ss of schoolSeasons) {
		pts += ss.pts;
		games += ss.gp;
	}
	// On rosters this season (not high school recruits, or next season's
	// signees).
	const players = (await collegeLevelPlayers()).filter(
		(p) => p.school && p.school.year0 <= seasonNum,
	);
	// Big programs stay big: best 8 players' ovr by conference tier, and
	// where this season's 4- and 5-star freshmen are.
	const tierOf = new Map<number, number>();
	const confTier = new Map(
		(g.get("collegeConfs") ?? []).map((c) => [c.cid, c.tier]),
	);
	const prestigeByTier: Record<number, number[]> = {};
	// Programs 10+ points above or below where they started.
	let risen = 0;
	let fallen = 0;
	const schoolCid = new Map<number, number>();
	for (const s of await idb.cache.schools.getAll()) {
		schoolCid.set(s.sid, s.cid);
		tierOf.set(s.sid, confTier.get(s.cid) ?? 0);
		(prestigeByTier[confTier.get(s.cid) ?? 0] ??= []).push(s.prestige);
		const moved = s.prestige - (s.prestigeHistory ?? s.prestige);
		if (moved >= 10) {
			risen += 1;
		} else if (moved <= -10) {
			fallen += 1;
		}
	}
	const bySchool = Map.groupBy(players, (p) => p.school!.sid);
	const tierTop8: Record<number, number[]> = {};
	for (const [sid, list] of bySchool) {
		const top = list
			.map((p) => p.ratings.at(-1)!.ovr)
			.sort((a, b) => b - a)
			.slice(0, 8);
		(tierTop8[tierOf.get(sid)!] ??= []).push(
			top.reduce((a, b) => a + b, 0) / Math.max(1, top.length),
		);
	}
	const starsByTier: Record<number, number> = {};
	for (const p of players) {
		if (p.school!.year0 === seasonNum && (p.school!.stars ?? 0) >= 4) {
			const tier = tierOf.get(p.school!.sid)!;
			starsByTier[tier] = (starsByTier[tier] ?? 0) + 1;
		}
	}
	// Season win% by tier, and how often the bigger program wins when two
	// tiers apart (power or high-major vs mid or low-major).
	const tierWin: Record<number, number[]> = {};
	for (const ss of schoolSeasons) {
		if (ss.gp > 0) {
			(tierWin[tierOf.get(ss.sid)!] ??= []).push(ss.won / ss.gp);
		}
	}
	let bigGames = 0;
	let bigWins = 0;
	for (const game of Object.values(await idb.cache.collegeGamesByKey())) {
		if (game.season !== seasonNum) {
			continue;
		}
		const tw = tierOf.get(sidOfTid(game.won.tid))!;
		const tl = tierOf.get(sidOfTid(game.lost.tid))!;
		if (Math.abs(tw - tl) >= 2) {
			bigGames += 1;
			if (tw < tl) {
				bigWins += 1;
			}
		}
	}
	// Team strength the way KenPom reads it: margin = home edge + rating -
	// opponent's rating, fitted to every game of the season. Real D1 (68-70
	// possessions): ratings spread SD ~8 points, games miss the fit by SD
	// ~11, home edge ~3.
	const seasonGames = Object.values(await idb.cache.collegeGamesByKey()).filter(
		(game) => game.season === seasonNum,
	);
	const rating = new Map<number, number>();
	for (const game of seasonGames) {
		rating.set(sidOfTid(game.teams[0].tid), 0);
		rating.set(sidOfTid(game.teams[1].tid), 0);
	}
	let homeEdge = 0;
	for (let iter = 0; iter < 60; iter++) {
		const sum = new Map<number, number>();
		const count = new Map<number, number>();
		let hSum = 0;
		let hCount = 0;
		for (const game of seasonGames) {
			const [h, a] = game.teams.map((t) => ({
				sid: sidOfTid(t.tid),
				pts: t.pts,
			})) as [{ sid: number; pts: number }, { sid: number; pts: number }];
			const margin = h.pts - a.pts;
			const edge = game.neutralSite ? 0 : homeEdge;
			sum.set(
				h.sid,
				(sum.get(h.sid) ?? 0) + margin - edge + rating.get(a.sid)!,
			);
			sum.set(
				a.sid,
				(sum.get(a.sid) ?? 0) - margin + edge + rating.get(h.sid)!,
			);
			count.set(h.sid, (count.get(h.sid) ?? 0) + 1);
			count.set(a.sid, (count.get(a.sid) ?? 0) + 1);
			if (!game.neutralSite) {
				hSum += margin - rating.get(h.sid)! + rating.get(a.sid)!;
				hCount += 1;
			}
		}
		let mean = 0;
		for (const [sid, total] of sum) {
			rating.set(sid, total / count.get(sid)!);
			mean += total / count.get(sid)!;
		}
		mean /= Math.max(1, sum.size);
		for (const [sid, r] of rating) {
			rating.set(sid, r - mean);
		}
		homeEdge = hCount > 0 ? hSum / hCount : 0;
	}
	let resid2 = 0;
	let homeOfBig = 0;
	const pairWins: Record<string, [number, number]> = {};
	for (const game of seasonGames) {
		const [h, a] = game.teams.map((t) => ({
			sid: sidOfTid(t.tid),
			pts: t.pts,
		})) as [{ sid: number; pts: number }, { sid: number; pts: number }];
		const fit =
			(game.neutralSite ? 0 : homeEdge) +
			rating.get(h.sid)! -
			rating.get(a.sid)!;
		resid2 += (h.pts - a.pts - fit) ** 2;
		const th = tierOf.get(h.sid)!;
		const ta = tierOf.get(a.sid)!;
		if (th !== ta) {
			const big = th < ta ? h : a;
			const small = th < ta ? a : h;
			const pairKey = `${Math.min(th, ta)}v${Math.max(th, ta)}`;
			const pw = (pairWins[pairKey] ??= [0, 0]);
			pw[1] += 1;
			if (big.pts > small.pts) {
				pw[0] += 1;
			}
			if (big === h && Math.abs(th - ta) >= 2) {
				homeOfBig += 1;
			}
		}
	}
	const ratings = [...rating.values()];
	const sd = (xs: number[]) =>
		Math.sqrt(xs.reduce((a, b) => a + b * b, 0) / Math.max(1, xs.length));
	const ratingByTier: Record<number, number[]> = {};
	for (const [sid, r] of rating) {
		(ratingByTier[tierOf.get(sid)!] ??= []).push(r);
	}
	const strengthFit = {
		ratingSD: Math.round(10 * sd(ratings)) / 10,
		residSD:
			Math.round(10 * Math.sqrt(resid2 / Math.max(1, seasonGames.length))) / 10,
		homeEdge: Math.round(10 * homeEdge) / 10,
		ratingByTier: [1, 2, 3, 4].map(
			(tier) =>
				Math.round(
					(10 * (ratingByTier[tier] ?? []).reduce((a, b) => a + b, 0)) /
						Math.max(1, (ratingByTier[tier] ?? []).length),
				) / 10,
		),
		bigWinsByPair: Object.fromEntries(
			Object.entries(pairWins)
				.sort()
				.map(([k, [w, n]]) => [k, Math.round((1000 * w) / n) / 10]),
		),
		bigHomeShare:
			bigGames > 0 ? Math.round((1000 * homeOfBig) / bigGames) / 10 : 0,
	};
	// The postseason: every bracket finished, who won, how the seeds did.
	const post = await getCollegeSeasonTournaments(g.get("season"));
	const nationalRow = post.find((row) => row.college.kind === "ncaa");
	const seedWins: Record<string, [number, number]> = {};
	for (const m of nationalRow?.series[1] ?? []) {
		if (!m.away || (m.home.won === 0 && m.away.won === 0)) {
			continue;
		}
		const a = m.home;
		const b = m.away;
		const key = `${Math.min(a.seed, b.seed)}v${Math.max(a.seed, b.seed)}`;
		const entry = (seedWins[key] ??= [0, 0]);
		entry[1] += 1;
		const better = a.seed < b.seed ? a : b;
		if (better.won > 0) {
			entry[0] += 1;
		}
	}
	const national =
		nationalRow?.college.champion !== undefined
			? {
					champion: sidOfTid(nationalRow.college.champion),
					mvp: nationalRow.college.mvp,
				}
			: undefined;
	const events = post.filter((row) => row.college.kind === "event");
	const champSeason = schoolSeasons.find((ss) => ss.sid === national?.champion);
	const postseason =
		post.length > 0
			? {
					events: events.length,
					eventTeams: events.reduce(
						(n, row) => n + 2 * row.series[0]!.length,
						0,
					),
					eventTeamsByTier: [1, 2, 3, 4].map(
						(tier) =>
							events
								.flatMap((row) =>
									row.series[0]!.flatMap((m) => [m.home, m.away!]),
								)
								.filter((t) => tierOf.get(sidOfTid(t.tid)) === tier).length,
					),
					unfinished: post.filter((row) => row.college.champion === undefined)
						.length,
					confTourneys: post.filter((row) => row.college.kind === "confTourney")
						.length,
					field: schoolSeasons.filter((ss) => ss.tourneyRoundsWon >= 0).length,
					fieldByTier: [1, 2, 3, 4].map(
						(tier) =>
							schoolSeasons.filter(
								(ss) => ss.tourneyRoundsWon >= 0 && tierOf.get(ss.sid) === tier,
							).length,
					),
					opening: nationalRow?.series[0]?.filter((m) => m.away).length,
					champ: champSeason
						? {
								seed: champSeason.seed,
								tier: tierOf.get(champSeason.sid),
								record: `${champSeason.won}-${champSeason.lost}`,
							}
						: undefined,
					finalFourSeeds: schoolSeasons
						.filter((ss) => ss.tourneyRoundsWon >= 4)
						.map((ss) => ss.seed),
					betterSeedWonR64: Object.fromEntries(
						Object.entries(seedWins).sort(
							(a, b) => Number(a[0].split("v")[0]) - Number(b[0].split("v")[0]),
						),
					),
					mvp: national?.mvp?.name,
					gp: [
						Math.min(...schoolSeasons.map((ss) => ss.gp)),
						Math.max(...schoolSeasons.map((ss) => ss.gp)),
					],
				}
			: undefined;
	const meanOf = (xs: number[] = []) =>
		Math.round((10 * xs.reduce((a, b) => a + b, 0)) / Math.max(1, xs.length)) /
		10;
	const ovrs = players.map((p) => p.ratings.at(-1)!.ovr).sort((a, b) => b - a);
	const statsRows = await getCollegeSeasonLines(seasonNum);
	const tot = { fg: 0, fga: 0, tp: 0, tpa: 0, ft: 0, fta: 0, pts: 0 };
	const rows = statsRows;
	for (const row of rows) {
		for (const key of Object.keys(tot) as (keyof typeof tot)[]) {
			tot[key] += row[key];
		}
	}
	// Shot mix player by player (100+ shots): how many take nearly all or
	// nearly none of their shots from three, and the top 20 scorers' share.
	const shooters = rows.filter((row) => row.fga >= 100);
	const rate = (row: { tpa: number; fga: number }) => row.tpa / row.fga;
	const rates = shooters.map(rate).sort((a, b) => a - b);
	const top20 = [...rows]
		.filter((row) => row.gp >= 15)
		.sort((a, b) => b.pts / b.gp - a.pts / a.gp)
		.slice(0, 20);
	const r3 = (x: number) => Math.round(1000 * x) / 10;
	const injured = players.filter((p) => p.injury.gamesRemaining > 0).length;
	out.college = {
		schools: schoolSeasons.length,
		gp: [gp[0], gp.at(-1)],
		winPct: [pct(winPct, 0.1), pct(winPct, 0.5), pct(winPct, 0.9)],
		ptsPerTeamGame: games > 0 ? Math.round((10 * pts) / games) / 10 : 0,
		threeShare: tot.fga > 0 ? Math.round((1000 * tot.tpa) / tot.fga) / 10 : 0,
		ftPct: tot.fta > 0 ? Math.round((1000 * tot.ft) / tot.fta) / 10 : 0,
		fgPct: tot.fga > 0 ? r3(tot.fg / tot.fga) : 0,
		tpPct: tot.tpa > 0 ? r3(tot.tp / tot.tpa) : 0,
		twoPct: tot.fga > tot.tpa ? r3((tot.fg - tot.tp) / (tot.fga - tot.tpa)) : 0,
		shotMix: {
			shooters: shooters.length,
			allThrees: r3(rates.filter((x) => x >= 0.95).length / rates.length),
			noThrees: r3(rates.filter((x) => x <= 0.05).length / rates.length),
			rateQuartiles: [0.25, 0.5, 0.75, 0.9].map((q) => r3(pct(rates, q) ?? 0)),
			top20: top20.map((row) => r3(rate(row))),
			top20Ppg: top20.map((row) => Math.round((10 * row.pts) / row.gp) / 10),
		},
		players: players.length,
		ovr: [ovrs[0], pct(ovrs, 0.01), pct(ovrs, 0.1), pct(ovrs, 0.5)],
		tierTop8: [1, 2, 3, 4].map((tier) => meanOf(tierTop8[tier])),
		tierWinPct: [1, 2, 3, 4].map((tier) =>
			meanOf((tierWin[tier] ?? []).map((x) => 100 * x)),
		),
		prestigeByTier: [1, 2, 3, 4].map((tier) => meanOf(prestigeByTier[tier])),
		prestigeMoved10: [risen, fallen],
		// Schools per level and the conferences' sizes (realignment).
		schoolsByTier: [1, 2, 3, 4].map(
			(tier) => prestigeByTier[tier]?.length ?? 0,
		),
		confSizes: (g.get("collegeConfs") ?? []).map(
			(c) =>
				[...tierOf.entries()].filter(([sid]) => schoolCid.get(sid) === c.cid)
					.length,
		),
		bigBeatsSmall:
			bigGames > 0 ? Math.round((1000 * bigWins) / bigGames) / 10 : 0,
		fourFiveStarFreshmenByTier: [1, 2, 3, 4].map(
			(tier) => starsByTier[tier] ?? 0,
		),
		strengthFit,
		postseason,
		portal: await portalStats(players),
		injured,
		scheduleLeft: (await idb.cache.collegeSchedule()).length,
	};
	return out;
};

// The transfer portal (stage 10): how many entered it this offseason, out of
// the players coming back; and the transfers on rosters this season, where
// they moved from (prestige change, all and the best 30).
const portalStats = async (players: Player[]) => {
	const prestige = new Map(
		(await idb.cache.schools.getAll()).map((s) => [s.sid, s.prestige]),
	);
	const entrants = players.filter((p) => p.recruit?.transfer).length;
	const back = players.filter((p) => !p.recruit && !p.school!.exit).length;
	const transfers = players
		.filter((p) => !p.recruit && (p.school!.from?.length ?? 0) > 0)
		.sort((a, b) => b.value - a.value);
	const delta = (p: Player) =>
		prestige.get(p.school!.sid)! - prestige.get(p.school!.from!.at(-1)!)!;
	const mean = (xs: number[]) =>
		xs.length > 0
			? Math.round((10 * xs.reduce((a, b) => a + b, 0)) / xs.length) / 10
			: 0;
	return {
		entrants,
		share: Math.round((1000 * entrants) / Math.max(1, entrants + back)) / 10,
		transfers: transfers.length,
		delta: mean(transfers.map(delta)),
		top30Delta: mean(transfers.slice(0, 30).map(delta)),
		up10: transfers.filter((p) => delta(p) >= 10).length,
		down10: transfers.filter((p) => delta(p) <= -10).length,
	};
};

export type RunOptions = {
	seasons: number;
	college: boolean;
	write: (line: object) => Promise<void> | void;
	// Memory in use now, MB.
	heapMB: () => number | undefined;
	// Database size: every store's rows as JSON (Node), or the browser's own
	// storage estimate.
	sizes: () => Promise<Record<string, unknown>>;
	// Called at each preseason (to start a profile of the last season).
	atPreseason?: (season: number, target: number) => Promise<void>;
	// Each season's college games, schools and brackets (calendar audit).
	dumpSchedule?: (season: number, dump: object) => Promise<void> | void;
	// At each draft lottery, after the snapshot: the class is complete.
	atDraftLottery?: (season: number) => Promise<void> | void;
	// After each phase's step (the integrity probe's profile of one).
	afterPhase?: (phase: number, season: number) => Promise<void> | void;
	// During the draft, before the phase ends (to make the picks: without
	// it nobody is drafted).
	atDraft?: () => Promise<void> | void;
	// Before each week of the regular season, played a week at a time then
	// (a coach's moves: coachSkillProbe.test.ts).
	beforeWeek?: () => Promise<void> | void;
};

// Every college game of a season with its day, for the calendar audit
// (tools in /mnt/project-files/college/calendar/).
const scheduleDump = async (season: number) => {
	const games = await idb.merged.games.getAll(
		{ collegeSeason: season },
		{
			map: (game: any) => ({
				gid: game.gid,
				day: game.day,
				home: game.teams[0].tid,
				away: game.teams[1].tid,
				neutral: game.neutralSite ? 1 : 0,
			}),
		},
	);
	const schools = (await idb.cache.schools.getAll()).map((s) => ({
		sid: s.sid,
		cid: s.cid,
		abbrev: s.abbrev,
		state: s.state,
		prestige: s.prestige,
	}));
	const brackets = (await getCollegeSeasonTournaments(season)).map((row) => ({
		id: `${row.college.kind}-${row.college.cid ?? row.season}`,
		kind: row.college.kind,
		cid: row.college.cid,
		rounds: row.series.map((round, r) =>
			[...round, ...(row.college.placing?.[r] ?? [])].flatMap((m) =>
				(m.gids ?? []).map((gid) => ({ gid })),
			),
		),
	}));
	return {
		season,
		games,
		schools,
		confs: g.get("collegeConfs"),
		brackets,
		rivalries: collegeRivalries(),
	};
};

export const runSeasons = async ({
	seasons: SEASONS,
	college: COLLEGE,
	write,
	heapMB,
	sizes,
	atPreseason,
	dumpSchedule,
	atDraftLottery,
	afterPhase,
	atDraft,
	beforeWeek,
}: RunOptions) => {
	const target = g.get("season") + SEASONS;
	let started = performance.now();
	const phaseSecs: Record<string, number> = {};
	let guard = 0;
	let inSeason: number | undefined;
	while (!(g.get("season") === target && g.get("phase") === PHASE.PRESEASON)) {
		guard += 1;
		if (guard > SEASONS * 60) {
			throw new Error(`stuck ${g.get("season")} ${g.get("phase")}`);
		}
		const ph = g.get("phase");
		if (ph === PHASE.PRESEASON) {
			await atPreseason?.(g.get("season"), target);
		}
		const phaseStart = performance.now();
		if (ph === PHASE.PRESEASON) {
			await phase.newPhase(PHASE.REGULAR_SEASON, conditions);
		} else if (
			ph === PHASE.REGULAR_SEASON ||
			ph === PHASE.AFTER_TRADE_DEADLINE
		) {
			if (beforeWeek) {
				await beforeWeek();
				await game.play(7, conditions);
			} else {
				await game.play(
					(await seasonCore.getDaysLeftSchedule()) + 10,
					conditions,
				);
			}
		} else if (ph === PHASE.PLAYOFFS) {
			// College rosters during the season (the season's leavers go at
			// the draft lottery, before the snapshot).
			inSeason = (await collegeLevelPlayers()).length;
			await game.play(100, conditions);
		} else if (ph === PHASE.DRAFT_LOTTERY) {
			const s = g.get("season");
			const snap: any = await snapshot(s, COLLEGE);
			snap.collegePlayersInSeason = inSeason;
			// College Hall of Fame inductees so far (hallOfFame.ts).
			snap.collegeHof = (
				await idb.merged.players.getAll({ collegeHof: true })
			).length;
			snap.secs = Math.round((performance.now() - started) / 100) / 10;
			snap.phaseSecs = { ...phaseSecs };
			snap.heapMB = heapMB();
			await idb.cache.flush();
			snap.sizes = await sizes();
			await write(snap);
			if (dumpSchedule && COLLEGE) {
				await dumpSchedule(s, await scheduleDump(s));
			}
			await atDraftLottery?.(s);
			console.log(`season ${s} ${snap.secs}s`);
			started = performance.now();
			for (const key of Object.keys(phaseSecs)) {
				delete phaseSecs[key];
			}
			await phase.newPhase(PHASE.DRAFT, conditions);
		} else if (ph === PHASE.DRAFT) {
			// The picks, as a league plays its draft (without them every
			// prospect would go to free agency undrafted).
			if (atDraft) {
				await atDraft();
			} else {
				await draft.runPicks({ type: "untilEnd" }, conditions);
			}
			await phase.newPhase(PHASE.AFTER_DRAFT, conditions);
		} else if (ph === PHASE.AFTER_DRAFT) {
			await phase.newPhase(PHASE.RESIGN_PLAYERS, conditions);
		} else if (ph === PHASE.RESIGN_PLAYERS) {
			await phase.newPhase(PHASE.FREE_AGENCY, conditions);
		} else if (ph === PHASE.FREE_AGENCY) {
			await freeAgents.play(g.get("daysLeft"), conditions);
		} else {
			throw new Error(`phase ${ph}`);
		}
		await afterPhase?.(ph, g.get("season"));
		phaseSecs[ph] =
			(phaseSecs[ph] ?? 0) +
			Math.round((performance.now() - phaseStart) / 100) / 10;
	}
};
