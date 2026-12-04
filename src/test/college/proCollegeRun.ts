import { PHASE, PLAYER } from "../../common/constants.ts";
import {
	league,
	phase,
	game,
	season as seasonCore,
	freeAgents,
} from "../../worker/core/index.ts";
import { idb } from "../../worker/db/index.ts";
import { g, helpers } from "../../worker/util/index.ts";
import { getDefaultSettings } from "../../worker/views/newLeague.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import { last } from "../../common/utils.ts";
import { enableCollegeLevel } from "../../worker/core/collegeLevel/index.ts";
import type { Conditions } from "../../common/types.ts";
import { decodeStatsRow } from "../../common/collegeBox.ts";

// The pro + college probe's league and seasons, shared by the Node probe
// (fake-indexeddb, proCollegeProbe.test.ts) and the browser one (real
// IndexedDB, proCollegeProbe.check.browser.ts).

// A page's id when the probe has the college games' second worker on
// (the browser probe), as a sim started from a page has.
export const conditions = {} as Conditions;

export const createLeague = async (lid: number, COLLEGE: boolean) => {
	idb.cache.stopAutoFlush();
	const settings: Record<string, unknown> =
		helpers.deepCopy(getDefaultSettings());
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
	return {
		draft: {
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
		},
		pro: {
			ovr: [
				proOvrs[0],
				pct(proOvrs, 0.05),
				pct(proOvrs, 0.25),
				pct(proOvrs, 0.5),
			],
			top8: Math.round((10 * top8) / byTeam.size) / 10,
		},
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
	const schoolSeasons = (await idb.cache.schoolSeasons.getAll()).filter(
		(ss) => ss.season === seasonNum,
	);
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
	const players = (
		await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
	).filter((p) => p.school && p.school.year0 <= seasonNum);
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
	for (const s of await idb.cache.schools.getAll()) {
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
	for (const game of await idb.cache.collegeGames.getAll()) {
		if (game.season !== seasonNum) {
			continue;
		}
		const tw = tierOf.get(game.won.sid)!;
		const tl = tierOf.get(game.lost.sid)!;
		if (Math.abs(tw - tl) >= 2) {
			bigGames += 1;
			if (tw < tl) {
				bigWins += 1;
			}
		}
	}
	const meanOf = (xs: number[] = []) =>
		Math.round((10 * xs.reduce((a, b) => a + b, 0)) / Math.max(1, xs.length)) /
		10;
	const ovrs = players.map((p) => p.ratings.at(-1)!.ovr).sort((a, b) => b - a);
	const statsRows = (await idb.cache.collegeStats.getAll()).filter(
		(row) => row.season === seasonNum,
	);
	const tot = { fg: 0, fga: 0, tp: 0, tpa: 0, ft: 0, fta: 0, pts: 0 };
	const rows = statsRows.map(decodeStatsRow);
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
		bigBeatsSmall:
			bigGames > 0 ? Math.round((1000 * bigWins) / bigGames) / 10 : 0,
		fourFiveStarFreshmenByTier: [1, 2, 3, 4].map(
			(tier) => starsByTier[tier] ?? 0,
		),
		injured,
		scheduleLeft: (await idb.cache.collegeSchedule.getAll()).length,
	};
	return out;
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
};

export const runSeasons = async ({
	seasons: SEASONS,
	college: COLLEGE,
	write,
	heapMB,
	sizes,
	atPreseason,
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
			await game.play(
				(await seasonCore.getDaysLeftSchedule()) + 10,
				conditions,
			);
		} else if (ph === PHASE.PLAYOFFS) {
			// College rosters during the season (the season's leavers go at
			// the draft lottery, before the snapshot).
			inSeason = (
				await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)
			).length;
			await game.play(100, conditions);
		} else if (ph === PHASE.DRAFT_LOTTERY) {
			const s = g.get("season");
			const snap: any = await snapshot(s, COLLEGE);
			snap.collegePlayersInSeason = inSeason;
			snap.secs = Math.round((performance.now() - started) / 100) / 10;
			snap.phaseSecs = { ...phaseSecs };
			snap.heapMB = heapMB();
			await idb.cache.flush();
			snap.sizes = await sizes();
			await write(snap);
			console.log(`season ${s} ${snap.secs}s`);
			started = performance.now();
			for (const key of Object.keys(phaseSecs)) {
				delete phaseSecs[key];
			}
			await phase.newPhase(PHASE.DRAFT, conditions);
		} else if (ph === PHASE.DRAFT) {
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
		phaseSecs[ph] =
			(phaseSecs[ph] ?? 0) +
			Math.round((performance.now() - phaseStart) / 100) / 10;
	}
};
