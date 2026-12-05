import { COLLEGE_SEASONS } from "../../../common/college.ts";
import { decodeStatsRow } from "../../../common/collegeBox.ts";
import { PLAYER } from "../../../common/constants.ts";
import type { CollegeStay, School } from "../../../common/collegeTypes.ts";
import type { Player } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { league } from "../index.ts";
import { collegeNilForPercentile } from "../college/util.ts";
import { pickDeclarers } from "./draftClass.ts";
import { PROS_PER_CLASS } from "./setup.ts";
import { checkPromises, promiseFor } from "./promises.ts";
import { nilBudgetOf } from "./athleticDirector.ts";

// STAY OR LEAVE (Alex, 2026-12-04: BBGM's re-sign screen for college)
//
// From the national title game to the portal opening (the pro playoffs),
// every returning player has a one-year NIL deal he asks for next season and
// a chance he'd come back at it: lower for players who barely played, stars
// at small programs who want a bigger stage, losing seasons and broken
// promises; underclassmen who declared for the draft only rarely come back.
// A coach pays him (his ask or more, from the athletic director's NIL
// budget, a hard limit: Alex 12-05), lets him go, or he refuses. Anyone a
// coach never pays walks into the transfer portal (Alex 12-05), as BBGM's
// unsigned players go to free agency. Computer schools pay every ask, and
// the players they lose are the ones who'd rather leave.

// Players at a school next season who aren't decided yet: everyone but
// seniors out of eligibility.
export const isReturning = (p: Player, season: number) =>
	p.tid === PLAYER.COLLEGE &&
	!!p.school &&
	p.school.exit === undefined &&
	!p.recruit &&
	p.school.year0 <= season &&
	season - p.school.year0 + 1 < COLLEGE_SEASONS;

export const collegeStayOpen = () => g.get("collegeStayOpen") !== undefined;

// A school someone coaches and isn't leaving to the computer.
export const isCoachedSchool = (s: School | undefined) =>
	!!s &&
	(g.get("collegeUserSids") ?? []).includes(s.sid) &&
	!s.recruiting?.auto;

// The athletic director's yearly NIL budget (thousands).
export { nilBudgetOf };

// How likely he is to come back if he's paid this (his ask by default).
export const willingAt = (stay: CollegeStay, offer = stay.ask) => {
	const ratio = offer / Math.max(1, stay.ask);
	const nil = ratio < 1 ? -0.6 * (1 - ratio) : 0.25 * Math.min(1, ratio - 1);
	return helpers.bound(1 - stay.risk + nil, 0.02, 0.98);
};

// --- Why he'd leave -----------------------------------------------------------

type Context = {
	season: number;
	// value rank among college players, 0 best.
	pctByPid: Map<number, number>;
	// The prestige of the school a player of a value rank belongs at.
	levelAt: (pct: number) => number;
	schools: Map<number, School>;
	winPct: Map<number, number>;
};

const loadContext = async (players: Player[]): Promise<Context> => {
	const season = g.get("season");
	const ranked = [...players].sort((a, b) => b.value - a.value);
	const pctByPid = new Map(ranked.map((p, i) => [p.pid, i / ranked.length]));
	const schoolsList = await idb.cache.schools.getAll();
	const prestiges = schoolsList.map((s) => s.prestige).sort((a, b) => b - a);
	const winPct = new Map<number, number>();
	for (const s of schoolsList) {
		const row = await idb.cache.schoolSeasons.get(`${season}-${s.sid}`);
		const gp = row ? row.won + row.lost : 0;
		winPct.set(s.sid, gp > 0 ? row!.won / gp : 0.5);
	}
	return {
		season,
		pctByPid,
		levelAt: (pct) =>
			prestiges[
				Math.min(prestiges.length - 1, Math.floor(pct * prestiges.length))
			] ?? 50,
		schools: new Map(schoolsList.map((s) => [s.sid, s])),
		winPct,
	};
};

export const seasonLineOf = async (pid: number, season: number) => {
	const row = await idb.cache.collegeStats.get(`${season}-${pid}`);
	if (!row) {
		return { gp: 0, gs: 0, mpg: 0, ppg: 0 };
	}
	const s = decodeStatsRow(row);
	return {
		gp: s.gp,
		gs: s.gs,
		mpg: s.gp > 0 ? s.min / s.gp : 0,
		ppg: s.gp > 0 ? s.pts / s.gp : 0,
	};
};

const riskFor = async (p: Player, ctx: Context) => {
	const { season } = ctx;
	const sid = p.school!.sid;
	const school = ctx.schools.get(sid);
	const prestige = school?.prestige ?? 50;
	const reasons: string[] = [];
	// Each reason and how much it adds to his chance of leaving, for the
	// page's mood (BBGM's mood components).
	const why: { text: string; risk: number }[] = [];
	let risk = 0.14;

	const line = await seasonLineOf(p.pid, season);
	// Checked when the screen opened (promises.ts).
	const broken = promiseFor(p, season)?.status === "broken";
	if (broken) {
		risk += 0.35;
		reasons.push("Broken promise");
		why.push({ text: "Upset about a broken promise", risk: 0.35 });
	}

	let minutes = 0;
	if (line.mpg < 8) {
		minutes = 0.35;
	} else if (line.mpg < 15) {
		minutes = 0.2;
	} else if (line.mpg < 22) {
		minutes = 0.06;
	}
	if (minutes >= 0.06 && !broken) {
		reasons.push("Wants minutes");
	}
	if (minutes > 0) {
		why.push({ text: "Wants more playing time", risk: minutes });
	}
	risk += minutes;

	// Good enough for a bigger program than his.
	const pct = ctx.pctByPid.get(p.pid) ?? 1;
	const gap = ctx.levelAt(pct) - prestige;
	if (gap > 12) {
		const bigger = Math.min(0.5, (gap - 12) / 70);
		risk += bigger;
		if (gap > 20) {
			reasons.push("Bigger stage");
		}
		why.push({ text: "Wants a bigger stage", risk: bigger });
	}

	if ((ctx.winPct.get(sid) ?? 0.5) < 0.4) {
		risk += 0.08;
		reasons.push("Losing");
		why.push({ text: "Unhappy with the team's performance", risk: 0.08 });
	}
	return {
		risk: helpers.bound(risk * g.get("collegePortalRate"), 0, 0.95),
		reasons,
		why,
	};
};

const askFor = (p: Player, ctx: Context) => {
	const pct = ctx.pctByPid.get(p.pid) ?? 1;
	return Math.max(
		5,
		Math.round((collegeNilForPercentile(pct) * g.get("collegeNilScale")) / 5) *
			5,
	);
};

// A declared underclassman's chance of coming back, by where he ranks among
// the declared (the best are gone).
const declaredRisk = (rank: number) =>
	rank < 15 ? 0.97 : rank < 30 ? 0.85 : 0.6;

const makeStay = async (
	p: Player,
	ctx: Context,
	declaredRank: number | undefined,
): Promise<CollegeStay> => {
	const ask = askFor(p, ctx);
	if (declaredRank !== undefined) {
		return {
			season: ctx.season,
			ask,
			risk: declaredRisk(declaredRank),
			reasons: ["Declared for the draft"],
			why: [
				{ text: "Declared for the draft", risk: declaredRisk(declaredRank) },
			],
			roll: Math.random(),
			declared: true,
		};
	}
	const { risk, reasons, why } = await riskFor(p, ctx);
	return {
		season: ctx.season,
		ask,
		risk,
		reasons,
		why,
		roll: Math.random(),
	};
};

const returningPlayers = async (season: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)).filter(
		(p) => isReturning(p, season),
	);

const allCollegePlayers = async (season: number) =>
	(await idb.cache.players.indexGetAll("playersByTid", PLAYER.COLLEGE)).filter(
		(p) =>
			p.school &&
			p.school.exit === undefined &&
			!p.recruit &&
			p.school.year0 <= season,
	);

// --- The screen opens -----------------------------------------------------------

// The national title game is over (the pro playoffs start): the declarers
// are known, and every coached school's returning players have their asks.
// Computer schools' players are worked out when the portal opens.
export const openStayOrLeave = async () => {
	const season = g.get("season");
	if (g.get("collegeStayOpen") === season) {
		return;
	}
	await checkPromises(season);
	const returning = await returningPlayers(season);
	if (returning.length === 0) {
		return;
	}
	const ctx = await loadContext(await allCollegePlayers(season));
	const declared = pickDeclarers(
		returning.map((p) => ({ p, year: season - p.school!.year0 + 1 })),
		PROS_PER_CLASS(),
	).sort((a, b) => b.value - a.value);
	const declaredRank = new Map(declared.map((p, i) => [p.pid, i]));
	for (const p of returning) {
		const rank = declaredRank.get(p.pid);
		const coached = isCoachedSchool(ctx.schools.get(p.school!.sid));
		if (rank !== undefined || coached) {
			p.stay = await makeStay(p, ctx, rank);
			await idb.cache.players.put(p);
		}
	}
	await league.setGameAttributes({ collegeStayOpen: season });
};

// Someone starts coaching a school while the screen is open: its players'
// asks.
export const openStayFor = async (sid: number) => {
	const season = g.get("season");
	if (g.get("collegeStayOpen") !== season) {
		return;
	}
	const ctx = await loadContext(await allCollegePlayers(season));
	for (const p of await returningPlayers(season)) {
		if (p.school!.sid === sid && !p.stay) {
			p.stay = await makeStay(p, ctx, undefined);
			await idb.cache.players.put(p);
		}
	}
};

// --- NIL committed for next season -------------------------------------------

// A school's NIL for next season so far: returners it has paid (or, once the
// screen has closed, everyone on its roster next season), signed recruits,
// and the offers it has out to recruits and transfers.
export const nilCommitted = async (sid: number) => {
	const season = g.get("season");
	const open = collegeStayOpen();
	let total = 0;
	for (const p of await idb.cache.players.indexGetAll(
		"playersByTid",
		PLAYER.COLLEGE,
	)) {
		if (p.recruit) {
			const c = p.recruit.coached?.[sid];
			if (c?.offer !== undefined) {
				total += c.offer;
			}
			continue;
		}
		if (p.school?.sid !== sid || p.school.exit !== undefined) {
			continue;
		}
		if (p.school.year0 > season) {
			// Signed out of high school for next season.
			total += p.school.nil ?? 0;
		} else if (open) {
			if (p.stay?.answer === "yes") {
				total += p.stay.offer ?? p.stay.ask;
			}
		} else if (g.get("collegePortalRound") !== undefined) {
			// The screen has closed and this is his deal for next season.
			total += p.school.nil ?? 0;
		}
	}
	return total;
};

// --- The coach's moves ---------------------------------------------------------

export type CollegeStayAction =
	| { type: "pay"; pid: number; nil: number }
	| { type: "walk"; pid: number }
	| { type: "payAll" };

const pay = (p: Player, nil: number) => {
	const stay = p.stay!;
	stay.offer = nil;
	delete stay.walk;
	stay.answer = stay.roll < willingAt(stay, nil) ? "yes" : "no";
	return stay.answer;
};

export const collegeStayAction = async (
	action: CollegeStayAction,
): Promise<{ error?: string; agreed?: number; refused?: number }> => {
	const sid = g.get("userSid");
	const s = sid === undefined ? undefined : await idb.cache.schools.get(sid);
	if (sid === undefined || !s) {
		return { error: "Pick the school you coach first." };
	}
	const season = g.get("season");
	if (g.get("collegeStayOpen") !== season) {
		return { error: "The transfer portal is already open." };
	}
	const room = nilBudgetOf(s) - (await nilCommitted(sid));

	if (action.type === "payAll") {
		const players = (await returningPlayers(season))
			.filter((p) => p.school!.sid === sid && p.stay && !p.stay.answer)
			.sort((a, b) => b.value - a.value);
		let left = room;
		let agreed = 0;
		let refused = 0;
		for (const p of players) {
			const nil = p.stay!.ask;
			if (nil > left) {
				continue;
			}
			if (pay(p, nil) === "yes") {
				agreed += 1;
				left -= nil;
			} else {
				refused += 1;
			}
			await idb.cache.players.put(p);
		}
		return { agreed, refused };
	}

	const p = await idb.cache.players.get(action.pid);
	if (!p || !p.stay || p.school?.sid !== sid || !isReturning(p, season)) {
		return { error: "He isn't one of your returning players." };
	}
	if (p.stay.answer === "yes") {
		return { error: "He's already agreed to come back." };
	}
	if (action.type === "walk") {
		p.stay.walk = true;
		delete p.stay.offer;
		delete p.stay.answer;
	} else {
		const nil = Math.max(0, Math.round(action.nil));
		if (nil > room) {
			return { error: "That's more NIL than you have left." };
		}
		if (p.stay.answer === "no" && nil <= (p.stay.offer ?? 0)) {
			return { error: "He already turned that down." };
		}
		pay(p, nil);
	}
	await idb.cache.players.put(p);
	return {};
};

// --- The portal opens ------------------------------------------------------------

// Who comes back, who leaves for the draft and who enters the portal, when
// the college season ends (collegeSeasonEnd). Players without a decision
// (computer schools) are worked out now: paid their ask, they leave with
// their chance of leaving. Those who stay get their deal for next season.
export const resolveStayOrLeave = async () => {
	const season = g.get("season");
	await checkPromises(season);
	const returning = await returningPlayers(season);
	const ctx = await loadContext(await allCollegePlayers(season));
	// A screen that never opened this season (the college level arrived
	// after the national title game): the declarers now.
	const screenOpened = g.get("collegeStayOpen") === season;
	const declaredNow = screenOpened
		? new Set<number>()
		: new Set(
				pickDeclarers(
					returning.map((p) => ({ p, year: season - p.school!.year0 + 1 })),
					PROS_PER_CLASS(),
				).map((p) => p.pid),
			);

	const declared: Player[] = [];
	const portal: Player[] = [];
	for (const p of returning) {
		const school = ctx.schools.get(p.school!.sid);
		const coached = isCoachedSchool(school);
		let stay = p.stay?.season === season ? p.stay : undefined;
		if (!stay) {
			stay = await makeStay(p, ctx, declaredNow.has(p.pid) ? 99 : undefined);
		}
		let back: boolean;
		let nil = stay.ask;
		if (coached) {
			back = stay.answer === "yes";
			nil = stay.offer ?? stay.ask;
		} else if (stay.declared) {
			back = false;
		} else {
			back = stay.roll < willingAt(stay);
		}
		delete p.stay;
		if (back) {
			p.school!.nil = nil;
		} else if (stay.declared) {
			declared.push(p);
		} else {
			portal.push(p);
		}
		await idb.cache.players.put(p);
	}
	await league.setGameAttributes({ collegeStayOpen: undefined });
	return { declared, portal };
};
