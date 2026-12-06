import { placeCollegePlayer } from "./players.ts";
import { leaveSchoolLineup } from "./lineup.ts";
import { homeState } from "../../../common/college.ts";
import {
	RECRUIT_WANTS,
	type Recruit,
	type RecruitWant,
	type School,
} from "../../../common/collegeTypes.ts";
import type { Player } from "../../../common/types.ts";
import { realGauss } from "../../../common/random.ts";
import { last } from "../../../common/utils.ts";
import { idb } from "../../db/index.ts";
import { g, helpers } from "../../util/index.ts";
import { league, player } from "../index.ts";
import { collegeNilForPercentile, starsForRank } from "../college/util.ts";
import { gamma } from "../college/profile.ts";
import { drawDeathYear } from "./deaths.ts";
import { pickWeighted, ROSTER_SIZE } from "./setup.ts";
import {
	addDigest,
	boardWeek,
	fitFor,
	interestIn,
	loadSchoolCtxs,
	MAX_TARGETS,
	onRosterNextSeason,
	ROSTER_MAX,
	rosterCounts,
	signLeftovers,
	signRecruit,
	type BoardRules,
	type SchoolCtx,
} from "./recruiting.ts";
import { nilBudgetOf, nilCommitted } from "./stay.ts";
import { collegeLevelPlayers } from "./players.ts";

// THE TRANSFER PORTAL (stage 10)
//
// The players who don't come back (stay.ts) enter the portal when the college
// season ends (the pro draft lottery). Each is recruited like a high school
// senior (recruiting.ts: fit, the work a school puts in, its NIL offer and a
// promise), by schools at the level his play says he belongs at: a star at a
// small program draws bigger ones, a bench player at a big program smaller
// ones. Coaches keep a portal list of their own, High/Medium/Low like their
// recruiting list. It runs in four rounds over the pro offseason (the draft,
// after it, re-signing, free agency), each a few weeks of recruiting, and
// closes at the preseason: commits join their new schools, the rest go where
// there's room, and anyone left over leaves college basketball. Then the
// high school seniors still unsigned find their spots (signLeftovers).

export const PORTAL_ROUNDS = 4;
export const WEEKS_PER_ROUND = 3;
export const PORTAL_LAST_WEEK = PORTAL_ROUNDS * WEEKS_PER_ROUND;

export const portalOpen = () => g.get("collegePortalRound") !== undefined;

// The week a portal round ends on (the interest a computer school's work
// adds up to, as in recruiting).
export const portalWeek = (round = g.get("collegePortalRound") ?? 0) =>
	round * WEEKS_PER_ROUND;

// This offseason's portal players.
export const getPortal = async () =>
	(await collegeLevelPlayers()).filter(
		(p) => p.recruit?.transfer !== undefined,
	);

// A transfer cares about playing time and NIL more than a high schooler.
const genTransferWants = (stars: number) => {
	const alpha: Record<RecruitWant, number> = {
		prestige: 0.6 + 0.12 * stars,
		winning: 0.9,
		home: 0.5,
		playingTime: 1.6,
		nil: 0.9 + 0.1 * stars,
	};
	const raw = RECRUIT_WANTS.map((key) => gamma(alpha[key]));
	const total = raw.reduce((a, b) => a + b, 0);
	const wants = {} as Record<RecruitWant, number>;
	for (const [i, key] of RECRUIT_WANTS.entries()) {
		wants[key] = Math.round((raw[i]! / total) * 1000) / 1000;
	}
	return wants;
};

// How close a school's prestige is to the level he belongs at.
const levelWeight = (prestige: number, level: number) =>
	Math.exp(-Math.abs(prestige - level) / 8);

// Left college basketball without reaching the pros: retired, his death year
// drawn now (deaths.ts), like a senior who wasn't drafted.
export const leaveCollege = async (
	p: Player,
	exit: "graduated" | "quit",
	lastSeason: number,
) => {
	const school = p.school
		? await idb.cache.schools.get(p.school.sid)
		: undefined;
	p.school!.exit = exit;
	p.college = school?.name ?? "";
	p.draft.year = lastSeason;
	p.school!.deathYear = drawDeathYear(p.born.year, lastSeason);
	delete p.recruit;
	delete p.stay;
	await player.retire(p, undefined, { logRetiredEvent: false });
	await idb.cache.players.put(p);
};

// --- The portal opens -----------------------------------------------------------

export const openPortal = async (entrants: Player[]) => {
	const season = g.get("season");
	const { schools, ctxs } = await loadSchoolCtxs(true);
	if (schools.length === 0) {
		return;
	}

	// Where each ranks among everyone in college next season, and the level
	// of program that goes with it.
	const everyone = [
		...entrants,
		...(await collegeLevelPlayers()).filter(
			(p) => onRosterNextSeason(p) && p.school!.year0 <= season,
		),
	].sort((a, b) => b.value - a.value);
	const pctByPid = new Map(
		everyone.map((p, i) => [p.pid, i / everyone.length]),
	);
	const prestiges = schools.map((s) => s.prestige).sort((a, b) => b - a);
	const levelAt = (pct: number) =>
		prestiges[
			Math.min(prestiges.length - 1, Math.floor(pct * prestiges.length))
		]!;

	const ranked = [...entrants].sort((a, b) => b.value - a.value);
	const ctxList = [...ctxs.values()];
	const openLeft = new Map(ctxList.map((s) => [s.sid, s.open]));
	const nilScale = g.get("collegeNilScale");

	for (const [i, p] of ranked.entries()) {
		const fromSid = p.school!.sid;
		const pct = pctByPid.get(p.pid) ?? 1;
		const level = levelAt(pct);
		const rank = i + 1;
		const stars = starsForRank(rank, ranked.length);
		const state = homeState(p.born.loc);
		const ovr = last(p.ratings).ovr;
		const wants = genTransferWants(stars);

		const pool = ctxList.filter((s) => s.sid !== fromSid);
		const openNow = pool.filter((s) => openLeft.get(s.sid)! > 0);
		const picked: SchoolCtx[] = [];
		if (openNow.length > 0) {
			const baseline = pickWeighted(openNow, (s) =>
				levelWeight(s.prestige, level),
			);
			openLeft.set(baseline.sid, openLeft.get(baseline.sid)! - 1);
			picked.push(baseline);
		}
		const n = stars >= 4 ? 4 : 3;
		let rest = pool.filter((s) => s.open > 0 && !picked.includes(s));
		for (let j = 0; j < n && rest.length > 0; j++) {
			const s = pickWeighted(
				rest,
				(s2) =>
					levelWeight(s2.prestige, level) *
					(state !== undefined && s2.state === state ? 3 : 1),
			);
			picked.push(s);
			rest = rest.filter((s2) => s2 !== s);
		}

		const readyRound = helpers.bound(
			Math.round(realGauss(stars >= 4 ? 3 : 1.8, 0.9)),
			1,
			PORTAL_ROUNDS,
		);
		const rec: Recruit = {
			season,
			rank,
			stars,
			wants,
			ask: Math.max(
				5,
				Math.round((collegeNilForPercentile(pct) * nilScale) / 5) * 5,
			),
			fuzz: Math.round(helpers.bound(realGauss(0, 2), -5, 5) * 10) / 10,
			ready: readyRound * WEEKS_PER_ROUND,
			suitors: picked.map((s) => ({
				sid: s.sid,
				fit:
					Math.round((fitFor(wants, state, ovr, s) + realGauss(0, 6)) * 10) /
					10,
				rate: Math.round(Math.max(0.4, realGauss(1, 0.3)) * 100) / 100,
			})),
			transfer: { fromSid },
		};
		p.recruit = rec;
		// Off his school's roster, in the portal, his place in its lineup
		// and his minutes left behind.
		leaveSchoolLineup(p);
		placeCollegePlayer(p);
		await idb.cache.players.put(p);
	}

	// Coached schools: who left them, and a starting list of the transfers
	// they're already in on.
	for (const s of schools) {
		const ctx = ctxs.get(s.sid)!;
		if (!ctx.coached) {
			continue;
		}
		const left = ranked.filter((p) => p.recruit!.transfer!.fromSid === s.sid);
		const targets = ranked
			.filter((p) => p.recruit!.suitors.some((x) => x.sid === s.sid))
			.slice(0, Math.min(MAX_TARGETS, ctx.open * 2 + 2));
		for (const p of targets) {
			p.recruit!.coached = {
				...p.recruit!.coached,
				[s.sid]: { effort: 0, scout: 0 },
			};
			await idb.cache.players.put(p);
		}
		s.portal = {
			season,
			targets: targets.map((p) => ({ pid: p.pid, priority: 2 })),
			auto: s.recruiting?.auto,
			digest: [],
		};
		addDigest(s.portal, 0, [
			left.length > 0
				? `The portal is open. Leaving you: ${left
						.map((p) => `${p.firstName} ${p.lastName}`)
						.join(", ")}.`
				: "The portal is open. Nobody left you.",
		]);
		await idb.cache.schools.put(s);
	}
	await league.setGameAttributes({ collegePortalRound: 0 });
};

// A school someone starts coaching while the portal is open.
export const startPortalListMidway = async (sid: number) => {
	if (!portalOpen()) {
		return;
	}
	const s = await idb.cache.schools.get(sid);
	const portal = await getPortal();
	if (!s || portal.length === 0) {
		return;
	}
	const season = portal[0]!.recruit!.season;
	if (s.portal?.season === season) {
		return;
	}
	const targets = portal
		.filter(
			(p) =>
				p.recruit!.committed === undefined &&
				p.recruit!.suitors.some((x) => x.sid === sid),
		)
		.sort((a, b) => a.recruit!.rank - b.recruit!.rank)
		.slice(0, MAX_TARGETS);
	for (const p of targets) {
		p.recruit!.coached = {
			...p.recruit!.coached,
			[sid]: p.recruit!.coached?.[sid] ?? { effort: 0, scout: 0 },
		};
		await idb.cache.players.put(p);
	}
	s.portal = {
		season,
		targets: targets.map((p) => ({ pid: p.pid, priority: 2 })),
		auto: s.recruiting?.auto,
		digest: [],
	};
	await idb.cache.schools.put(s);
};

// --- The rounds -----------------------------------------------------------------

// The next round (each pro offseason phase): a few weeks of recruiting.
export const portalTick = async () => {
	const done = g.get("collegePortalRound");
	if (done === undefined || done >= PORTAL_ROUNDS) {
		return;
	}
	const portal = await getPortal();
	const round = done + 1;
	if (portal.length > 0) {
		await boardWeek({
			players: portal,
			listOf: (s: School) => s.portal,
			season: portal[0]!.recruit!.season,
			week: portalWeek(round),
			lastWeek: PORTAL_LAST_WEEK,
			weeks: WEEKS_PER_ROUND,
			cpuVisits: false,
		});
	}
	await league.setGameAttributes({ collegePortalRound: round });
};

// --- The portal closes (the preseason) ----------------------------------------

export const closePortal = async () => {
	if (!portalOpen()) {
		return;
	}
	while ((g.get("collegePortalRound") ?? PORTAL_ROUNDS) < PORTAL_ROUNDS) {
		await portalTick();
	}
	// The season that just ended (it's the preseason of the next one now).
	const lastSeason = g.get("season") - 1;
	const portal = (await getPortal()).sort((a, b) => b.value - a.value);
	const { schools, ctxs } = await loadSchoolCtxs(true);
	const roster = await rosterCounts(lastSeason);
	const joined = new Map<number, Player[]>();
	const join = async (p: Player, sid: number) => {
		await signRecruit(p, sid, p.school!.year0, ctxs.get(sid));
		roster.set(sid, (roster.get(sid) ?? 0) + 1);
		const list = joined.get(sid) ?? [];
		list.push(p);
		joined.set(sid, list);
	};

	const left: Player[] = [];
	for (const p of portal) {
		const sid = p.recruit!.committed;
		if (sid !== undefined && (roster.get(sid) ?? 0) < ROSTER_MAX) {
			await join(p, sid);
		} else {
			left.push(p);
		}
	}
	const week = PORTAL_LAST_WEEK;
	const ctxList = [...ctxs.values()];
	const room = (sid: number) => (roster.get(sid) ?? 0) < ROSTER_SIZE;
	let quit = 0;
	for (const p of left) {
		const rec = p.recruit!;
		const best = rec.suitors
			.filter((x) => {
				const ctx = ctxs.get(x.sid);
				return (
					room(x.sid) &&
					(!ctx?.coached || rec.coached?.[x.sid]?.offer !== undefined)
				);
			})
			.sort(
				(a, b) =>
					interestIn(rec, b, week, ctxs.get(b.sid)) -
					interestIn(rec, a, week, ctxs.get(a.sid)),
			)[0];
		let sid = best?.sid;
		if (sid === undefined) {
			// Anywhere around his level with a spot, the computer schools.
			const level = ctxs.get(rec.suitors[0]?.sid ?? -1)?.prestige ?? 30;
			const open = ctxList.filter(
				(s) => room(s.sid) && !s.coached && s.sid !== rec.transfer!.fromSid,
			);
			if (open.length > 0) {
				sid = pickWeighted(open, (s) => levelWeight(s.prestige, level)).sid;
			}
		}
		if (sid === undefined) {
			quit += 1;
			await leaveCollege(p, "quit", lastSeason);
			continue;
		}
		await join(p, sid);
	}

	for (const s of schools) {
		if (!ctxs.get(s.sid)!.coached || !s.portal) {
			continue;
		}
		const list = joined.get(s.sid) ?? [];
		addDigest(s.portal, PORTAL_LAST_WEEK + 1, [
			list.length > 0
				? `The portal closed: ${list.length} joined you (${list
						.map((p) => `${p.firstName} ${p.lastName}`)
						.join(", ")}).`
				: "The portal closed: nobody joined you.",
		]);
		await idb.cache.schools.put(s);
	}
	await league.setGameAttributes({ collegePortalRound: undefined });
	await signLeftovers(lastSeason);
	return { joined: portal.length - quit, quit };
};

// --- The coach's moves ---------------------------------------------------------

export const portalRules = (): BoardRules => ({
	listOf: (s) => s.portal,
	setList: (s, rs) => {
		s.portal = rs;
	},
	isOn: (rec) => rec.transfer !== undefined,
	players: getPortal,
	week: portalOpen() ? portalWeek() : undefined,
	overText: "The transfer portal is closed.",
	nilRoom: async (s, current) =>
		nilBudgetOf(s) - (await nilCommitted(s.sid)) + current,
	nilText: "That's more NIL than you have left.",
	visitWeek: (week) => week + WEEKS_PER_ROUND,
});
