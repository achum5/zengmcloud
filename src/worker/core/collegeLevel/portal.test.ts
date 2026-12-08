import { assert, beforeEach, test } from "vitest";
import { putCollegeLine } from "../../../test/college/collegeLines.ts";
import { PLAYER } from "../../../common/constants.ts";
import {
	COLLEGE_SEASONS,
	isCollegeEvent,
	isSchoolTid,
	schoolTid,
} from "../../../common/college.ts";
import { COLLEGE_BOX_STATS } from "../../../common/collegeTypes.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { formatEventText } from "../../util/formatEventText.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import type { Player } from "../../../common/types.ts";
import { genRosters, makeSchools, ROSTER_SIZE } from "./setup.ts";
import { ROSTER_MAX, rosterCounts } from "./recruiting.ts";
import {
	collegeStayAction,
	isReturning,
	nilBudgetOf,
	nilCommitted,
	openStayOrLeave,
	resolveStayOrLeave,
	rosterStayOdds,
	stayBack,
	willingAt,
} from "./stay.ts";
import {
	closePortal,
	getPortal,
	openPortal,
	PORTAL_ROUNDS,
	portalTick,
} from "./portal.ts";
import { collegeBoardAction } from "./actions.ts";
import { collegeLevelPlayers } from "./players.ts";

// Stay or leave and the transfer portal: about a third of returning
// players leave, the stars at small programs most of all; a coach pays,
// lets go, or is refused, within the NIL budget; unpaid players walk; the
// portal moves good players up and everyone finds a spot or leaves.

const SEASON = 2026;
const NUM_SCHOOLS = 80;

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(11);
	return () => {
		Math.random = realRandom;
	};
});

const setUp = async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	const { schools: all } = makeSchools();
	const schools = all
		.sort((a, b) => b.prestige - a.prestige)
		.filter((_, i) => i % Math.floor(all.length / NUM_SCHOOLS) === 0)
		.slice(0, NUM_SCHOOLS);
	await resetCache({});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	const players = await genRosters(schools);
	for (const p of players) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
	// A season played: the best eight on each roster get the minutes.
	const bySid = Map.groupBy(
		(await collegeLevelPlayers()).filter((p) => p.school),
		(p) => p.school!.sid,
	);
	for (const [sid, roster] of bySid) {
		roster.sort((a, b) => b.value - a.value);
		for (const [i, p] of roster.entries()) {
			const gp = 30;
			const min = i < 5 ? 30 : i < 8 ? 18 : 4;
			const stats = COLLEGE_BOX_STATS.map((key) =>
				key === "min"
					? min * gp
					: key === "gs"
						? i < 5
							? gp
							: 0
						: key === "pts"
							? Math.round(min * 0.45 * gp)
							: 0,
			);
			await putCollegeLine({
				pid: p.pid,
				sid,
				season: SEASON,
				values: {
					gp,
					...Object.fromEntries(
						COLLEGE_BOX_STATS.map((key, j) => [key, stats[j] ?? 0]),
					),
				},
			});
		}
	}
	return schools;
};

// The college season ending, as collegeSeasonEnd does it (without the draft
// and the high school class).
const seasonEnd = async () => {
	for (const p of await collegeLevelPlayers()) {
		if (p.school && SEASON - p.school.year0 + 1 >= 4) {
			p.school.exit = "graduated";
			p.tid = PLAYER.RETIRED;
			await idb.cache.players.put(p);
		}
	}
	const out = await resolveStayOrLeave();
	for (const p of out.declared) {
		p.tid = PLAYER.UNDRAFTED;
		p.school!.exit = "draft";
		await idb.cache.players.put(p);
	}
	await openPortal(out.portal, out.why);
	return out;
};

test(
	"computer schools: a third leave, breakouts move up",
	{ timeout: 120_000 },
	async () => {
		const schools = await setUp();
		const returningBefore = (await collegeLevelPlayers()).filter((p) =>
			isReturning(p, SEASON),
		);

		await openStayOrLeave();
		assert.strictEqual(g.get("collegeStayOpen"), SEASON);
		const { portal } = await seasonEnd();
		assert.isUndefined(g.get("collegeStayOpen"));
		const share = portal.length / returningBefore.length;
		console.log("portal share", share);
		// 0.19-0.23 from seed to seed here (80 schools); a whole league's
		// transfers are steady (proCollegeProbe portal).
		assert.isAbove(share, 0.18);
		assert.isBelow(share, 0.5);
		assert.strictEqual(g.get("collegePortalRound"), 0);
		assert.lengthOf(await getPortal(), portal.length);

		const prestigeOf = new Map(schools.map((s) => [s.sid, s.prestige]));
		const fromSid = new Map(portal.map((p) => [p.pid, p.school!.sid]));
		const fromPrestige = new Map(
			portal.map((p) => [p.pid, prestigeOf.get(p.school!.sid)!]),
		);
		const best = [...portal].sort((a, b) => b.value - a.value);
		const top = best.slice(0, Math.round(best.length / 6));
		const bottom = best.slice(-Math.round(best.length / 3));

		for (let i = 0; i < PORTAL_ROUNDS; i++) {
			await portalTick();
		}
		assert.strictEqual(g.get("collegePortalRound"), PORTAL_ROUNDS);
		g.setWithoutSavingToDB("season", SEASON + 1);
		await closePortal();
		assert.isUndefined(g.get("collegePortalRound"));
		assert.lengthOf(await getPortal(), 0);

		const moved = async (list: Player[]) => {
			let total = 0;
			let n = 0;
			for (const x of list) {
				const p = (await idb.cache.players.get(x.pid))!;
				if (isSchoolTid(p.tid)) {
					assert.strictEqual(p.tid, schoolTid(p.school!.sid));
					assert.include(p.school!.from ?? [], fromSid.get(x.pid));
					// His trip through the portal, kept on him.
					const kept = p.recruitments!.at(-1)!;
					assert.strictEqual(kept.season, SEASON);
					assert.strictEqual(kept.transfer!.fromSid, fromSid.get(x.pid));
					assert.strictEqual(kept.sid, p.school!.sid);
					assert.isAbove(kept.schools.length, 0);
					total += prestigeOf.get(p.school!.sid)! - fromPrestige.get(x.pid)!;
					n += 1;
				}
			}
			return total / Math.max(1, n);
		};
		// The best transfers go up, the bench players about level (within a
		// point or so either way from seed to seed).
		assert.isAbove(await moved(top), 5);
		assert.isBelow(await moved(bottom), 2);

		const roster = await rosterCounts(SEASON);
		for (const [sid, n] of roster) {
			assert.isAtMost(n, ROSTER_MAX, `school ${sid}`);
		}

		// Each transfer in the schools' Transactions, a signing as the pros'
		// ("freeAgent"): the new school's and the old one's.
		const events = await idb.cache.events.getAll();
		const transfers = events.filter(
			(e) => e.type === "freeAgent" && e.tids.length === 2,
		);
		assert.isAbove(transfers.length, 0);
		assert.isAtMost(transfers.length, portal.length);
		for (const e of transfers) {
			const p = (await idb.cache.players.get(e.pids![0]!))!;
			assert.deepEqual(e.tids, [
				schoolTid(p.school!.sid),
				schoolTid(fromSid.get(p.pid)!),
			]);
		}
		const text = await formatEventText(transfers[0]!);
		assert.include(text, ", a transfer from the ");
		assert.isTrue(events.every((e) => isCollegeEvent(e)));
	},
);

test(
	"a coach pays, lets go, is refused, and unpaid players walk",
	{ timeout: 120_000 },
	async () => {
		const schools = await setUp();
		const small = schools.at(-1)!;
		await collegeBoardAction({ type: "coach", sid: small.sid });
		await openStayOrLeave();

		const mine = (await collegeLevelPlayers()).filter(
			(p) => p.school?.sid === small.sid && isReturning(p, SEASON),
		);
		assert.isAbove(mine.length, 3);
		for (const p of mine) {
			assert.isDefined(p.stay);
		}

		const budget = nilBudgetOf(small);
		assert.isDefined(
			(
				await collegeStayAction({
					type: "pay",
					pid: mine[0]!.pid,
					nil: budget + 1,
				})
			).error,
			"over the budget",
		);

		// Paid: he comes back if he's willing at that price. (Not those
		// declared for the draft, who answer at the deadline: below.)
		const undeclared = mine
			.filter((p) => !p.stay!.draft && SEASON - p.school!.year0 + 1 < 4)
			.sort((x, y) => y.value - x.value);
		const [a, b] = undeclared;
		const rest = mine.filter((p) => p !== a && p !== b);
		// (Twice his ask, or all that's left if that's less.)
		const pay = Math.min(
			a!.stay!.ask * 2,
			budget - (await nilCommitted(small.sid)),
		);
		assert.isUndefined(
			(
				await collegeStayAction({
					type: "pay",
					pid: a!.pid,
					nil: pay,
				})
			).error,
		);
		const aAfter = (await idb.cache.players.get(a!.pid))!.stay!;
		assert.strictEqual(
			aAfter.answer,
			aAfter.roll < willingAt(aAfter, pay) ? "yes" : "no",
		);
		if (aAfter.answer === "yes") {
			assert.strictEqual(await nilCommitted(small.sid), aAfter.offer);
		}
		await collegeStayAction({ type: "walk", pid: b!.pid });
		// Everyone else but one (who didn't declare for the draft: a declared
		// player not paid goes if he stays in; and not one seasonEnd below
		// graduates).
		const unpaid = rest.splice(
			rest.findLastIndex(
				(p) => !p.stay!.declared && SEASON - p.school!.year0 + 1 < 4,
			),
			1,
		)[0]!;
		const paid = await collegeStayAction({ type: "payAll" });
		assert.isUndefined(paid.error);
		const unpaidNow = (await idb.cache.players.get(unpaid.pid))!;
		unpaidNow.stay!.answer = undefined;
		unpaidNow.stay!.offer = undefined;
		await idb.cache.players.put(unpaidNow);

		const answers = new Map<number, string | undefined>();
		for (const p of mine) {
			answers.set(p.pid, (await idb.cache.players.get(p.pid))!.stay!.answer);
		}
		const { portal } = await seasonEnd();
		const inPortal = new Set(portal.map((p) => p.pid));
		assert.isTrue(inPortal.has(b!.pid), "let go");
		assert.isTrue(inPortal.has(unpaid.pid), "never paid: walks");
		for (const p of mine) {
			const answer = answers.get(p.pid);
			const now = (await idb.cache.players.get(p.pid))!;
			if (answer === "yes" && !now.school!.exit) {
				assert.isFalse(inPortal.has(p.pid));
				assert.isDefined(now.school!.nil);
			}
		}

		// Every move in the news, as BBGM's: a player back is re-signed for
		// his NIL through next season (once), one leaving enters the portal.
		const events = await idb.cache.events.getAll();
		for (const p of mine) {
			const his = events.filter((e) => e.pids?.includes(p.pid));
			const reSigned = his.filter((e) => e.type === "reSigned");
			if (inPortal.has(p.pid)) {
				if (p.pid !== unpaid.pid) {
					assert.lengthOf(reSigned, 0);
				}
				const entered = his.find((e) => e.type === "collegePortal");
				assert.isDefined(entered, "entered the portal");
				assert.match(entered!.text!, /entered the transfer portal/);
			} else if (!(await idb.cache.players.get(p.pid))!.school!.exit) {
				assert.lengthOf(reSigned, 1, "re-signed once");
				const text = await formatEventText(reSigned[0]!);
				assert.match(text, / re-signed /);
				assert.include(text, `through ${SEASON + 1}`);
			}
		}

		// The portal board: an offer within the budget.
		const school = (await idb.cache.schools.get(small.sid))!;
		assert.isDefined(school.portal);
		const target = (await getPortal()).find(
			(p) => p.recruit!.transfer!.fromSid !== small.sid,
		)!;
		if (school.portal!.targets.length >= 12) {
			await collegeBoardAction({
				type: "remove",
				pid: school.portal!.targets[0]!.pid,
			});
		}
		assert.isUndefined(
			(await collegeBoardAction({ type: "add", pid: target.pid, priority: 3 }))
				.error,
		);
		const left = budget - (await nilCommitted(small.sid));
		assert.isDefined(
			(
				await collegeBoardAction({
					type: "offer",
					pid: target.pid,
					nil: left + 5,
				})
			).error,
		);
		assert.isUndefined(
			(await collegeBoardAction({ type: "offer", pid: target.pid, nil: 0 }))
				.error,
		);
		await portalTick();
		const rec = (await idb.cache.players.get(target.pid))!.recruit!;
		assert.isAbove(rec.coached![small.sid]!.effort, 0);
		assert.isAtLeast(ROSTER_SIZE, 1);
	},
);

test(
	"going pro: one decision, a pitch answered on the spot, the rest in the draft",
	{ timeout: 120_000 },
	async () => {
		await setUp();
		// Coach the school with the most declared players.
		await openStayOrLeave();
		const declared = (await collegeLevelPlayers()).filter((p) => p.stay?.draft);
		assert.isAbove(declared.length, 5);
		// (No testing the waters any more: everyone declared is going pro.)
		for (const p of declared) {
			assert.strictEqual(p.stay!.draft!.plan, "in");
		}
		const bySid = Map.groupBy(declared, (p) => p.school!.sid);
		const [sid] = [...bySid].sort((a, b) => b[1].length - a[1].length)[0]!;
		g.setWithoutSavingToDB("collegeStayOpen", undefined);
		for (const p of await collegeLevelPlayers()) {
			delete p.stay;
			await idb.cache.players.put(p);
		}
		await collegeBoardAction({ type: "coach", sid });
		Math.random = makeSeededRandom(11);
		await openStayOrLeave();
		const mine = (await collegeLevelPlayers()).filter(
			(p) => p.school?.sid === sid && p.stay?.draft,
		);
		assert.isAbove(mine.length, 0);

		// A pitch gets his answer on the spot, as a re-sign does (Alex,
		// 2026-12-08); a yes sets its NIL aside.
		const p = mine[0]!;
		const before = await nilCommitted(sid);
		const offer = p.stay!.ask * 3;
		const willing = willingAt(p.stay!, offer);
		assert.isUndefined(
			(await collegeStayAction({ type: "pay", pid: p.pid, nil: offer })).error,
		);
		const pitched = (await idb.cache.players.get(p.pid))!;
		const answer = pitched.stay!.answer;
		assert.strictEqual(answer, pitched.stay!.roll < willing ? "yes" : "no");
		assert.strictEqual(pitched.stay!.offer, offer);
		assert.strictEqual(
			await nilCommitted(sid),
			before + (answer === "yes" ? offer : 0),
		);
		// (Re-sign all leaves those going pro alone.)
		await collegeStayAction({ type: "payAll" });
		for (const q of mine.slice(1)) {
			assert.isUndefined((await idb.cache.players.get(q.pid))!.stay!.offer);
		}
		const news = (await idb.cache.events.getAll()).filter(
			(e) =>
				e.type === "draft" &&
				isCollegeEvent(e) &&
				!!e.text?.includes("declared for the draft"),
		);
		assert.isAbove(news.length, 0);
		assert.include(await formatEventText(news[0]!), "declared for the draft");

		// (Not fourth-years: seasonEnd here graduates them.)
		const others = mine
			.slice(1)
			.filter((q) => SEASON - q.school!.year0 + 1 < 4)
			.map((q) => q.pid);
		const { declared: gone, portal } = await seasonEnd();
		const goneIds = new Set(gone.map((q) => q.pid));
		const portalIds = new Set(portal.map((q) => q.pid));
		const after = (await idb.cache.players.get(p.pid))!;
		if (answer === "yes") {
			// Talked out of it: back at the pitch.
			assert.isFalse(goneIds.has(p.pid));
			assert.isFalse(portalIds.has(p.pid));
			assert.strictEqual(after.school!.nil, offer);
		} else {
			assert.isTrue(goneIds.has(p.pid));
		}
		// Those going pro never pitched: all in the draft.
		for (const pid of others) {
			assert.isTrue(goneIds.has(pid));
		}
	},
);

test(
	"his mood about coming back: BBGM's components, its percent the engine's odds",
	{ timeout: 120_000 },
	async () => {
		const schools = await setUp();
		const small = schools.at(-1)!;
		const roster = (await collegeLevelPlayers())
			.filter((p) => p.school?.sid === small.sid && isReturning(p, SEASON))
			.sort((a, b) => b.value - a.value);
		const odds = await rosterStayOdds(roster);
		for (const p of roster) {
			const o = odds.get(p.pid)!;
			assert.isDefined(o.mood);
			assert.strictEqual(o.mood!.probWilling, o.back);
		}
		// A 5th-year can't come back: 0%, saying why.
		const fifth = (await collegeLevelPlayers()).find(
			(p) =>
				p.school?.sid === small.sid &&
				p.school.exit === undefined &&
				!p.recruit &&
				SEASON - p.school.year0 + 1 === COLLEGE_SEASONS,
		);
		assert.isDefined(fifth);
		if (fifth) {
			const m = (await rosterStayOdds([fifth])).get(fifth.pid)!.mood!;
			assert.strictEqual(m.probWilling, 0);
			assert.isFalse(m.willing);
			assert.deepEqual(m.components.custom, [
				{ text: "5th year, out of eligibility", amount: -10 },
			]);
		}

		// The bench (4 minutes a game) wants more playing time, as BBGM says
		// it; the starters don't.
		const bench = roster.at(-1)!;
		const benchMood = odds.get(bench.pid)!.mood!;
		assert.isBelow(benchMood.components.playingTime, 0);
		assert.strictEqual(
			odds.get(roster[0]!.pid)!.mood!.components.playingTime,
			0,
		);

		// On Stay or Leave, his stay: the same rows and odds.
		await collegeBoardAction({ type: "coach", sid: small.sid });
		await openStayOrLeave();
		const after = await rosterStayOdds(
			(await collegeLevelPlayers()).filter((p) =>
				roster.some((r) => r.pid === p.pid),
			),
		);
		for (const p of await collegeLevelPlayers()) {
			const o = after.get(p.pid);
			if (o && p.stay) {
				assert.strictEqual(o.mood!.probWilling, stayBack(p.stay));
			}
		}
		const b = after.get(bench.pid)!.mood!;
		if (!(await idb.cache.players.get(bench.pid))!.stay!.draft) {
			assert.strictEqual(
				b.components.playingTime,
				benchMood.components.playingTime,
			);
		}
	},
);
