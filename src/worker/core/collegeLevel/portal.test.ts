import { assert, beforeEach, test } from "vitest";
import { putCollegeLine } from "../../../test/college/collegeLines.ts";
import { PLAYER } from "../../../common/constants.ts";
import {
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
	await openPortal(out.portal);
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
		assert.isAbove(share, 0.2);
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
					total += prestigeOf.get(p.school!.sid)! - fromPrestige.get(x.pid)!;
					n += 1;
				}
			}
			return total / Math.max(1, n);
		};
		// The best transfers go up, the bench players down.
		assert.isAbove(await moved(top), 5);
		assert.isBelow(await moved(bottom), 0);

		const roster = await rosterCounts(SEASON);
		for (const [sid, n] of roster) {
			assert.isAtMost(n, ROSTER_MAX, `school ${sid}`);
		}

		// Each transfer in the schools' Transactions (events.ts): the new
		// school's and the old one's.
		const events = await idb.cache.events.getAll();
		const transfers = events.filter((e) => e.type === "collegeTransfer");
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

		// Paid: he comes back if he's willing at that price.
		const [a, b, ...rest] = mine.sort((x, y) => y.value - x.value);
		assert.isUndefined(
			(
				await collegeStayAction({
					type: "pay",
					pid: a!.pid,
					nil: a!.stay!.ask * 2,
				})
			).error,
		);
		const aAfter = (await idb.cache.players.get(a!.pid))!.stay!;
		assert.strictEqual(
			aAfter.answer,
			aAfter.roll < willingAt(aAfter, aAfter.ask * 2) ? "yes" : "no",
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
