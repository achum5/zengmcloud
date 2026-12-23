import { assert, beforeEach, test } from "vitest";
import { PHASE, PLAYER } from "../../../common/constants.ts";
import { makeSeededRandom } from "../../../common/random.ts";
import type { Player } from "../../../common/types.ts";
import { resetCache, resetG } from "../../../test/helpers.ts";
import { idb } from "../../db/index.ts";
import { g } from "../../util/index.ts";
import { player } from "../index.ts";
import { collegeBoardAction } from "./actions.ts";
import { collegeLevelPlayers } from "./players.ts";
import { getPortal, openPortal } from "./portal.ts";
import {
	DAYS_PER_WEEK,
	getRecruits,
	KNOWS_COACH,
	LAST_WEEK,
	recruitingTick,
	signingDay,
	startRecruitingClass,
} from "./recruiting.ts";
import { genRosters, makeSchools } from "./setup.ts";
import { openStayOrLeave, resolveStayOrLeave } from "./stay.ts";

// A coach takes another job in the offseason: his recruits hear from his new
// school, and his old players are likelier to leave and have it after them.

const SEASON = 2026;
const NUM_SCHOOLS = 60;

const realRandom = Math.random;
beforeEach(() => {
	Math.random = makeSeededRandom(5);
	return () => {
		Math.random = realRandom;
	};
});

const setUp = async () => {
	resetG();
	g.setWithoutSavingToDB("season", SEASON);
	g.setWithoutSavingToDB("phase", PHASE.REGULAR_SEASON);
	g.setWithoutSavingToDB("collegeLevel", true);
	g.setWithoutSavingToDB("sonRate", 0);
	g.setWithoutSavingToDB("brotherRate", 0);
	g.setWithoutSavingToDB("collegeDraftFrom", SEASON);
	g.setWithoutSavingToDB("godMode", true);
	const { schools: all } = makeSchools();
	const schools = all
		.sort((a, b) => b.prestige - a.prestige)
		.filter((_, i) => i % Math.floor(all.length / NUM_SCHOOLS) === 0)
		.slice(0, NUM_SCHOOLS);
	await resetCache({});
	for (const s of schools) {
		await idb.cache.schools.put(s);
	}
	for (const p of await genRosters(schools)) {
		await player.updateValues(p as Player);
		await idb.cache.players.add(p);
	}
	return schools;
};

test(
	"his recruits and players follow a coach to his new job",
	{ timeout: 120_000 },
	async () => {
		const schools = await setUp();
		const old = schools[25]!;
		const next = schools[15]!;
		await collegeBoardAction({ type: "coach", sid: old.sid });
		await startRecruitingClass();
		// An offer to everyone on his list.
		const list = (await idb.cache.schools.get(old.sid))!.recruiting!.targets;
		assert.isAbove(list.length, 3);
		for (const { pid } of list) {
			await collegeBoardAction({ type: "offer", pid, nil: 0 });
		}
		await recruitingTick(LAST_WEEK * DAYS_PER_WEEK);
		const recruits = await getRecruits(SEASON);
		const commits = recruits.filter((p) => p.recruit!.committed === old.sid);
		const undecided = recruits.filter(
			(p) =>
				p.recruit!.committed === undefined && p.recruit!.coached?.[old.sid],
		);
		// (Two more of each, so the seed doesn't matter.)
		const free = recruits.filter(
			(p) =>
				p.recruit!.committed === undefined && !p.recruit!.coached?.[old.sid],
		);
		for (const p of free.slice(0, 8)) {
			p.recruit!.coached = { [old.sid]: { effort: 60, scout: 60, offer: 0 } };
			p.recruit!.committed = old.sid;
			await idb.cache.players.put(p);
			commits.push(p);
		}
		for (const p of free.slice(8, 10)) {
			p.recruit!.coached = { [old.sid]: { effort: 60, scout: 60 } };
			await idb.cache.players.put(p);
			undecided.push(p);
		}

		// The season's over and he takes the other job, with Stay or Leave open.
		g.setWithoutSavingToDB("phase", PHASE.DRAFT_LOTTERY);
		await openStayOrLeave();
		assert.isUndefined(
			(await collegeBoardAction({ type: "coach", sid: next.sid })).error,
		);
		const s = (await idb.cache.schools.get(next.sid))!;
		assert.deepEqual(s.coachFrom, { season: SEASON, sid: old.sid });

		// Some of his commits look around again, and they and the ones he was
		// after have his new school after them, his work on them counted.
		const reopened = commits.filter((p) => p.recruit!.committed === undefined);
		assert.isAbove(reopened.length, 0);
		assert.isBelow(reopened.length, commits.length);
		for (const p of [...reopened, ...undecided]) {
			const rec = p.recruit!;
			assert.strictEqual(
				rec.suitors.find((x) => x.sid === next.sid)!.knows,
				KNOWS_COACH,
			);
			assert.strictEqual(
				rec.coached![next.sid]!.effort,
				rec.coached![old.sid]!.effort,
			);
		}
		const targets = new Set(s.recruiting!.targets.map((row) => row.pid));
		assert.isTrue(reopened.some((p) => targets.has(p.pid)));

		// Offered, one who likes the new school best signs there on signing
		// day without having committed.
		const kid = reopened.find((p) => targets.has(p.pid))!;
		kid.recruit!.suitors = kid.recruit!.suitors.filter(
			(x) => x.sid === next.sid,
		);
		await idb.cache.players.put(kid);
		assert.isUndefined(
			(await collegeBoardAction({ type: "offer", pid: kid.pid, nil: 0 })).error,
		);

		// His old players decide without him: the computer's now, some of them
		// leaving because he did, with his new school after them.
		assert.isUndefined(
			(await collegeLevelPlayers()).find(
				(p) => p.school?.sid === old.sid && p.stay && !p.stay.draft,
			),
		);
		for (const p of await collegeLevelPlayers()) {
			if (p.school && SEASON - p.school.year0 + 1 >= 4) {
				p.school.exit = "graduated";
				p.tid = PLAYER.RETIRED;
				await idb.cache.players.put(p);
			}
		}
		const out = await resolveStayOrLeave();
		await signingDay(new Set(out.portal.map((p) => p.pid)));
		const signed = (await idb.cache.players.get(kid.pid))!;
		assert.strictEqual(signed.school?.sid, next.sid);

		await openPortal(out.portal, out.why);
		const left = (await getPortal()).filter(
			(p) => p.recruit!.transfer!.fromSid === old.sid,
		);
		assert.isAbove(left.length, 0);
		for (const p of left) {
			assert.include(p.recruit!.transfer!.why!, "Coach left");
		}
		const followers = left.filter((p) =>
			p.recruit!.suitors.some((x) => x.sid === next.sid && x.knows),
		);
		assert.strictEqual(followers.length, left.length);
	},
);
