import { assert, describe, test } from "vitest";
import { makeActors } from "./acting.ts";
import type { CourtTimeline } from "./director.ts";
import { surpriseOf, takeOf } from "./draftStage.ts";
import type { PlayerState } from "./evaluate.ts";
import { type FaceUnit, UNIT_AT } from "./faceUnits.ts";
import {
	type Board,
	dayMood,
	gameMoods,
	makeFloorMoods,
	type Mood,
	mood,
	resultMood,
	stakesFelt,
} from "./mood.ts";

const game = (board: Board, over?: number) =>
	({
		board,
		beats:
			over === undefined
				? []
				: [{ type: "gameOver", actionStart: over, end: over + 60_000 }],
	}) as unknown as Pick<CourtTimeline, "beats" | "board">;
const at = (tl: ReturnType<typeof game>, t: number, stake?: [number, number]) =>
	gameMoods(tl, t, stake)!.map((m) => ({ ...m })) as [Mood, Mood];

// Five men stood about, each feeling so: what shows of it over a minute.
const shown = (m: Mood | undefined) => {
	const actors = makeActors();
	const sum = { smile: 0, down: 0, sorrow: 0, frown: 0, nod: 0, lean: 0 };
	let n = 0;
	for (let t = 0; t < 60_000; t += 1000 / 30) {
		const all = actors.act(
			t,
			[0, 1, 2, 3, 4].map(
				(k) =>
					({
						pid: 40 + k,
						team: 0,
						shown: true,
						x: 3 * k,
						y: k % 2,
						z: 0,
						yaw: Math.PI / 2,
						anim: "easy",
						phase: 0.5,
						moving: false,
					}) as PlayerState,
			),
			undefined,
			true,
			() => m,
		);
		if (t < 6000) {
			continue;
		}
		for (const st of all) {
			n++;
			const { feels } = st.act!;
			const of = (u: FaceUnit) =>
				(feels[UNIT_AT[u]]! + feels[UNIT_AT[u] + 1]!) / 2;
			sum.smile += of("smile");
			sum.down += of("frown") + of("shrugLow");
			sum.sorrow += Math.max(0, of("browIn") - of("browDown"));
			sum.frown += of("browDown");
			sum.lean += st.bears?.[0] ?? 0;
			sum.nod += st.bears?.[1] ?? 0;
		}
	}
	for (const k of Object.keys(sum) as (keyof typeof sum)[]) {
		sum[k] /= n;
	}
	return sum;
};

describe("how they feel", () => {
	test("a game won, a game lost: the closer and the more it was for, the more of it", () => {
		assert.isAbove(resultMood(true, 1, 0).fire, resultMood(true, 25, 0).fire);
		assert.isBelow(resultMood(false, 1, 0).joy, resultMood(false, 25, 0).joy);
		assert.isAbove(resultMood(true, 5, 1).joy, resultMood(true, 5, 0).joy);
		// (The season gone with it: tears near.)
		assert.isAbove(resultMood(false, 5, 1).soft, 0.5);
		assert.strictEqual(resultMood(false, 5, 0).soft, 0);
	});

	test("after the horn: the winners glad, the beaten not, easing off as it sinks in", () => {
		const tl = game(
			[
				[0, 80, 80, 4, 300],
				[1000, 80, 95, 4, 100],
				[2000, 100, 99, 4, 0],
			],
			3000,
		);
		const [a, b] = at(tl, 3100);
		assert.isAbove(a.joy, 0.5);
		assert.isBelow(b.joy, -0.4);
		const [later] = at(tl, 60_000);
		assert.isBelow(later.fire, a.fire);
		assert.isAbove(later.joy, 0.4);
	});

	test("over a break: up on a run, pleased; down on one, not; late and close, both wound up", () => {
		const [a, b] = at(
			game([
				[0, 40, 40, 2, 400],
				[1000, 52, 41, 2, 280],
			]),
			2000,
		);
		assert.isAbove(a.joy, 0.3);
		assert.isBelow(b.joy, -0.3);
		const [c, d] = at(game([[0, 90, 91, 4, 20]]), 100);
		assert.isAbove(Math.min(c.fire, d.fire), 0.6);
		assert.isBelow(Math.abs(c.joy), 0.2);
	});

	test("what hangs on it: the side a win from the title, more than the one with it all to do", () => {
		const [ahead, behind] = stakesFelt({
			won: [3, 1],
			toWin: 4,
			finals: true,
		});
		assert.strictEqual(ahead, 1);
		assert.isBelow(behind, 0.5);
		assert.deepEqual(stakesFelt(undefined), [0, 0]);
	});

	test("the officials and the table are nobody's; a coach his team's", () => {
		const feels = makeFloorMoods()(game([[0, 40, 60, 2, 300]]), 100, [0, 0]);
		assert.isUndefined(feels({ pid: -1, team: 0 }));
		assert.isUndefined(feels({ pid: -41, team: 0 }));
		assert.isBelow(feels({ pid: -11, team: 0 })!.joy, 0);
		assert.isAbove(feels({ pid: -12, team: 0 })!.joy, 0);
		assert.isAbove(feels({ pid: 7, team: 1 })!.joy, 0);
	});

	test("the team's day: the flight home quiet after a loss, not after a win", () => {
		const day = (won: boolean) =>
			dayMood({ kind: "plane", last: { won, by: 3, streak: 1 } }).joy;
		assert.isBelow(day(false), -0.3);
		assert.isAbove(day(true), 0.3);
		assert.isBelow(dayMood({ kind: "exitInterviews" }).joy, -0.3);
	});

	test("nothing felt shows nothing: as any day", () => {
		assert.deepEqual(shown(mood(0, 0)), shown(undefined));
		const s = shown(undefined);
		assert.strictEqual(s.down + s.sorrow + s.nod + s.lean, 0);
	});

	test("on their faces and in their shoulders: glad, beaten and sour each its own", () => {
		const glad = shown(mood(0.9, 0.7));
		const low = shown(mood(-0.85, 0.05));
		const sour = shown(mood(-0.85, 0.9));
		assert.isAbove(glad.smile, 0.4);
		assert.isBelow(glad.down, 0.05);
		assert.isBelow(low.smile, 0.12);
		assert.isAbove(low.down, 0.25);
		assert.isAbove(low.nod, 4);
		assert.isAbove(low.sorrow, sour.sorrow);
		assert.isAbove(sour.frown, 2 * low.frown);
	});

	test("the draft: where they had him, as ever; well ahead of it, more stunned; fallen, more just relieved", () => {
		assert.strictEqual(surpriseOf(5, 5), 0);
		assert.isAbove(surpriseOf(30, 12), 0.5);
		assert.isBelow(surpriseOf(3, 14), -0.5);
		const share = (m: string, surprise: number) => {
			let n = 0;
			for (let pid = 0; pid < 2000; pid++) {
				n += takeOf(pid, surprise).mood === m ? 1 : 0;
			}
			return n / 2000;
		};
		assert.isAbove(share("stunned", 1), 1.5 * share("stunned", 0));
		assert.isAbove(share("relieved", -1), 1.5 * share("relieved", 0));
		for (let pid = 0; pid < 50; pid++) {
			assert.deepEqual(takeOf(pid), takeOf(pid, 0));
		}
	});
});
