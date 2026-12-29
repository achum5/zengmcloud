import { assert, describe, test } from "vitest";
import { clipLines, cutReel, isMade } from "../../../../common/recapReel.ts";
import { withShotsAt } from "../../../../common/shotSpots.ts";
import { ballDrawn } from "./ballTrue.ts";
import { buildClocks, gameClockAt, periodAt } from "./clock.ts";
import { compileStaged } from "./director.ts";
import { withEndsAt } from "./geometry.ts";
import { clipStopAt } from "./playback.ts";
import { bodyOf } from "./poses.ts";
import { momentAt } from "./scene.ts";
import { buildFouls, foulsAt, isBreak, isFinal } from "./scoreBug.ts";
import { livesOn } from "./show.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// A PICTURE HELD STILL: paused in the middle of a play, or a clip of a reel
// played through and stood on its last frame.

const body = bodyOf();
const bodyFor = () => body;
const game = (seed: string) => {
	const { events, players } = fakeGame(seed, 120);
	const lines = withShotsAt(events);
	const made = lines.flatMap((e, i) => (isMade(e.type) ? [i] : []));
	// One play cut out of its game, on its own (a scouting report's film).
	const clip = (i: number) => {
		const keep = new Set(clipLines(lines, i));
		const cut = cutReel(lines, keep);
		const tl = compileStaged({
			events: cut.events,
			players,
			gid: gidOf(seed),
			step: true,
			possession: true,
			floor: false,
			learned: false,
		});
		return {
			tl,
			events: cut.events,
			from: tl.clips?.at(-1) ?? 0,
			until: cut.map.get(Math.max(...keep))! + 1,
		};
	};
	return { lines, made, clip, players };
};

describe("held still", () => {
	const { lines, made, clip, players } = game("a");
	const clips = [1, 6, 16, 26].map((k) => clip(made[k]!));

	test("the same moment is the same picture, however often it is drawn", () => {
		let n = 0;
		for (const { tl, from } of clips) {
			const look = (t: number) =>
				withEndsAt(tl, t, () => {
					const { players: men, ball } = momentAt(tl, t, players, bodyFor, {
						rate: 1,
						wall: 0,
					});
					return JSON.stringify([men, ball]);
				});
			const passes = tl.ball.filter(
				(b) => b.kind === "fly" && b.t0 > from && "pid" in b.to,
			) as { t0: number; t1: number }[];
			for (const at of [
				from + 20,
				from + 60,
				...passes.flatMap((f) => [
					(f.t0 + f.t1) / 2,
					f.t1 + 15,
					f.t1 + 60,
					f.t1 + 110,
				]),
			]) {
				look(at - 33);
				look(at - 16);
				const first = look(at);
				for (let k = 0; k < 3; k++) {
					assert.strictEqual(look(at), first, `${at - from} ms in`);
				}
				n += 1;
			}
		}
		assert.isAbove(n, 20);
	});

	test("cut to, the ball is in his hands: not flying in from the last clip's floor", () => {
		for (const { tl, from } of clips) {
			for (let t = from + 2; t < from + 200; t += 10) {
				const { ride } = withEndsAt(tl, t, () => ballDrawn(tl, t, bodyFor));
				assert.isBelow(ride ? Math.hypot(ride.x, ride.y, ride.z) : 0, 1.6);
			}
		}
	});

	test("a clip done stands on its own clock: no horn, no next period", () => {
		for (const [n, i] of made.entries()) {
			if (n % 7 !== 0 || i === made.at(-1)) {
				continue;
			}
			const { tl, events, until } = clip(i);
			const clocks = buildClocks(tl, events);
			const fouls = buildFouls(tl, events);
			// (His side's and theirs, called in the period before it.)
			const called = [0, 1].map((side) => {
				const since = lines.findLastIndex(
					(e, k) => k < i && /^(period|overtime)$/.test(e.type),
				);
				return lines.filter(
					(e, k) => k > since && k <= i && /^pf/.test(e.type) && e.t === side,
				).length;
			});
			const last = tl.beats.findLast((b) => b.i < until)!;
			const stop = clipStopAt(tl, until);
			assert.isAtLeast(stop, last.actionStart);
			assert.isUndefined(tl.beats.find((b) => b.type === "gameOver"));
			for (const t of [last.actionStart, stop, tl.end]) {
				assert.isFalse(isFinal(tl, t));
				assert.isFalse(isBreak(tl, t));
				assert.deepStrictEqual([...foulsAt(fouls, t).fouls], called);
				assert.strictEqual(
					periodAt(clocks, t),
					periodAt(clocks, last.actionStart),
				);
				assert.strictEqual(
					gameClockAt(clocks, t),
					gameClockAt(clocks, last.actionStart),
				);
			}
			assert.closeTo(
				gameClockAt(clocks, stop)!,
				(lines[i] as unknown as { clock: number }).clock,
				3,
			);
		}
	});

	test("what moves of itself stops with it, and goes on with it", () => {
		const s = { life: 0, t: 0, replay: undefined };
		const clipped = { stopAt: 1000 };
		assert.strictEqual(livesOn(s, clipped, 16, false), 16);
		assert.strictEqual(livesOn(s, clipped, 16, true), 16);
		assert.strictEqual(livesOn(s, clipped, 16, false), 32);
		s.t = 1000;
		assert.strictEqual(livesOn(s, clipped, 16, false), 32);
		// (A game stood at a dead ball: not paused, the crowd goes on.)
		assert.strictEqual(livesOn(s, {}, 16, false), 48);
	});
});
