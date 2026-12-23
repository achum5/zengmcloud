import { assert, describe, test } from "vitest";
import { deadSpansOf, evalPlayer } from "./evaluate.ts";
import { ownDraw, ownSpan, ownTime, ownTurns } from "./ownTime.ts";
import { baseOf } from "./poses.ts";
import { compile } from "./testGame.ts";

describe("each man on his own clock", () => {
	test("each his own, the same every time it is asked", () => {
		const men = Array.from({ length: 10 }, (_, i) => 40 + i);
		const at = 123_456.7;
		const all = men.map((pid) => ownTime(pid, at, 200, 1500));
		assert.deepEqual(
			all,
			men.map((pid) => ownTime(pid, at, 200, 1500)),
		);
		assert.strictEqual(new Set(all.map(Math.round)).size, 10);
		for (const t of all) {
			assert.isAtLeast(t, 200);
			assert.isAtMost(t, 1500);
		}
		assert.notStrictEqual(ownDraw(40, at), ownDraw(40, at, 1));
	});

	test("told at once, they go one after another", () => {
		for (let at = 1000; at < 100_000; at += 1700) {
			const men = [3, 8, 11, 24, 40];
			const all = ownTurns(men, at, -900, 1000);
			assert.deepEqual(
				[...all],
				[...ownTurns([...men].reverse(), at, -900, 1000)],
			);
			const when = [...all.values()];
			for (let i = 1; i < when.length; i++) {
				assert.isAbove(when[i]! - when[i - 1]!, 40);
			}
			assert.isAtLeast(when[0]!, -900);
			assert.isAtMost(when.at(-1)!, 1000);
		}
	});

	test("what he is given to do, within the time he is given", () => {
		for (let pid = 0; pid < 50; pid++) {
			const [t0, t1] = ownSpan(pid, 1000, 3000, false);
			assert.isAtLeast(t0, 1000);
			assert.isAtMost(t1, 3000);
			assert.isAtLeast(t1 - t0, 800);
			assert.strictEqual(ownSpan(pid, 1000, 3000, true)[0], 1000);
		}
	});

	// The ball dead, ten men stood about: never like a drill team. (Real
	// games: 40% of what they changed into was with three others in the same
	// tenth of a second, when they were all given the same moment. By chance
	// alone, all with something to do as a break ends, it is one in ten.)
	test("men stood through a stoppage do not change together", () => {
		const { tl } = compile("ftlane", 70);
		const spans = deadSpansOf(tl).filter(([, t1]) => Number.isFinite(t1));
		assert.isAbove(spans.length, 6);
		let all = 0;
		let together = 0;
		for (const [t0, t1] of spans) {
			const was = new Map<number, string>();
			const changed: { t: number; pid: number }[] = [];
			for (let t = Math.max(0, t0); t < Math.min(tl.end, t1 + 600); t += 50) {
				for (const tr of tl.tracks.values()) {
					const st = tr.pid >= 0 ? evalPlayer(tl, tr.pid, t) : undefined;
					if (!st?.shown || st.moving) {
						was.delete(tr.pid);
						continue;
					}
					const anim = baseOf(st.anim);
					const before = was.get(tr.pid);
					if (before !== undefined && before !== anim) {
						changed.push({ t, pid: tr.pid });
					}
					was.set(tr.pid, anim);
				}
			}
			for (let i = 0; i < changed.length;) {
				const t = changed[i]!.t;
				const same = changed.filter((c) => c.t >= t && c.t <= t + 100);
				all += same.length;
				together += new Set(same.map((c) => c.pid)).size >= 4 ? same.length : 0;
				i += same.length;
			}
		}
		assert.isAbove(all, 100);
		assert.isBelow(together / all, 0.2, `${together} of ${all}`);
	}, 240_000);
});
