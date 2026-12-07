import { assert, describe, test } from "vitest";
import type { BallSeg, CourtTimeline } from "./director.ts";
import { bodyFor } from "./directorTesting.ts";
import { evalBall } from "./evaluate.ts";
import { namedAt } from "./tagged.ts";
import { compile } from "./testGame.ts";

type Fly = Extract<BallSeg, { kind: "fly" }>;
const thrownBy = (s: BallSeg): s is Fly & { from: { pid: number } } =>
	s.kind === "fly" && "pid" in s.from;
// His hands on the rim as he lets it go: a dunk, made or not.
const onRim = (tl: CourtTimeline, s: Fly & { from: { pid: number } }) =>
	tl.tracks
		.get(s.from.pid)
		?.acts.some((a) => a.rim && a.t0 <= s.t0 + 20 && a.t1 >= s.t0 - 100) ??
	false;
// Thrown to the man who blocks it.
const blockedAt = (tl: CourtTimeline, s: Fly) =>
	"pid" in s.to &&
	tl.fx.some(
		(f) =>
			f.kind === "block" &&
			f.pid === (s.to as { pid: number }).pid &&
			Math.abs(f.t - s.t1) < 30,
	);
const shownAt = (tl: CourtTimeline, t: number) =>
	namedAt(tl, t, evalBall(tl, t, bodyFor).holder);

describe("the name under the man who put it up", () => {
	const { tl } = compile("ftlane", 120);

	test("a shot's stays up till it gets to the rim, and goes then", () => {
		let shots = 0;
		let up = 0;
		let after = 0;
		for (const s of tl.ball) {
			if (!thrownBy(s) || "pid" in s.to || s.to.z < 8) {
				continue;
			}
			const dunked = tl.fx.some(
				(f) => f.kind === "dunk" && f.t >= s.t0 && f.t <= s.t1 + 100,
			);
			const rim = tl.fx.find(
				(f) =>
					(f.kind === "clank" || f.kind === "swish") &&
					f.t >= s.t0 &&
					f.t <= s.t1 + 1500,
			);
			if (dunked || !rim || onRim(tl, s)) {
				continue;
			}
			shots++;
			for (let t = s.t0 + 1; t < rim.t; t += 40) {
				assert.strictEqual(shownAt(tl, t), s.from.pid, `shot at ${s.t0}, ${t}`);
				up++;
			}
			// Off the iron or in: gone, till somebody has it.
			for (let t = rim.t; t < rim.t + 300; t += 40) {
				const holder = evalBall(tl, t, bodyFor).holder;
				if (holder === undefined) {
					assert.isUndefined(namedAt(tl, t, holder), `after ${s.t0}, ${t}`);
					after++;
				}
			}
		}
		assert.isAbove(shots, 60);
		assert.isAbove(up, 1000);
		assert.isAbove(after, 300);
	});

	test("a dunk's stays up till somebody has the ball again", () => {
		let dunks = 0;
		let up = 0;
		const gaps: number[] = [];
		for (const [i, s] of tl.ball.entries()) {
			if (!thrownBy(s) || "pid" in s.to) {
				continue;
			}
			const made = tl.fx.some(
				(f) => f.kind === "dunk" && f.t >= s.t0 && f.t <= s.t1 + 100,
			);
			if (!made && !onRim(tl, s)) {
				continue;
			}
			dunks++;
			// The next man to have it: in his hands at the end of a throw to
			// him, or picked up.
			let next = Infinity;
			for (const n of tl.ball.slice(i + 1)) {
				if (n.kind === "hold") {
					next = n.t0;
					break;
				}
				if (n.kind === "fly" && "pid" in n.to) {
					next = n.t1;
					break;
				}
			}
			gaps.push(next - s.t0);
			for (let t = s.t0 + 1; t < Math.min(next, s.t0 + 4000); t += 40) {
				assert.strictEqual(shownAt(tl, t), s.from.pid, `dunk at ${s.t0}, ${t}`);
				up++;
			}
			const holder = evalBall(tl, next + 1, bodyFor).holder;
			assert.isDefined(holder);
			assert.strictEqual(shownAt(tl, next + 1), holder);
		}
		assert.isAbove(dunks, 3);
		assert.isAbove(up, 100);
		// (Back in somebody's hands quickly: the most it is kept for is far
		// longer than that ever takes.)
		assert.isBelow(Math.max(...gaps), 4000);
	});

	test("a blocked shot's stays up till it is blocked", () => {
		let blocks = 0;
		for (const s of tl.ball) {
			if (!thrownBy(s) || !blockedAt(tl, s)) {
				continue;
			}
			blocks++;
			for (let t = s.t0 + 1; t < s.t1; t += 20) {
				assert.strictEqual(
					shownAt(tl, t),
					s.from.pid,
					`block at ${s.t1}, ${t}`,
				);
			}
			assert.notStrictEqual(shownAt(tl, s.t1 + 20), s.from.pid);
		}
		assert.isAbove(blocks, 3);
	});

	test("nobody's while a pass is on its way", () => {
		let passes = 0;
		for (const s of tl.ball) {
			if (
				!thrownBy(s) ||
				!("pid" in s.to) ||
				s.t1 - s.t0 < 200 ||
				blockedAt(tl, s)
			) {
				continue;
			}
			passes++;
			for (let t = s.t0 + 40; t < s.t1 - 40; t += 40) {
				assert.isUndefined(shownAt(tl, t), `pass at ${s.t0}, ${t}`);
			}
		}
		assert.isAbove(passes, 100);
	});
});
