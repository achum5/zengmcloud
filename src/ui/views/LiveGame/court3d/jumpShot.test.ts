import { assert, test } from "vitest";
import { jumpShotAir } from "./jumpShot.ts";
import { FORM_IDS, jumperAnim, jumperTiming } from "./jumpers.ts";
import { holdBall, poseAt, releaseAt, bodyOf } from "./poses.ts";

const J = jumperTiming({ form: 18 });
const FORMS = FORM_IDS.map((form) => jumperTiming({ form }));
const N = 40;
// How high he is as he lets it go (inches), every man and every time of his, each
// in his own way.
const ups = (three: boolean) => {
	const out: number[] = [];
	for (let i = 0; i < N; i++) {
		for (let k = 0; k < N; k++) {
			const own = (i + 0.5) / N;
			const T = FORMS[(i + k) % FORMS.length]!;
			const s = jumpShotAir({
				three,
				own,
				now: (k + 0.5) / N,
				leap: undefined,
				ms: 950,
				...T,
			});
			const [off, land, peak] = s.jump;
			const u = (T.release - off) / (land - off);
			out.push(12 * 4 * peak * u * (1 - u));
		}
	}
	return out;
};
const mean = (v: number[]) => v.reduce((a, b) => a + b, 0) / v.length;

test("as high as the NBA's on twos and on threes", () => {
	// (14.4 and 8.6 inches: see jumpShot.ts.)
	assert.closeTo(mean(ups(false)), 13.6, 1.2);
	assert.closeTo(mean(ups(true)), 8.6, 0.8);
});

test("up as long as gravity takes, his move turned to it", () => {
	for (const own of [0, 0.3, 0.9, 1]) {
		for (const ms of [800, 950, 1100]) {
			for (const now of [0, 1]) {
				const s = jumpShotAir({
					three: now > 0,
					own,
					now,
					leap: 1 - own,
					ms,
					...J,
				});
				const up = ((s.land - s.off) * ms) / 1000;
				assert.closeTo(s.jump[2], (32.2 * up * up) / 8, 1e-9);
				assert.isAtLeast(s.off, 0.2 - 1e-9);
				assert.isAtMost(s.land, 0.92 + 1e-9);
				// (And the ball gone when it always is.)
				assert.deepEqual(s.clock[2], [J.release, J.release]);
				for (let i = 1; i < s.clock.length; i++) {
					assert.isAbove(s.clock[i]![0], s.clock[i - 1]![0]);
					assert.isAbove(s.clock[i]![1], s.clock[i - 1]![1]);
				}
				// (His arm at its own pace, a low jump or a high one.)
				for (const i of [2, 3]) {
					const [u0, p0] = s.clock[i - 1]!;
					const [u1, p1] = s.clock[i]!;
					assert.isAtMost((p1 - p0) / (u1 - u0), 1.15 + 1e-9);
				}
			}
		}
	}
});

test("the ball goes up all the way out of his hand, off his fingertips", () => {
	const b = bodyOf(78);
	const high: number[] = [];
	for (const [anim, gone] of [
		...FORM_IDS.map((form) => [jumperAnim({ form }), J.release] as const),
		...FORM_IDS.map((id) => [`jumper_line${id}`, 0.55] as const),
	] as const) {
		let was = -Infinity;
		for (let k = 6; k >= 0; k--) {
			const { ball } = holdBall(b, poseAt(anim, gone - k * 0.01), anim);
			// (Still for a moment at the top of his set, some are: never down again.)
			assert.isAbove(ball.u, was - 0.005, `${anim} ${k}`);
			was = ball.u;
		}
		// (Off film: a real man's arms as he lets it go, 1.12 to 1.2 times his own
		// height up - and one tracked at the line lets it go lower than any of those.)
		high.push(releaseAt(anim, gone, b).u / 6.5);
		assert.isAbove(high.at(-1)!, 1.08, anim);
	}
	assert.isAbove(mean(high), 1.155);
});
