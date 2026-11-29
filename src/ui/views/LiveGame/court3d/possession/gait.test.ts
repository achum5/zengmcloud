import { assert, describe, test } from "vitest";
import { stepInchesOf } from "../evaluate.ts";
import { lenMost, poseNow, shortSteps } from "../poses.ts";
import { inchesOf, stepsPerSecond } from "./gait.ts";
import { PACKAGES, packagesFor, type MoveType } from "./packages.ts";
import { signatureOf } from "./signature.ts";

const FT = 3.28084;

describe("3D possession sim: how quickly his steps go round", () => {
	test("an NBA man steps quicker than runners on a track, no quicker than NBA men on film", () => {
		// (Steps a second at each pace, ft/s: track runners - Dorn, Schache &
		// Pandy 2012, table 2, scaled to his legs - and NBA men off a 1080p60
		// game recap, paces as the film reads them - see gait.ts - for a
		// 6-foot-7 man's figure's legs.)
		for (const [v, track, film] of [
			[10.5, 2.55, 3.16],
			[13.5, 2.72, 3.52],
		] as const) {
			const rate = stepsPerSecond("run", v, stepInchesOf(79));
			assert.isAbove(rate, track * 1.05, `${v} ft/s`);
			assert.isBelow(rate, film, `${v} ft/s`);
		}
		// (And flat out, as runners on a track do.)
		assert.closeTo(stepsPerSecond("run", 8.99 * FT, 69.3), 4.36, 0.02);
	});

	test("faster, each step is longer - and quicker only nearer flat out", () => {
		let lastLen = 0;
		let lastRate = 0;
		for (let v = 8; v <= 22; v += 1) {
			const rate = stepsPerSecond("run", v, 79);
			const len = v / rate;
			assert.isAbove(len, lastLen);
			assert.isAtLeast(rate, lastRate);
			lastLen = len;
			lastRate = rate;
		}
		// (Going 18 ft/s, a 6-foot-7 man's steps are each nearly six feet -
		// not four and a quarter, patting along at four a second.)
		assert.closeTo(18 / stepsPerSecond("run", 18, 79), 5.8, 0.3);
	});

	test("a taller man's steps go round more slowly at the same pace", () => {
		for (const v of [4, 10, 16, 20]) {
			const how = v < 6 ? "walk" : "run";
			assert.isBelow(
				stepsPerSecond(how, v, 84),
				stepsPerSecond(how, v, 74),
				`${v} ft/s`,
			);
		}
	});

	test("walking, a step a second and a half to two", () => {
		assert.closeTo(stepsPerSecond("walk", 4.4, 69.3), 1.86, 0.05);
		assert.isBelow(
			stepsPerSecond("walk", 2, 79),
			stepsPerSecond("walk", 5, 79),
		);
	});

	test("a run's stride as long as a sprint's is a sprint's - and a jog's as long as a run's, a run's", () => {
		for (const [anim, up] of [
			["run", "sprint"],
			["jog", "run"],
		] as const) {
			const m = lenMost(anim);
			// (On steps of his own too - his knee drive and arms with them.)
			for (const own of [0, 1]) {
				for (let ph = 0; ph < 1; ph += 0.05) {
					const q = shortSteps(poseNow(anim, ph), anim, [m, m], ph, own);
					// (As the next gait up on full strides.)
					const want = shortSteps(poseNow(up, ph), up, [1, 1], ph, own);
					for (const k of [
						"hipN",
						"kneeN",
						"hipF",
						"kneeF",
						"lean",
						"shN",
						"elF",
					] as const) {
						assert.closeTo(
							q[k],
							want[k],
							0.5,
							`${anim} ${k} at ${ph.toFixed(2)}, own ${own}`,
						);
					}
				}
			}
			// (And no further: longer, he is on the next gait up.)
			assert.closeTo(m, up === "sprint" ? 12.4 / 8.6 : 8.6 / 6.2, 1e-9);
		}
	});

	test("on steps of his own, running, his thighs part further than the stride pictures have them - not as a foot lands", () => {
		// (NBA men on film part them some 71 degrees at 3.15 steps a second,
		// 89 at 3.5; the pictures, fit to runners on a track, about 60.)
		const split = (q: { hipN: number; hipF: number }) =>
			Math.abs(q.hipN - q.hipF);
		for (const anim of ["jog", "run"] as const) {
			let pic = 0;
			let own = 0;
			for (let ph = 0; ph < 1; ph += 0.01) {
				pic = Math.max(
					pic,
					split(shortSteps(poseNow(anim, ph), anim, [1, 1], ph)),
				);
				own = Math.max(
					own,
					split(shortSteps(poseNow(anim, ph), anim, [1, 1], ph, 1)),
				);
			}
			assert.isAbove(own - pic, 5, anim);
			assert.isBelow(own - pic, 12, anim);
			// (His right foot landing, his leg as the picture has it: where
			// it comes down is the plan's.)
			const ph = 1 - 1e-6;
			const a = shortSteps(poseNow(anim, ph), anim, [1, 1], ph);
			const b = shortSteps(poseNow(anim, ph), anim, [1, 1], ph, 1);
			assert.closeTo(a.hipN, b.hipN, 0.5, anim);
			assert.closeTo(a.kneeN, b.kneeN, 0.5, anim);
		}
	});

	test("the height rating is the league's own height", () => {
		assert.strictEqual(inchesOf(0), 66);
		assert.strictEqual(inchesOf(100), 93);
	});
});

describe("3D possession sim: each man's own packages", () => {
	test("every package has an id of its own, and every kind more than one", () => {
		assert.strictEqual(
			new Set(PACKAGES.map((p) => p.id)).size,
			PACKAGES.length,
		);
		for (const type of ["walk", "run", "stance", "backpedal"] as MoveType[]) {
			assert.isAbove(packagesFor(type).length, 1, type);
			for (const p of packagesFor(type)) {
				assert.isTrue(p.id.startsWith(`${type}.`), p.id);
			}
		}
	});

	test("the same man gets the same signature every time", () => {
		const r = { hgt: 60, spd: 55, jmp: 50, stre: 60, diq: 50, oiq: 50 };
		assert.deepEqual(signatureOf(1234, r), signatureOf(1234, r));
	});

	test("a saved signature is his, where it names a package of that kind", () => {
		const sig = signatureOf(
			7,
			{ spd: 70 },
			{
				run: "run.heavy",
				walk: "run.drive",
			},
		);
		assert.strictEqual(sig.run, "run.heavy");
		assert.notStrictEqual(sig.walk, "run.drive");
	});

	test("his ratings lean him: slow bigs run heavy, quick small guards quick", () => {
		const share = (r: Record<string, number>, id: string) => {
			let n = 0;
			for (let pid = 0; pid < 2000; pid++) {
				n += signatureOf(pid, r).run === id ? 1 : 0;
			}
			return n / 2000;
		};
		const big = { hgt: 85, spd: 30, stre: 70, jmp: 35 };
		const guard = { hgt: 15, spd: 80, stre: 40, jmp: 70 };
		assert.isAbove(share(big, "run.heavy"), 0.3);
		assert.isBelow(share(guard, "run.heavy"), 0.08);
		assert.isAbove(share(guard, "run.quick"), 0.25);
		// (Too slow for it, never.)
		assert.strictEqual(share(big, "run.drive"), 0);
		assert.strictEqual(share(big, "run.quick"), 0);
	});
});
