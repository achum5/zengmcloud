import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { assert, describe, test } from "vitest";
import { ARMS_TOLD, armsAt, LOW_TOLD, newArms, poseIn } from "./arms.ts";
import { N3 } from "./body.ts";
import type { Says } from "./mover.ts";
import { readNet } from "./net.ts";

// WHOSE ARMS HE HAS (see arms.ts): the real men's the game is sent, asked for by men
// who stand and run.
const net = readNet(
	new Uint8Array(gunzipSync(readFileSync("public/img/moves/mover.bin"))),
);
const book = net.arms!;

// (Going straight ahead at so many feet a second, the ball ahead of him and to a side,
// or the man with it right before him.)
const going = (pace: number, guards = false): Says =>
	({
		spot: (t: number) => [(t / 1000) * pace, 0],
		facing: () => 0,
		ball: (t: number) =>
			guards ? [(t / 1000) * pace + 4, 1, 3] : [(t / 1000) * pace + 12, 6, 4],
		guards: () => guards,
	}) as unknown as Says;
// (Stood with them straight down.)
const hang = new Float64Array(N3);
for (const [k, x, y, z] of [
	[0, 0, 0.55, 4.9],
	[1, 0, -0.55, 4.9],
	[2, 0, 0.55, 3.9],
	[3, 0, -0.55, 3.9],
	[4, 0, 0.55, 2.95],
	[5, 0, -0.55, 2.95],
	[6, 0, 0.28, 3.2],
	[7, 0, -0.28, 3.2],
	[8, 0, 0.28, 1.75],
	[9, 0, -0.28, 1.75],
	[10, 0, 0.28, 0.25],
	[11, 0, -0.28, 0.25],
] as const) {
	hang.set([x, y, z], k * 3);
}
const seen = (pid: number, says: Says, secs = 8): number[][] => {
	const arms = newArms(says, pid, 0, hang, 0);
	const out: number[][] = [];
	for (let t = 0; t < secs * 1000; t += 1000 / 15) {
		out.push([...(armsAt(book, arms, t) as Float64Array)]);
	}
	return out;
};
// (Where a wrist is from its shoulder, as parts of an arm.)
const wrist = (p: number[], arm: 0 | 1): number[] =>
	[0, 1, 2].map((c) => (p[arm * 6 + c]! + p[arm * 6 + 3 + c]!) / 2);
const apart = (a: number[], b: number[]) =>
	Math.hypot(...a.map((v, c) => v - b[c]!));

describe("whose arms a man has", () => {
	test("every way in the book is a way an arm can point", () => {
		const out = new Float64Array(12);
		for (let k = 0; k < book.head.long.length; k++) {
			for (let i = 0; i < book.head.long[k]!; i += 3) {
				poseIn(book, k, i, false, out);
				for (let q = 0; q < 12; q += 3) {
					assert.closeTo(
						Math.hypot(out[q]!, out[q + 1]!, out[q + 2]!),
						1,
						1e-6,
					);
				}
			}
		}
	});

	test("they never jump, and move as much as real men's do", () => {
		for (const pace of [0, 4, 8, 13]) {
			const moved: number[] = [];
			for (let pid = 1; pid <= 12; pid++) {
				const all = seen(pid, going(pace));
				for (let i = 1; i < all.length; i++) {
					for (const arm of [0, 1] as const) {
						assert.isBelow(
							apart(wrist(all[i]!, arm), wrist(all[i - 1]!, arm)),
							// (Men with markers on them get to half an arm at a run.)
							0.46,
							`${pace} ft/s, man ${pid}, frame ${i}`,
						);
					}
					assert.strictEqual(all[i]!.length, ARMS_TOLD + LOW_TOLD);
				}
				for (let i = 0; i + 15 < all.length; i++) {
					moved.push(
						Math.max(
							...all
								.slice(i, i + 15)
								.map((p) => apart(wrist(p, 0), wrist(all[i]!, 0))),
						),
					);
				}
			}
			moved.sort((a, b) => a - b);
			assert.isAbove(
				moved[moved.length >> 1]!,
				pace === 0 ? 0.05 : 0.1,
				`${pace} ft/s`,
			);
		}
	});

	test("no two men have them alike, and the same man has the same ones again", () => {
		const men = [1, 2, 3, 4, 5, 6].map((pid) => seen(pid, going(4)));
		assert.deepEqual(seen(3, going(4)), men[2]);
		let off = 0;
		let n = 0;
		for (let a = 0; a < men.length; a++) {
			for (let b = 0; b < a; b++) {
				for (let i = 30; i < men[a]!.length; i += 15) {
					off += apart(wrist(men[a]![i]!, 0), wrist(men[b]![i]!, 0));
					n++;
				}
			}
		}
		assert.isAbove(off / n, 0.2);
	});

	test("he goes on from how he has them", () => {
		// (Hung straight down: what he is told of first is not over his head.)
		let high = 0;
		for (let pid = 1; pid <= 40; pid++) {
			const [p] = seen(pid, going(4), 0.1);
			high += Math.max(wrist(p!, 0)[2]!, wrist(p!, 1)[2]!) > 0 ? 1 : 0;
		}
		assert.isAtMost(high, 2);
	});

	test("now and then he is low, more often the harder he goes, and gets there in time", () => {
		// (Under .82 of a leg, off NBA film: 8% of the time at a stand, 15% at a walk, 21%
		// at a jog, 29% on the run, cutting for the most part: hardly ever straight on; on the
		// man with the ball half of it. Each of these men goes his own way, to his own side
		// of the ball.)
		const his = (
			pace: number,
			guards: boolean,
			pid: number,
			cuts: boolean,
		): Says => {
			const on = going(pace * (0.8 + (pid % 5) * 0.1), guards);
			const says = {
				...on,
				spot: (t: number) => [
					on.spot(t)[0],
					cuts ? 2.5 * Math.sin(t / 450 + pid) : 0,
				],
			} as unknown as Says;
			const round = (pid * 2.4) % (2 * Math.PI);
			const turned = guards ? round : ((pid % 7) - 3) * 0.3;
			return {
				...says,
				facing: () => turned,
				ball: (t: number) => {
					const [x, y] = says.spot(t);
					const far = guards ? 4 : 8 + (pid % 6) * 5;
					const at = guards ? turned : round;
					return [x + far * Math.cos(at), y + far * Math.sin(at), 4];
				},
			};
		};
		const shares: number[] = [];
		for (const [pace, guards, cuts] of [
			[0, false, false],
			[4, false, false],
			[12, false, true],
			[4, true, false],
			[12, false, false],
		] as const) {
			let low = 0;
			let n = 0;
			for (let pid = 1; pid <= 40; pid++) {
				const all = seen(pid, his(pace, guards, pid, cuts)).map(
					(p) => p[ARMS_TOLD]!,
				);
				for (const [i, h] of all.entries()) {
					low += h < 0.82 ? 1 : 0;
					n++;
					assert.isAbove(h, 0.5);
					assert.isBelow(h, 1.05);
					if (i > 0) {
						// (Nobody drops half a foot in a frame of these.)
						assert.isBelow(Math.abs(h - all[i - 1]!), 0.09);
					}
				}
			}
			shares.push(low / n);
		}
		const [stood, walks, runs, guarding, straight] = shares as [
			number,
			number,
			number,
			number,
			number,
		];
		assert.isBelow(stood, 0.16);
		// (These have nobody by them: more of those who do are low.)
		assert.isAbove(walks, 0.003);
		assert.isAbove(runs, walks);
		assert.isAbove(runs, 0.15);
		assert.isAbove(guarding, 0.3);
		assert.isBelow(straight, 0.15);
	});

	test("on the man with the ball he is well over his feet, one of them up", () => {
		// (Off NBA film: 22-28 degrees as a rule on the ball, 6-9 away from it; .2 of a leg
		// from one foot to the other.)
		const over = (guards: boolean) => {
			const lean: number[] = [];
			const ahead: number[] = [];
			for (let pid = 1; pid <= 30; pid++) {
				for (const p of seen(pid, going(3, guards))) {
					lean.push(p[ARMS_TOLD + 2]!);
					ahead.push(p[ARMS_TOLD + 3]!);
				}
			}
			const mid = (a: number[]) => a.toSorted((x, y) => x - y)[a.length >> 1]!;
			return {
				lean: mid(lean),
				apart: mid(ahead.map(Math.abs)),
				left: ahead.filter((v) => v > 0).length / ahead.length,
			};
		};
		const [on, off] = [over(true), over(false)];
		assert.isAbove(on.lean, 17);
		assert.isBelow(on.lean, 33);
		assert.isBelow(off.lean, on.lean - 8);
		assert.isAbove(on.apart, 0.1);
		assert.isAbove(on.left, 0.2);
		assert.isBelow(on.left, 0.8);
	});

	test("he leans because he speeds up or stops, and not for no reason", () => {
		// (From a stand to 15 ft/s in two seconds, that for a second, and to a stand in
		// two; and men who stand all the while.)
		const spot = (t: number): number => {
			const s = Math.max(0, Math.min(5, t / 1000 - 3));
			const [up, on, down] = [
				Math.min(2, s),
				Math.max(0, Math.min(1, s - 2)),
				Math.max(0, s - 3),
			];
			return 3.75 * up * up + 15 * on + 15 * down - 3.75 * down * down;
		};
		const runs = {
			...going(0),
			spot: (t: number) => [spot(t), 0],
			ball: (t: number) => [spot(t) + 12, 6, 4],
		} as unknown as Says;
		const lean = (says: Says, pid: number) =>
			seen(pid, says, 9).map((p) => p[ARMS_TOLD + 2]!);
		let up = 0;
		let down = 0;
		const drift: number[] = [];
		const men = 40;
		for (let pid = 1; pid <= men; pid++) {
			const all = lean(runs, pid);
			const mid = (a: number, b: number) => {
				const part = all.slice(a * 15, b * 15);
				return part.reduce((x, y) => x + y, 0) / part.length;
			};
			up += mid(3.5, 4.7) - mid(5.4, 5.6);
			down += mid(6.3, 7.5) - mid(5.4, 5.6);
			const still = lean(going(0), pid);
			for (let i = 0; i + 3 < still.length; i++) {
				drift.push(Math.abs(still[i + 3]! - still[i]!));
			}
		}
		assert.isAbove(up / men, 2.5);
		assert.isBelow(down / men, -2.5);
		// (Off NBA film a man who stands is some 1.7 degrees further over a fifth of a
		// second later, as a rule.)
		const mean = drift.reduce((a, b) => a + b, 0) / drift.length;
		assert.isBelow(mean, 1.7);
	});

	test("he has another man's from when he comes onto the ball", () => {
		// (One real man for both was one who did neither, and stood up on the ball.)
		let on = 0;
		let n = 0;
		for (let pid = 1; pid <= 30; pid++) {
			const says = {
				...going(3),
				guards: (t: number) => t >= 4000,
			} as Says;
			const arms = newArms(says, pid, 0, hang, 0);
			for (let t = 0; t < 8000; t += 200) {
				armsAt(book, arms, t);
			}
			for (const { k, at, from } of arms.pieces) {
				if (from >= 4000) {
					const o =
						book.at[k]! + book.head.long[k]! * 8 + (at / 2) * book.doing;
					on += book.is[o + 4] === 1 ? 1 : 0;
					n++;
				}
			}
			// (And no later than his next look.)
			assert.isTrue(
				arms.pieces.some(({ from }) => from >= 3600 && from <= 4800),
			);
		}
		assert.isAbove(on / n, 0.85);
	});

	test("with another man by him they are a man's who had one there, his hands up", () => {
		const by = (far: number) => {
			let had = 0;
			let n = 0;
			let up = 0;
			let told = 0;
			for (let pid = 1; pid <= 30; pid++) {
				const round = pid * 2.4;
				const says: Says = {
					...going(1 + (pid % 5)),
					beside: (t: number) => {
						const x = (t / 1000) * (1 + (pid % 5));
						return far > 6
							? undefined
							: [x + far * Math.cos(round), far * Math.sin(round)];
					},
				};
				const arms = newArms(says, pid, 0, hang, 0);
				for (let t = 0; t < 8000; t += 200) {
					const p = [...(armsAt(book, arms, t) as Float64Array)];
					up += wrist(p, 0)[2]! + wrist(p, 1)[2]!;
					told += 2;
				}
				for (const { k, at } of arms.pieces) {
					const o =
						book.at[k]! + book.head.long[k]! * 8 + (at / 2) * book.doing;
					had += book.is[o + 6]! >= 0 && book.is[o + 6]! < 90 ? 1 : 0;
					n++;
				}
			}
			return { had: had / n, up: up / told };
		};
		const near = by(2);
		const alone = by(99);
		assert.isAbove(near.had, 0.5);
		assert.isBelow(alone.had, 0.2);
		assert.isAbove(near.up, alone.up + 0.03);
	});

	test("on the run he is tall, and down for it as he speeds up or goes round", () => {
		// (How high his hips are told to be over his foot, as a rule: off men with markers
		// .93-.97 of a leg straight and steady, a tenth less at it.)
		const tall = (says: Says, a = 0, b = 8) => {
			const out: number[] = [];
			for (let pid = 1; pid <= 30; pid++) {
				out.push(
					...seen(pid, says)
						.slice(a * 15, b * 15)
						.map((p) => p[ARMS_TOLD]!),
				);
			}
			return out.toSorted((x, y) => x - y)[out.length >> 1]!;
		};
		const steady = tall(going(10));
		assert.isAbove(steady, 0.91);
		assert.isBelow(steady, 1);
		// (Ten feet a second faster every second, for a second and a half.)
		const quicker = (t: number) => {
			const s = Math.max(0, t / 1000 - 3);
			return s < 1.5 ? 5 * s * s : 11.25 + 15 * (s - 1.5);
		};
		const speeds = tall(
			{
				...going(0),
				spot: (t: number) => [quicker(t), 0],
				ball: (t: number) => [quicker(t) + 12, 6, 4],
			} as unknown as Says,
			3.6,
			4.3,
		);
		assert.isBelow(speeds, steady - 0.05);
		const w = 1 / 1000;
		const round = tall({
			...going(0),
			spot: (t: number) => [10 * Math.sin(w * t), -10 * Math.cos(w * t)],
			facing: (t: number) => w * t,
		});
		assert.isBelow(round, steady - 0.04);
	});

	test("he leans into a turn, and to either side out of one", () => {
		const leans = (says: Says) => {
			const out: number[] = [];
			for (let pid = 1; pid <= 20; pid++) {
				for (const p of seen(pid, says)) {
					out.push(p[ARMS_TOLD + 4]!);
				}
			}
			out.sort((a, b) => a - b);
			return [0.1, 0.5, 0.9].map((q) => out[Math.floor(q * out.length)]!);
		};
		// (Round to his left, ten feet of a circle, at nine feet a second; and straight on.)
		const w = 0.9 / 1000;
		const round = leans({
			...going(0),
			spot: (t: number) => [10 * Math.sin(w * t), -10 * Math.cos(w * t)],
			facing: (t: number) => w * t,
		});
		const on = leans(going(4));
		assert.isAbove(round[1]!, 3);
		assert.isBelow(round[1]!, 10);
		assert.isBelow(Math.abs(on[1]!), 1.5);
		assert.isBelow(on[0]!, -1.4);
		assert.isAbove(on[2]!, 1.4);
	});

	test("those arms are a man's who did what he does", () => {
		for (const [pace, guards] of [
			[0, false],
			[4, false],
			[8, false],
			[13, false],
			[1, true],
			[5, true],
		] as const) {
			let like = 0;
			let n = 0;
			for (let pid = 1; pid <= 15; pid++) {
				const arms = newArms(going(pace, guards), pid, 0, hang, 0);
				for (let t = 0; t < 8000; t += 200) {
					armsAt(book, arms, t);
				}
				for (const { k, at } of arms.pieces) {
					// (What that man did as the stretch of him begins: see arms.ts.)
					const o =
						book.at[k]! + book.head.long[k]! * 8 + (at / 2) * book.doing;
					const off = Math.hypot(book.is[o]! / 4 - pace, book.is[o + 1]! / 4);
					like += off < 2.5 + pace / 4 && book.is[o + 4] === +guards ? 1 : 0;
					n++;
				}
			}
			assert.isAbove(like / n, 0.85, `${pace} ft/s, ${guards}`);
		}
	});
});
