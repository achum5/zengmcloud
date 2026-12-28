// The five of a defense and the driver, each his next step (guardStep.ts,
// helpStep.ts, driveStep.ts).
import { expect, test } from "vitest";
import { type Driving, driveStep } from "./driveStep.ts";
import { type Guarding, guardStep, strayAt } from "./guardStep.ts";
import { goneBy, type Helping, helpStep } from "./helpStep.ts";

type Way = [number, number];
const flip = ([x, y]: Way): Way => [x, -y];
const TO_RIM: Way = [-20, 0];

const guarding = (more: Partial<Guarding> = {}): Guarding => ({
	toRim: TO_RIM,
	at: [-4, 1],
	ball: [
		[0, 0],
		[0, 0],
	],
	went: [
		[0, 0],
		[0, 0],
		[0, 0],
	],
	held: 1,
	air: 0,
	wide: 0,
	jumps: 0,
	inside: 0,
	...more,
});

test("the man on the ball goes back with a drive, and across with it", () => {
	const drive: Way[] = [
		[-11, 5],
		[-9, 3],
	];
	const [x, y] = guardStep(guarding({ ball: drive }), 0, 0);
	const [x0] = guardStep(guarding(), 0, 0);
	expect(x).toBeLessThan(x0 - 1);
	const [, back] = guardStep(guarding({ ball: drive.map(flip) }), 0, 0);
	expect(y).toBeGreaterThan(back + 0.5);
	// (To the left as to the right.)
	const other = guardStep(
		guarding({ at: [-4, -1], ball: drive.map(flip) }),
		0,
		0,
	);
	expect(other[0]).toBeCloseTo(x, 9);
	expect(other[1]).toBeCloseTo(-y, 9);
});

test("beaten off the line, he gets back to it", () => {
	const [x, y] = guardStep(
		guarding({ at: [1, 5], ball: [TO_RIM.map((v) => v / 2) as Way, [-9, 0]] }),
		0,
		0,
	);
	expect(x).toBeLessThan(-1);
	expect(y).toBeLessThan(0);
	expect(goneBy(TO_RIM, [1, 5])).toBe(true);
	expect(goneBy(TO_RIM, [-4, 1])).toBe(false);
});

test("run on by itself against a man stood still, he stays in his way", () => {
	let at: Way = [-6, 6];
	const went: Way[] = [
		[0, 0],
		[0, 0],
		[0, 0],
	];
	for (let k = 0; k < 20; k++) {
		const v = guardStep(guarding({ at, went, held: 1 + k / 5 }), 0, 0);
		at = [at[0] + v[0] / 5, at[1] + v[1] / 5];
		went.unshift(v);
		went.length = 3;
	}
	expect(goneBy(TO_RIM, at)).toBe(false);
	expect(Math.hypot(...at)).toBeGreaterThan(2);
	expect(Math.hypot(...at)).toBeLessThan(9);
	expect(strayAt(0)).toBeLessThan(strayAt(9));
});

// (Every man but him, all stood still, from where he is himself.)
const matesOf = (at: Way, on: Way, others: Way[]): Helping["mates"] =>
	[on, ...others].map(([x, y]) => ({
		at: [x - at[0], y - at[1]],
		went: [0, 0],
	}));

const AT: Way = [-10, 9];
const ON: Way = [-4, 1];
const OTHERS: Way[] = [
	[-14, -14],
	[-2, -16],
	[0, 18],
];

const helping = (more: Partial<Helping> = {}): Helping => ({
	toRim: TO_RIM,
	on: ON,
	at: AT,
	others: OTHERS,
	mates: matesOf(more.at ?? AT, more.on ?? ON, more.others ?? OTHERS),
	ball: [
		[-10, 0],
		[-8, 0],
	],
	went: [
		[0, 0],
		[0, 0],
	],
	onWent: [-8, 0],
	man: [2, 11],
	manWent: [0, 0],
	since: 0,
	held: 2,
	air: 0,
	jumps: 0,
	inside: 0,
	mineJumps: 0,
	mineInside: 0,
	...more,
});

test("the next man comes over harder for a man who has been beaten", () => {
	const shut = helpStep(helping(), 0, 0);
	const beaten = helpStep(helping({ on: [3, 3], since: 0.6 }), 0, 0);
	expect(beaten[1]).toBeLessThan(shut[1]);
	expect(beaten[1]).toBeLessThan(-1);
	// (To the left as to the right.)
	const h = helping({ on: [3, 3], since: 0.6 });
	const other = helpStep(
		{
			...h,
			on: flip(h.on),
			at: flip(h.at),
			others: h.others.map(flip),
			mates: h.mates.map((m) => ({ at: flip(m.at), went: flip(m.went) })),
			man: flip(h.man),
		},
		0,
		0,
	);
	expect(other[0]).toBeCloseTo(beaten[0], 9);
	expect(other[1]).toBeCloseTo(-beaten[1], 9);
});

test("his man about to get it, he goes out at him before it leaves", () => {
	// (From 12 ft off, on his way at 3 ft/s, .4 s before it leaves; it is .7 s in
	// the air.)
	const run = (told: boolean): number[] => {
		let x = -12;
		let pace = [3, 3, 3];
		const off: number[] = [];
		for (let k = -2; k <= 7; k++) {
			const t = k * 0.2;
			off.push(-x);
			const [into] = guardStep(
				guarding({
					at: [x, 1],
					went: pace.map((v): Way => [v, 0]),
					held: Math.max(0, t - 0.7),
					air: Math.max(0, 0.7 - t),
					...(told
						? {
								pass: {
									soon: k < 0 ? 1 + t : 0,
									just: k < 0 ? 0 : 1 - t / 1.4,
									from: false,
								},
							}
						: undefined),
				}),
				0,
				0,
			);
			pace = [into, ...pace.slice(0, 2)];
			x += into * 0.2;
		}
		return off;
	};
	const off = run(true);
	expect(off[2]).toBeLessThan(11.5);
	expect(off[2]).toBeLessThan(run(false)[2]! - 0.1);
	expect(off[7]).toBeLessThan(9);
	expect(off[9]).toBeGreaterThan(4);
});

test("two of them do not stand on one spot", () => {
	const alone = helpStep(helping(), 0, 0);
	// (One of the others a stride the far side of him, and one this side.)
	const by = (y: number): Way =>
		helpStep(helping({ others: [[-10, 9 + y], OTHERS[0]!, OTHERS[1]!] }), 0, 0);
	expect(by(1.5)[1]).toBeLessThan(alone[1] - 0.5);
	expect(by(-1.5)[1]).toBeGreaterThan(alone[1] + 0.5);
});

test("a driver gets to where he lets it go, on time", () => {
	let at: Way = [0, 0];
	const spot: Way = [-17, 1];
	const went: Way[] = [
		[-8, 0],
		[-7, 0],
		[-6, 0],
	];
	for (let left = 20; left > 0; left -= 2) {
		const from = (x: number, y: number): Way => [x - at[0], y - at[1]];
		const d: Driving = {
			toRim: from(-20, 0),
			to: from(...spot),
			left: left / 10,
			went,
			man: from(-16, -3),
			manWent: [0, 0],
			next: from(-10, 9),
		};
		const v = driveStep(d, 0, 0);
		at = [at[0] + v[0] / 5, at[1] + v[1] / 5];
		went.unshift(v);
		went.length = 3;
	}
	expect(Math.hypot(at[0] - spot[0], at[1] - spot[1])).toBeLessThan(1.5);
});
