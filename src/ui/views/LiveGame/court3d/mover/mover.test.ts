import { readdirSync, readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { assert, describe, test } from "vitest";
import {
	armsDrawn,
	ballsAtStep,
	bodyPoint,
	dribblesWith,
	evalBall,
	evalPlayer,
	holdOf,
	inOnePicture,
	movedSelf,
	poseOf,
	selvesAhead,
	shownAt,
	stepOf,
	toBody,
} from "../evaluate.ts";
import type { Staged } from "../parts.ts";
import { bodyOf, poseAt, skeleton, TOE_JOINT } from "../poses.ts";
import { momentAt } from "../scene.ts";
import { compile, playedGame, gidOf, playedCourt } from "../testGame.ts";
import { filterPlayerHighlights } from "../../../../util/filterPlayerHighlights.ts";
import {
	armsRound,
	comesDown,
	facingOf,
	feetHeld,
	goesRound,
	LEG,
	N3,
	ownSide,
	pivotHeld,
	quickSteps,
	rising,
	turnsRound,
} from "./body.ts";
import { jointsOf, legWhole, roundBetween, setNet } from "./men.ts";
import {
	framesIn,
	newStretch,
	PAST,
	putFrame,
	type Reach,
	type Says,
	weighed,
	windowMade,
} from "./mover.ts";
import { playsOf } from "./plays.ts";
import { FRAMES, NC, NC_MEETS, type Net, NX, readNet } from "./net.ts";
import { MEN_AT_IT } from "./meetsFilm.ts";
import { isUpAgainst, likeWhom, meetingOf } from "./upAgainst.ts";

// MEN MOVING BY THEMSELVES (see men.ts), with a network that has learned
// nothing but how men stand: all of it round that is here.

// A man stood up, square: every point where film's men have it on average.
const STOOD = [
	[0, 0.55, 4.9],
	[0, -0.55, 4.9],
	[0.1, 0.75, 3.95],
	[0.1, -0.75, 3.95],
	[0.6, 0.65, 3.3],
	[0.6, -0.65, 3.3],
	[0, 0.28, 3.2],
	[0, -0.28, 3.2],
	[0.35, 0.4, 1.75],
	[0.35, -0.4, 1.75],
	[0, 0.45, 0.33],
	[0, -0.45, 0.33],
	[0.58, 0.45, 0.08],
	[0.58, -0.45, 0.08],
	[-0.13, 0.45, 0.16],
	[-0.13, -0.45, 0.16],
	[0.1, 0, 4.9],
	[0.2, 0, 5.4],
	[0.85, 0.6, 3.2],
	[0.85, -0.6, 3.2],
	[0.65, 0, 5.3],
];
// (Where his wrists get to over a spot .6 ft in front of him, both arms all the way up.)
const ARMS_UP = 4.9 + 1.78;
const stood = (flags: Record<string, true> = {}): Net => {
	const mu = [0, 0, 0.75, 1, 0, ...STOOD.flat(), 1, 1];
	const [D, FF, H, N] = [32, 32, 1, 1];
	const wide = (n: number) => Math.ceil(n / 16) * 16;
	const nin = 2 * (NX + NC + (flags.meets ? NC_MEETS : 0));
	const nout = 2 * NX;
	const parts = [
		D * nin,
		D,
		D,
		8 * D + FF + D,
		wide(3 * D) * D,
		D * D,
		FF * D,
		D * FF,
		D + wide(nout),
		wide(nout) * D,
	].map((n, i) => [n, [1, 2, 3, 8].includes(i) ? 0 : 1e-9]);
	const head = new TextEncoder().encode(
		JSON.stringify({
			v: 1,
			...flags,
			D,
			N,
			FF,
			H,
			TM: 0.6,
			mu,
			sd: mu.map(() => 1),
			parts,
		}),
	);
	const file = new Uint8Array(
		4 +
			head.length +
			parts.reduce((a, [n, one]) => a + (one === 0 ? 4 : 1) * n!, 0),
	);
	new DataView(file.buffer).setUint32(0, head.length, true);
	file.set(head, 4);
	return readNet(file);
};
const at = (x: number, y: number): Float64Array =>
	Float64Array.from(STOOD.flatMap(([a, b, z]) => [a! + x, b! + y, z!]));

// Into the game, and the ball in play from there on at its own pace (not run through
// quick, where nobody moves by himself): dribbled for half of the next eight seconds.
const inPlay = (tl: Staged, pids: number[]): number => {
	for (let t = tl.end * 0.3; t < tl.end; t += 1000) {
		if (tl.fast?.some(([a, b]) => b > t && a < t + 8000)) {
			continue;
		}
		let n = 0;
		for (let at = t; at < t + 8000; at += 500) {
			const his = pids.some(
				(pid) =>
					shownAt(tl, pid, at) && evalPlayer(tl, pid, at).dribble !== undefined,
			);
			n += his ? 1 : 0;
		}
		if (n >= 8) {
			return t;
		}
	}
	throw new Error("never in play");
};

describe("a man moving by himself", () => {
	test("every network there is, football's too, is told what men are told now", () => {
		const dir = "public/img/moves/";
		const files = readdirSync(dir).filter((f: string) =>
			/^mover.*\.bin$/.test(f),
		);
		assert.includeMembers(files, ["mover.bin", "moverFootball.bin"]);
		for (const f of files) {
			const net = readNet(new Uint8Array(gunzipSync(readFileSync(dir + f))));
			assert.isAbove(net.steps, 0, f);
		}
	});

	test("goes where he is told, out of the game's own man and back into him", () => {
		const net = stood();
		const n = framesIn(5000);
		assert.strictEqual(n % 2, 0);
		const st = newStretch(0, n);
		const way = (t: number) => [t * 0.004, Math.sin(t / 900) * 3] as const;
		for (let i = 0; i < PAST; i++) {
			putFrame(st, i, at(...way((i * 1000) / 15)), true, true);
			const k = n - PAST + i;
			putFrame(st, k, at(...way((k * 1000) / 15)), true, true);
		}
		const was = st.X.slice();
		const says = {
			spot: way,
			facing: () => 0,
			ball: () => undefined,
			hoop: (side: number) => side * 40,
			seed: 7,
		};
		let windows = 0;
		while (st.n < st.most) {
			windowMade(net, st, says);
			windows += 1;
		}
		assert(windows * FRAMES >= n);
		for (const [a, b] of [
			[0, PAST * N3],
			[(n - PAST) * N3, n * N3],
		]) {
			assert.deepEqual(st.X.slice(a, b), was.slice(a, b));
		}
		for (let i = 0; i < n; i++) {
			const o = i * N3;
			const [x, y] = way((i * 1000) / 15);
			const hx = (st.X[o + 18]! + st.X[o + 21]!) / 2;
			const hy = (st.X[o + 19]! + st.X[o + 22]!) / 2;
			assert.isBelow(Math.hypot(hx - x, hy - y), 0.6, `frame ${i}`);
		}
		// (The same every time.)
		const again = newStretch(0, n);
		again.X.set(was);
		again.down.fill(1);
		again.n = PAST;
		while (again.n < again.most) {
			windowMade(net, again, says);
		}
		assert.deepEqual(again.X, st.X);
		// (Somebody near him all the while: right where the game has him, his weight
		// on his way.)
		const kept = newStretch(0, n);
		kept.X.set(was);
		kept.down.fill(1);
		kept.n = PAST;
		while (kept.n < kept.most) {
			windowMade(net, kept, { ...says, near: () => 1 });
		}
		for (let i = 2 * PAST; i < n; i++) {
			const o = i * N3;
			const [x, y] = weighed(says, (i * 1000) / 15, i < n - 2 * PAST ? 1 : 0);
			const hx = (kept.X[o + 18]! + kept.X[o + 21]!) / 2;
			const hy = (kept.X[o + 19]! + kept.X[o + 22]!) / 2;
			assert.isBelow(
				Math.hypot(hx - x, hy - y),
				i < n - 2 * PAST ? 0.05 : 0.15,
				`frame ${i}`,
			);
		}
	});

	test("from one window into the next he goes on as he went, not checked in his stride", () => {
		const net = readNet(
			new Uint8Array(gunzipSync(readFileSync("public/img/moves/mover.bin"))),
		);
		const n = framesIn(9000);
		const starts: number[] = [];
		const rest: number[] = [];
		for (const [seed, pace] of [3, 6, 9, 12, 15].entries()) {
			const st = newStretch(0, n);
			const way = (t: number) =>
				[(t / 1000) * pace, Math.sin(t / 1400) * 4] as const;
			for (let i = 0; i < PAST; i++) {
				putFrame(st, i, at(...way((i * 1000) / 15)), true, true);
				const k = n - PAST + i;
				putFrame(st, k, at(...way((k * 1000) / 15)), true, true);
			}
			const begins: number[] = [];
			while (st.n < st.most) {
				if (st.n > PAST) {
					begins.push(st.n);
				}
				windowMade(net, st, {
					spot: way,
					facing: (t) => Math.atan2(Math.cos(t / 1400) * (4 / 1.4), pace),
					ball: () => undefined,
					hoop: (side: number) => side * 40,
					seed,
				});
			}
			const hip = (i: number, c: number) =>
				(st.X[i * N3 + 18 + c]! + st.X[i * N3 + 21 + c]!) / 2;
			// (How much his hips' speed changes there, ft/s: over the frame that begins it
			// and the next.)
			const jolt = (i: number) =>
				Math.hypot(
					...[0, 1].map(
						(c) => (hip(i, c) - 2 * hip(i - 1, c) + hip(i - 2, c)) * 15,
					),
				);
			for (let i = 3 * PAST; i < n - 2 * PAST; i++) {
				(begins.some((b) => i === b || i === b + 1) ? starts : rest).push(
					jolt(i),
				);
			}
		}
		const middle = (l: number[]) =>
			l.toSorted((a, b) => a - b)[Math.floor(l.length / 2)]!;
		assert.isAbove(starts.length, 15);
		assert.isBelow(middle(starts), 1.25 * middle(rest));
	});

	test("a ball higher than his hands get to he jumps for, and comes down again", () => {
		const net = stood({ reaches: true, passes: true });
		// (His hands up at his chest, as men waiting for a ball have them.)
		for (const p of [4, 5]) {
			net.mu[5 + p * 3 + 2] = 4.7;
		}
		const n = framesIn(5000);
		const st = newStretch(0, n);
		for (let i = 0; i < PAST; i++) {
			putFrame(st, i, at(0, 0), true, true);
			putFrame(st, n - PAST + i, at(0, 0), true, true);
		}
		const t = 1800;
		// (1.7 ft over where his arms get to, all the way up.)
		const gets = ARMS_UP + 1.7;
		const says = {
			spot: () => [0, 0] as const,
			facing: () => 0,
			ball: () => undefined,
			plays: (from: number, to: number) =>
				t >= from && t < to
					? [
							{
								t,
								at: [0.6, 0, gets] as const,
								left: false,
								both: true as const,
								gets,
							},
						]
					: [],
			seed: 7,
		};
		while (st.n < st.most) {
			windowMade(net, st, says);
		}
		const foot = (i: number) => st.X[i * N3 + 11 * 3 + 2]!;
		const wrists = (i: number) =>
			(st.X[i * N3 + 4 * 3 + 2]! + st.X[i * N3 + 5 * 3 + 2]!) / 2;
		// (This man is a little shorter than ours are, and is made as long as they are
		// after it: so much higher.)
		assert.approximately(wrists(27), gets, 0.3);
		assert.strictEqual(st.down[27 * 2], 0);
		// (1.7 ft up: .33 s before it and after it he is on the floor.)
		for (const i of [20, 34]) {
			assert.isBelow(foot(i), 0.5, `frame ${i}`);
		}
	});

	test("a ball his arms get to he puts them up for, his feet on the floor", () => {
		const net = stood({ reaches: true, passes: true });
		const gets = ARMS_UP - 0.4;
		const st = newStretch(0, framesIn(3000));
		for (let i = 0; i < PAST; i++) {
			putFrame(st, i, at(0, 0), true, true);
			putFrame(st, st.most - PAST + i, at(0, 0), true, true);
		}
		const t = 1000;
		windowMade(net, st, {
			spot: () => [0, 0],
			facing: () => 0,
			ball: () => undefined,
			plays: (from, to) =>
				t >= from && t < to
					? [{ t, at: [0.6, 0, gets], left: false, both: true, gets }]
					: [],
			seed: 7,
		});
		const z = (p: number) => st.X[15 * N3 + p * 3 + 2]!;
		assert.approximately((z(4) + z(5)) / 2, gets, 0.3);
		assert.isBelow(z(11), 0.5);
	});

	test("told when he leaves the floor and how high, on gravity alone; a ball higher than that leap he goes that much higher in it for", () => {
		const net = stood({ reaches: true, passes: true, leaps: true });
		const [t, high, gets] = [1000, 1, ARMS_UP + 2];
		const made = (leaps: Says["leaps"]) => {
			const st = newStretch(0, framesIn(3000));
			for (let i = 0; i < PAST; i++) {
				putFrame(st, i, at(0, 0), true, true);
				putFrame(st, st.most - PAST + i, at(0, 0), true, true);
			}
			const says: Says = {
				spot: () => [0, 0],
				facing: () => 0,
				ball: () => undefined,
				plays: (from, to) =>
					t >= from && t < to
						? [{ t, at: [0.6, 0, gets], left: false, both: true, gets }]
						: [],
				seed: 7,
				leaps,
			};
			windowMade(net, st, says);
			const told = Array.from({ length: FRAMES }, (_, i) => {
				const o =
					(i >> 1) * 2 * (NX + NC) + (i & 1) * (NX + NC) + NX + 1 + NX + 20;
				return Array.from(net.into.subarray(o, o + 3));
			});
			return { st, told };
		};
		const none = made(undefined);
		assert.isTrue(none.told.flat().every((x) => x === 0));
		const { st, told } = made(() => [{ t, high }]);
		// (The top of it at frame 15; .25 s up, .25 s down.)
		assert.closeTo(told[15]![0]!, high, 1e-6);
		assert.closeTo(told[15]![2]!, 0, 1e-6);
		assert.closeTo(told[12]![0]!, high - 16.1 * 0.2 ** 2, 1e-5);
		assert.deepEqual(
			told[11]!.map((x) => +x.toFixed(3)),
			[0, 1, 0.267],
		);
		assert.closeTo(told[0]![2]!, 1, 1e-6);
		assert.deepEqual(told[26], [0, 0, 0]);
		// (No longer up than he said, however much higher the ball is.)
		const foot = (of: typeof st, i: number) => of.X[i * N3 + 11 * 3 + 2]!;
		assert.isAbove(foot(st, 15), 1);
		assert.isBelow(foot(st, 11), 0.5);
		assert.isBelow(foot(st, 19), 0.5);
		assert.isAbove(foot(none.st, 11), 0.6);
	});

	test("a ball lower than his hands get to in his leap he goes that much lower in it for, his feet no lower than the floor", () => {
		const [t, high] = [1000, 1];
		const made = (gets: number | undefined, off: number) => {
			const net = stood({ reaches: true, passes: true, leaps: true });
			// (Up in the air by himself, so far.)
			for (let p = 0; p < STOOD.length; p++) {
				net.mu[5 + p * 3 + 2]! += off;
			}
			const st = newStretch(0, framesIn(3000));
			for (let i = 0; i < PAST; i++) {
				putFrame(st, i, at(0, 0), true, true);
				putFrame(st, st.most - PAST + i, at(0, 0), true, true);
			}
			windowMade(net, st, {
				spot: () => [0, 0],
				facing: () => 0,
				ball: () => undefined,
				plays: (from, to) =>
					gets !== undefined && t >= from && t < to
						? [{ t, at: [0.6, 0, gets], left: false, both: true, gets }]
						: [],
				seed: 7,
				leaps: () => [{ t, high }],
			});
			const wrists =
				(st.X[15 * N3 + 4 * 3 + 2]! + st.X[15 * N3 + 5 * 3 + 2]!) / 2;
			const sole = Math.min(
				...[12, 13, 14, 15].map((p) => st.X[15 * N3 + p * 3 + 2]!),
			);
			return { wrists, sole };
		};
		const free = made(undefined, 1.6).wrists;
		const less = made(free - 0.4, 1.6);
		// (Made as long as ours are after it: so much higher, wherever it is.)
		assert.approximately(less.wrists, free - 0.4, 0.25);
		assert.approximately(made(free, 1.6).wrists - less.wrists, 0.4, 0.02);
		assert.approximately(made(1, 0.6).sole, 0.05, 0.06);
	});

	test("both his hands to one place, and told closer together where he is round so quick, only as a sport asks for it", () => {
		const net = stood({ reaches: true });
		const told = (more: Partial<Says>) => {
			const st = newStretch(0, framesIn(3000));
			for (let i = 0; i < PAST; i++) {
				putFrame(st, i, at(0, 0), true, true);
				putFrame(st, st.most - PAST + i, at(0, 0), true, true);
			}
			windowMade(net, st, {
				spot: () => [0, 0],
				facing: () => 0,
				ball: () => undefined,
				seed: 7,
				...more,
			});
			const frame = (t: number) =>
				net.into.subarray((t >> 1) * 2 * (NX + NC) + (t & 1) * (NX + NC) + NX);
			return Array.from({ length: FRAMES - 8 }, (_, t) =>
				frame(t).slice(0, NC),
			);
		};
		const spots = (c: Float32Array[]) => c.filter((x) => x[1 + NX + 6]).length;
		const plain = told({});
		const close = told({ close: (t) => t > 1000 && t < 2000 });
		assert.isAbove(spots(close), spots(plain) + 2);
		const reach = { t: 1600, at: [1, 0, 5] as const, left: true };
		const side = (c: Float32Array[]) => c[10]!.slice(NC - 7, NC - 1);
		assert.closeTo(side(told({ reach: () => reach }))[5]!, -1, 1e-6);
		const both = side(told({ reach: () => ({ ...reach, both: true }) }));
		assert.closeTo(both[0]!, 1, 1e-6);
		assert.closeTo(both[5]!, 0, 1e-6);
	});

	test("held and brought down: whose hands, where the other is from him, how far down - and nothing of it in a sport that never says so", () => {
		const net = stood({ reaches: true });
		const told = (more: Partial<Says>) => {
			const st = newStretch(0, framesIn(3000));
			for (let i = 0; i < PAST; i++) {
				putFrame(st, i, at(0, 0), true, true);
				putFrame(st, st.most - PAST + i, at(0, 0), true, true);
			}
			windowMade(net, st, {
				spot: () => [0, 0],
				facing: () => 0,
				ball: () => undefined,
				seed: 7,
				...more,
			});
			const o = 10 * (NX + NC) + NX + 1 + NX;
			return [14, 15, 16, 18, 19, 20].map((k) => net.into[o + k]!);
		};
		assert.deepEqual(told({}), [0, 0, 0, 0, 0, 0]);
		assert.deepEqual(told({ floor: () => undefined }), [0, 0, 0, 0, 0, 0]);
		const held = told({
			floor: () => ({
				hold: -1,
				x: 1.5,
				y: 0,
				down: 0.5,
				front: 1,
				rises: false,
			}),
		});
		assert.strictEqual(held[0], -1);
		assert.closeTo(Math.hypot(held[1]!, held[2]!), 0.5, 1e-6);
		assert.deepEqual(held.slice(3), [0.5, 1, 0]);
		const up = told({
			floor: () => ({
				hold: 0,
				x: 9,
				y: 9,
				down: 0.25,
				front: -1,
				rises: true,
			}),
		});
		assert.deepEqual(up, [0, 0, 0, 0.25, -1, 1]);
	});

	test("laid in, his hand goes where it is told with his arm no more bent for it", () => {
		const net = stood({ passes: true, asMen: true });
		// (His right arm from its shoulder to its wrist as the ball goes, him told of a
		// place half that far out from it.)
		const arm = (more?: Partial<Reach>) => {
			const st = newStretch(0, framesIn(3000));
			for (let i = 0; i < PAST; i++) {
				putFrame(st, i, at(0, 0), true, true);
				putFrame(st, st.most - PAST + i, at(0, 0), true, true);
			}
			const [from, to] = [STOOD[1]!, STOOD[5]!];
			const half = from.map((v, c) => (v! + to[c]!) / 2);
			windowMade(net, st, {
				spot: () => [0, 0],
				facing: () => 0,
				ball: () => undefined,
				seed: 7,
				plays: (t0, t1) =>
					more && t0 <= 1600 && t1 > 1600
						? [
								{
									t: 1600,
									at: half as [number, number, number],
									left: false,
									...more,
								},
							]
						: [],
			});
			const q = (point: number, c: number) => st.X[24 * N3 + point * 3 + c]!;
			return Math.hypot(...[0, 1, 2].map((c) => q(5, c) - q(1, c)));
		};
		const own = arm();
		assert.isBelow(arm({}), own * 0.7);
		assert.isAbove(arm({ laid: true }), own * 0.9);
	});

	test("half round between two of the game's own frames, he is told of those between", () => {
		const told = [0, 1, 4, 7];
		// (A frame is a fifteenth of a second: 850 degrees a second, and a turn into a cut.)
		const spin = (i: number) => Math.atan2(Math.sin(i), Math.cos(i));
		assert.isTrue(roundBetween(told, spin));
		assert.isTrue(roundBetween(told, (i) => -spin(i)));
		assert.isFalse(roundBetween(told, (i) => i * 0.2));
		assert.isFalse(roundBetween(told, () => 3));
	});
	test("a foot down stays where it came down", () => {
		const n = 24;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2);
		for (let i = 0; i < n; i++) {
			X.set(at(i * 0.03, 0), i * N3);
			down[i * 2] = i >= 10 && i < 18 ? 1 : 0;
			down[i * 2 + 1] = i < 9 ? 1 : 0;
		}
		const was = X.slice(0, 8 * N3);
		feetHeld(X, down, n, 8);
		assert.deepEqual(X.slice(0, 8 * N3), was);
		const ankle = (i: number, p: number) =>
			X.slice(i * N3 + p * 3, i * N3 + p * 3 + 3);
		for (let i = 11; i < 18; i++) {
			for (let c = 0; c < 3; c++) {
				assert.closeTo(ankle(i, 11)[c]!, ankle(10, 11)[c]!, 0.02, `right ${i}`);
			}
		}
	});

	test("he stands flat, his heel comes up last, and he lands flat", () => {
		const n = 24;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2);
		for (let i = 0; i < n; i++) {
			X.set(at(i * 0.4, 0), i * N3);
			const is = i >= 12 && i < 18;
			down[i * 2] = is ? 1 : 0;
			// (Right foot: put down at frame 12, his heel up over his toes from 16 on.)
			const toes = [X[i * N3 + 39]!, X[i * N3 + 40]!] as const;
			for (const p of [11, 13, 15]) {
				const q = i * N3 + p * 3;
				X[q] = X[q]! + (is ? (14 - i) * 0.4 : 0);
			}
			if (i === 16 || i === 17) {
				const up = i === 16 ? 0.4 : 0.8;
				for (const p of [11, 15]) {
					const q = i * N3 + p * 3;
					const back = toes[0] + (14 - i) * 0.4 - X[q]!;
					const z = X[q + 2]! - X[i * N3 + 41]!;
					X[q] = X[q]! + back - (back * Math.cos(up) - z * Math.sin(up));
					X[q + 2] = X[i * N3 + 41]! + back * Math.sin(up) + z * Math.cos(up);
				}
			}
		}
		feetHeld(X, down, n, 8);
		const z = (i: number, p: number) => X[i * N3 + p * 3 + 2]!;
		assert.isBelow(z(14, 15), 0.2);
		assert.isAbove(z(16, 15), z(14, 15) + 0.1);
		assert.isAbove(z(17, 15), z(16, 15) + 0.1);
		for (let i = 13; i < 18; i++) {
			for (let c = 0; c < 3; c++) {
				assert.closeTo(
					X[i * N3 + 39 + c]!,
					X[12 * N3 + 39 + c]!,
					0.02,
					`toes ${i}`,
				);
			}
		}
		// (Still going the last frames before it is down, his heel comes down with them.)
		assert.isBelow(z(10, 15), z(8, 15) - 0.08);
		assert.isBelow(z(11, 15), z(8, 15) - 0.08);
	});

	test("a foot going is off the floor, his heel up; stood, it is down", () => {
		const n = 30;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2);
		for (let i = 0; i < n; i++) {
			// (6 ft/s, both feet flat all the while, his left said to be down though
			// it goes.)
			X.set(at(i * 0.4, 0), i * N3);
			down[i * 2 + 1] = 1;
		}
		feetHeld(X, down, n, 8, 22);
		const z = (i: number, p: number) => X[i * N3 + p * 3 + 2]!;
		for (let i = 9; i < 21; i++) {
			assert.isAbove(z(i, 13), 0.07, `toes ${i}`);
			assert.isAbove(z(i, 15), 0.3, `heel ${i}`);
		}
		// (Never dragged from one stand to the next: a step between.)
		let steps = 0;
		for (let i = 9; i < 21; i++) {
			const goes = Math.abs(X[i * N3 + 36]! - X[(i - 1) * N3 + 36]!);
			if (goes > 0.2) {
				steps += 1;
				assert.isAbove(Math.max(z(i, 14), z(i - 1, 14)), 0.12, `left ${i}`);
			}
		}
		assert.isAbove(steps, 0);
	});

	test("a foot goes round his other shin no quicker than a foot does, and back as it stands", () => {
		const n = 30;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2);
		for (let i = 0; i < n; i++) {
			X.set(at(i * 0.15, 0), i * N3);
			down[i * 2] = 1;
			down[i * 2 + 1] = i < 12 || i >= 17 ? 1 : 0;
			// (His right foot stood at one spot, his left going by on the far side of it
			// and back over as it comes down.)
			const u = Math.max(0, Math.min(1, (i - 11) / 6));
			for (const r of [11, 13, 15]) {
				const R = i * N3 + r * 3;
				const L = R - 3;
				const gap = X[L + 1]! - X[R + 1]!;
				X[R] = X[R]! + (15 - i) * 0.15;
				X[L] = X[R]! - 1 + u * 1.6;
				X[L + 1] =
					X[R + 1]! +
					(down[i * 2 + 1] ? gap : -0.9 * Math.sin(u * Math.PI * 0.9));
			}
		}
		const was = X.slice();
		feetHeld(X, down, n, 8);
		const moved = (i: number) =>
			Math.hypot(
				X[i * N3 + 30]! - was[i * N3 + 30]!,
				X[i * N3 + 31]! - was[i * N3 + 31]!,
			);
		for (let i = 9; i < n; i++) {
			assert.isBelow(Math.abs(moved(i) - moved(i - 1)), 0.95, `frame ${i}`);
		}
	});

	test("a runner's sole comes down out of the air onto its spot, and is up sooner the faster he goes", () => {
		const n = 30;
		// (His right foot from a stride behind him to one ahead over frames 12 to 20, an
		// inch off the floor all the way.)
		const soles = (pace: number) => {
			const X = new Float64Array(n * N3);
			const down = new Uint8Array(n * 2);
			const foot = (i: number) => {
				const u = Math.max(0, Math.min(1, (i - 12) / 8));
				return (pace * (i < 16 ? 12 : 20)) / 15 + (u - (i < 16 ? 0 : 1)) * 3;
			};
			for (let i = 0; i < n; i++) {
				X.set(at((i * pace) / 15, 0), i * N3);
				down[i * 2] = i <= 12 || i >= 20 ? 1 : 0;
				for (const p of [11, 13, 15]) {
					const q = i * N3 + p * 3;
					X[q] = X[q]! - (i * pace) / 15 + foot(i);
					X[q + 2] = X[q + 2]! + (down[i * 2] ? 0 : 1 / 12);
				}
				X[i * N3 + 20]! -= 0.6;
				X[i * N3 + 23]! -= 0.6;
			}
			feetHeld(X, down, n, 8);
			return (i: number) =>
				Math.min(X[i * N3 + 41]!, X[i * N3 + 47]!) -
				Math.min(X[20 * N3 + 41]!, X[20 * N3 + 47]!);
		};
		const [runs, sprints, creeps] = [soles(10), soles(16), soles(1)];
		// (.4 ft from where it lands, real men's are an inch and a half off it.)
		assert.isAbove(runs(19), 0.1);
		assert.isBelow(runs(19), 0.2);
		assert.isAbove(sprints(14), runs(14) + 0.15);
		assert.closeTo(creeps(19), 1 / 12, 0.04);
		assert.closeTo(runs(20), 0, 0.01);
		// (Between two frames as well: more of its height left than of its way.)
		assert.isAbove(rising(0.5, 0.4, true), 0.65);
		assert.closeTo(rising(1, 0.4, true), 1, 1e-9);
		assert.closeTo(rising(0, 0.4, true), 0, 1e-9);
		assert.closeTo(rising(0.5, 0, false), 0.5, 1e-9);
	});

	test("a foot in the air comes along with him, and does not pull him down", () => {
		const n = 40;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2);
		for (let i = 0; i < n; i++) {
			// (Both his feet half a foot further from his hips than a leg is long, from
			// the 20th frame up in the air.)
			X.set(at(0, 0), i * N3);
			down[i * 2] = i < 18 ? 1 : 0;
			down[i * 2 + 1] = i < 18 ? 1 : 0;
			if (i >= 20) {
				for (let p = 0; p < N3 / 3; p++) {
					const off = p >= 10 ? 1.5 : 2;
					X[i * N3 + p * 3 + 2] = X[i * N3 + p * 3 + 2]! + off;
				}
			}
		}
		const hips = (i: number) => X[i * N3 + 6 * 3 + 2]!;
		const was = hips(32);
		feetHeld(X, down, n, 8);
		assert.closeTo(hips(32), was, 0.02);
	});

	test("gone on past the foot he stands on he is up on its toes, as tall as he was", () => {
		const n = 40;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2);
		for (let i = 0; i < n; i++) {
			// (6 ft/s; his left foot down from under him till he is well past it, flat.)
			X.set(at(i * 0.4, 0), i * N3);
			for (let p = 0; p < N3 / 3; p++) {
				if (p < 10 || p > 15) {
					X[i * N3 + p * 3 + 2] = X[i * N3 + p * 3 + 2]! + 0.1;
				}
			}
			const is = i >= 16 && i < 21;
			down[i * 2 + 1] = is ? 1 : 0;
			if (is) {
				for (const p of [10, 12, 14]) {
					X[i * N3 + p * 3] = X[i * N3 + p * 3]! + (17 - i) * 0.4;
				}
			}
		}
		const z = (i: number, p: number) => X[i * N3 + p * 3 + 2]!;
		const was = z(20, 6);
		feetHeld(X, down, n, 8);
		assert.isAbove(z(20, 6), was - 0.09);
		assert.isAbove(z(20, 14), z(17, 14) + 0.08);
		assert.closeTo(z(20, 12), z(17, 12), 0.02);
	});

	test("speeding up he comes up as he pushes, his leg all but straight; at one pace he does not", () => {
		const n = 40;
		const pushed = (hard: boolean) => {
			const X = new Float64Array(n * N3);
			const down = new Uint8Array(n * 2);
			// (Sunk half a foot; his left foot down from under him till he is well
			// past it. At 5 ft/s as he leaves it, either from there all along or from 2.)
			let x = 0;
			const went: number[] = [];
			for (let i = 0; i < n; i++) {
				went.push(x);
				x += (hard ? 5 - Math.max(0, 20 - i) * 0.6 : 5) / 15;
			}
			for (let i = 0; i < n; i++) {
				X.set(at(went[i]!, 0), i * N3);
				for (let p = 0; p < N3 / 3; p++) {
					if (p < 10 || p > 15) {
						X[i * N3 + p * 3 + 2] = X[i * N3 + p * 3 + 2]! - 0.5;
					}
				}
				const is = i >= 15 && i < 21;
				down[i * 2 + 1] = is ? 1 : 0;
				if (is) {
					for (const p of [10, 12, 14]) {
						X[i * N3 + p * 3] = X[i * N3 + p * 3]! + went[20]! - went[i]! - 1.2;
					}
				}
			}
			const was = X.slice();
			feetHeld(X, down, n, 8);
			const q = (Q: Float64Array, i: number, p: number, c: number) =>
				Q[i * N3 + p * 3 + c]!;
			const long = Math.hypot(
				...[0, 1, 2].map((c) => q(X, 20, 6, c) - q(X, 20, 10, c)),
			);
			return [long / LEG, q(X, 20, 6, 2) - q(was, 20, 6, 2)] as const;
		};
		const [leg, up] = pushed(true);
		const [own, level] = pushed(false);
		assert.isAbove(leg, own + 0.05);
		assert.isAbove(leg, 0.93);
		assert.closeTo(up, 0.15, 0.1);
		assert.closeTo(level, 0, 0.01);
	});

	describe("steps as quick as real men's", () => {
		// (Stood at frame 10, his left foot is down again `far` ahead at frame `lands`.)
		const n = 40;
		const stepped = (far: number, lands: number, pace: number, up = false) => {
			const X = new Float64Array(n * N3);
			const down = new Uint8Array(n * 2).fill(1);
			for (let i = 0; i < n; i++) {
				X.set(at(0, 0), i * N3);
				const u = Math.max(0, Math.min(1, (i - 10) / (lands - 10)));
				down[i * 2 + 1] = u > 0 && u < 1 ? 0 : 1;
				for (const p of [10, 12, 14]) {
					X[i * N3 + p * 3] = X[i * N3 + p * 3]! + far * u;
				}
			}
			const own = X.slice();
			quickSteps(
				X,
				down,
				n,
				8,
				n,
				15,
				() => pace,
				() => up,
			);
			let off = 0;
			for (let i = 0; i < n; i++) {
				off += down[i * 2 + 1]! ? 0 : 1;
			}
			return { X, own, down, off };
		};
		const x = (Y: Float64Array, i: number) => Y[i * N3 + 36]!;

		test("a foot too long on its way stands longer, and goes as far", () => {
			const { X, own, off } = stepped(1.2, 17, 2);
			assert.isBelow(off, 5);
			assert.isAbove(off, 1);
			assert.strictEqual(x(X, 10), x(own, 10));
			for (let i = 17; i < n; i++) {
				assert.strictEqual(x(X, i), x(own, i), `${i}`);
			}
			// (Never back on itself.)
			for (let i = 11; i < 18; i++) {
				assert.isAtLeast(x(X, i), x(X, i - 1) - 1e-9, `${i}`);
			}
		});

		test("the game's own man down for a while already, he came down then", () => {
			// (Off at 10, the game's again from frame 17 on, when that one has been on his
			// left foot for three frames.)
			const lands = (by: number) => {
				const { own, down } = stepped(1.2, 17, 14);
				for (let i = 0; i < n; i++) {
					own[i * N3 + 20]! -= 0.4;
				}
				quickSteps(
					own,
					down,
					n,
					8,
					17,
					15,
					() => 14,
					() => false,
					[0, by],
				);
				return down;
			};
			assert.strictEqual(lands(0)[16 * 2 + 1], 0);
			const down = lands(3);
			assert.deepEqual(
				[13, 14, 15, 16].map((i) => down[i * 2 + 1]),
				[0, 1, 1, 1],
			);
		});

		test("one quick enough, a runner's and one up in a leap are his own", () => {
			for (const { X, own } of [
				stepped(1.2, 14, 2),
				stepped(1.2, 17, 14),
				stepped(1.2, 17, 2, true),
			]) {
				assert.deepEqual(X, own);
			}
		});

		test("speeding up he stays on it till his leg is all but straight, at one pace no longer", () => {
			// (Up to 10 ft/s from frame 4, or at 10 all along; his left foot let go of a quarter
			// of a leg behind him, down again as far ahead ten frames on.)
			const goes = (hard: boolean) => {
				const pace = (t: number) =>
					hard ? Math.max(0, Math.min(10, (t - 4) * 0.5)) : 10;
				const X = new Float64Array(n * N3);
				const down = new Uint8Array(n * 2).fill(1);
				const hips: number[] = [];
				for (let i = 0; i < n; i++) {
					hips.push(i === 0 ? 0 : hips[i - 1]! + pace(i - 0.5) / 15);
				}
				const b = hips.findIndex((x, i) => i > 9 && x - hips[9]! > 0.9);
				const c = b + 10;
				for (let i = 0; i < n; i++) {
					X.set(at(hips[i]!, 0), i * N3);
					// (His hips where a man going hard has them.)
					X[i * N3 + 20] = X[i * N3 + 20]! - 0.4;
					const u = Math.max(0, Math.min(1, (i - b) / (c - b)));
					down[i * 2] = i < b - 4 || i > b + 5 ? 1 : 0;
					down[i * 2 + 1] = u > 0 && u < 1 ? 0 : 1;
					const foot = hips[b]! - 0.8 + (hips[c]! + 0.8 - hips[b]!) * u;
					for (const p of [10, 12, 14]) {
						X[i * N3 + p * 3] = foot + STOOD[p]![0]!;
					}
				}
				quickSteps(X, down, n, 8, n, 15, pace, () => false);
				let e = b;
				while (down[(e + 1) * 2 + 1]) {
					e++;
				}
				const long = (i: number) =>
					Math.hypot(
						...[0, 1, 2].map((k) => X[i * N3 + 18 + k]! - X[i * N3 + 30 + k]!),
					) / 3.05;
				return { more: e - b, was: long(b), long: long(e) };
			};
			const hard = goes(true);
			assert.isAtLeast(hard.more, 1);
			assert.isAbove(hard.long, 0.955);
			assert.isBelow(hard.long, 0.999);
			assert.isAbove(hard.long, hard.was);
			assert.strictEqual(goes(false).more, 0);
		});

		test("a foot with nowhere to go stays where it is", () => {
			const { X, own, off } = stepped(0.15, 13, 1);
			assert.strictEqual(off, 0);
			assert.strictEqual(x(X, 20), x(own, 10));
		});
	});

	describe("legs a real man could have", () => {
		const n = 40;
		const stands = (hips: (i: number) => number) => {
			const X = new Float64Array(n * N3);
			for (let i = 0; i < n; i++) {
				X.set(at(hips(i), 0), i * N3);
			}
			return { X, down: new Uint8Array(n * 2).fill(1) };
		};
		const LEFT = [10, 12, 14];

		test("caught between two frames his leg is as long as it is, bent the way it was", () => {
			const long = (X: Float64Array, p: number, q: number) =>
				Math.hypot(...[0, 1, 2].map((c) => X[p * 3 + c]! - X[q * 3 + c]!));
			// (The knee halfway from one bent one to another, and a foot too far off.)
			for (const [knee, foot] of [
				[[-0.3, 0, 0], 0],
				[[0, 0, 0], 0.6],
			] as const) {
				const X = at(0, 0);
				const [thigh, shin] = [long(X, 6, 8), long(X, 8, 10)];
				knee.forEach((by, c) => {
					X[24 + c] = X[24 + c]! + by;
				});
				X[30] = X[30]! - foot;
				legWhole(X, [8, 10, 12, 14], thigh, shin);
				assert.closeTo(long(X, 6, 8), thigh, 0.02);
				assert.closeTo(long(X, 8, 10), shin, 0.02);
				assert.isAbove(X[24]!, X[18]!);
			}
		});

		test("nobody turns round in a frame, and he is where he was going to be round", () => {
			const { X } = stands(() => 0);
			for (let i = 20; i < n; i++) {
				for (let p = i * N3; p < (i + 1) * N3; p += 3) {
					X[p] = -X[p]!;
					X[p + 1] = -X[p + 1]!;
				}
			}
			const own = X.slice();
			turnsRound(X, n, 8, n, 15);
			for (let i = 9; i < n; i++) {
				const by = facingOf(X, i * N3) - facingOf(X, (i - 1) * N3);
				const turned = Math.abs(Math.atan2(Math.sin(by), Math.cos(by)));
				assert.isBelow((turned * 180 * 15) / Math.PI, 625, `${i}`);
			}
			for (const i of [8, 12, 28, 39]) {
				for (let p = i * N3; p < (i + 1) * N3; p++) {
					assert.closeTo(X[p]!, own[p]!, 1e-6);
				}
			}
		});

		test("on the go he comes down on a step; up in a leap he does not", () => {
			for (const leaps of [false, true]) {
				const { X, down } = stands((i) => i * 0.6);
				// (His left foot half as fast as he goes about frame 20, neither down.)
				for (let i = 0; i < n; i++) {
					for (const p of LEFT) {
						const q = i * N3 + p * 3;
						X[q] = X[q]! - Math.max(-0.6, Math.min(0.6, (i - 20) * 0.3));
					}
					if (i > 14 && i < 26) {
						down[i * 2] = 0;
						down[i * 2 + 1] = 0;
					}
				}
				comesDown(
					X,
					down,
					n,
					8,
					n,
					15,
					() => 9,
					() => leaps,
					(t, s) => (s ? 0.4 : 0.1) - Math.abs(t - 20) * 0.01,
				);
				assert.strictEqual(down[20 * 2 + 1], leaps ? 0 : 1);
				assert.strictEqual(down[20 * 2], 0);
			}
		});

		test("the longer off the floor, the less it has to look like a step; the other foot first", () => {
			// (Both as fast as he goes, half a foot up, his right the surer, and down either side.)
			const steps = (long: number) => {
				const { X, down } = stands((i) => i * 0.6);
				for (let i = 15; i < 15 + long; i++) {
					down.fill(0, i * 2, i * 2 + 2);
					for (let p = 10; p < 16; p++) {
						X[i * N3 + p * 3 + 2] = X[i * N3 + p * 3 + 2]! + 0.45;
					}
				}
				down[14 * 2 + 1] = 0;
				down[(15 + long) * 2 + 1] = 0;
				comesDown(
					X,
					down,
					n,
					8,
					n,
					15,
					() => 9.5,
					() => false,
					(_, s) => (s ? -0.3 : -0.1),
				);
				return Array.from(down.slice(30, (15 + long) * 2));
			};
			assert.notInclude(steps(3), 1);
			const long = steps(8);
			assert.include(long, 1);
			assert.strictEqual(long.indexOf(1) % 2, 1);
		});

		test("a foot comes down on its own side, not across the other", () => {
			const { X, down } = stands(() => 0);
			for (let i = 10; i < n; i++) {
				const u = Math.min(1, (i - 10) / 6);
				down[i * 2 + 1] = u > 0 && u < 1 ? 0 : 1;
				for (const p of LEFT) {
					X[i * N3 + p * 3 + 1] = X[i * N3 + p * 3 + 1]! - 1.1 * u;
				}
			}
			assert.isBelow(X[20 * N3 + 31]!, X[20 * N3 + 34]!);
			ownSide(X, down, n, 8, n);
			for (let i = 16; i < n; i++) {
				assert.isAtLeast(X[i * N3 + 31]! - X[i * N3 + 34]!, 0.29, `${i}`);
			}
		});

		test("a foot swings round the other leg, not through it, to the same place", () => {
			const { X, down } = stands(() => 0);
			// (From behind to ahead of him, right over where the other stands.)
			for (let i = 0; i < n; i++) {
				const u = Math.max(0, Math.min(1, (i - 12) / 8));
				down[i * 2 + 1] = u > 0 && u < 1 ? 0 : 1;
				for (const p of LEFT) {
					const q = i * N3 + p * 3;
					X[q] = X[q]! - 1.4 + 2.8 * u;
					X[q + 1] = X[q + 1]! - 0.8 * Math.sin(Math.PI * u);
				}
			}
			const own = X.slice();
			goesRound(X, down, n, 8, n);
			let near = Infinity;
			for (let i = 12; i < 21; i++) {
				const q = i * N3;
				near = Math.min(
					near,
					Math.hypot(X[q + 30]! - X[q + 33]!, X[q + 31]! - X[q + 34]!),
				);
			}
			assert.isAbove(near, 0.3);
			for (const i of [11, 12, 20, 30]) {
				assert.strictEqual(X[i * N3 + 31], own[i * N3 + 31], `${i}`);
			}
		});

		test("an arm swings round him, not through him, as long as it is", () => {
			const X = new Float64Array(9 * N3);
			for (let i = 0; i < 9; i++) {
				X.set(at(0, 0), i * N3);
				// (His left hand from ahead of him to behind, through his belly.)
				X.set([0, 0.5, 3.95], i * N3 + 6);
				X.set([0.8 - 0.2 * i, 0, 3.7], i * N3 + 12);
				X.set([0.9 - 0.2 * i, 0, 3.5], i * N3 + 54);
			}
			const own = X.slice();
			armsRound(X, 0, 9);
			const long = (Y: Float64Array, p: number, q: number) =>
				Math.hypot(...[0, 1, 2].map((c) => Y[p + c]! - Y[q + c]!));
			for (let i = 0; i < 9; i++) {
				const o = i * N3;
				assert.isAbove(Math.hypot(X[o + 12]!, X[o + 13]!), 0.36, `${i}`);
				assert.closeTo(long(X, o + 12, o + 6), long(own, o + 12, o + 6), 1e-6);
				assert.closeTo(long(X, o + 6, o), long(own, o + 6, o), 1e-6);
			}
			assert.isAbove(X[4 * N3 + 13]!, 0.3);
		});

		test("no foot darts to where it comes down", () => {
			// (Four feet in seven frames: quicker by the film, and there no faster than a foot goes.)
			const { X, down } = stands((i) => i * 0.2);
			for (let i = 0; i < n; i++) {
				const u = Math.max(0, Math.min(1, (i - 10) / 7));
				down[i * 2 + 1] = u > 0 && u < 1 ? 0 : 1;
				for (const p of LEFT) {
					X[i * N3 + p * 3] = STOOD[p]![0]! + 1.6 + 4 * u;
				}
			}
			quickSteps(
				X,
				down,
				n,
				8,
				n,
				15,
				() => 3,
				() => false,
			);
			for (let i = 11; i < n; i++) {
				const went = X[i * N3 + 30]! - X[(i - 1) * N3 + 30]!;
				assert.isBelow(went * 15, 26, `${i}`);
			}
		});
	});

	test("stood with the ball in both hands he turns on the one foot, and on that one still in the next window", () => {
		const n = 30;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2).fill(1);
		for (let i = 0; i < n; i++) {
			X.set(at(i * 0.05, 0), i * N3);
		}
		// (His left foot steps, his right only slides.)
		for (let i = 12; i < n; i++) {
			down[i * 2 + 1] = i % 4 === 0 ? 1 : 0;
			for (const p of [10, 12, 14]) {
				X[i * N3 + p * 3] = X[i * N3 + p * 3]! + (i - 11) * 0.1;
			}
		}
		const own = X.slice();
		const holds = (t: number) => t >= 10 && t < 24;
		const x = (Y: Float64Array, t: number, p: number) => Y[t * N3 + p * 3]!;
		const foot = pivotHeld(X, down, n, 8, 20, holds, -1);
		assert.strictEqual(foot, 0);
		assert.strictEqual(pivotHeld(X, down, n, 20, n, holds, foot), -1);
		for (let t = 10; t < 24; t++) {
			assert.closeTo(x(X, t, 11), x(own, 9, 11), 1e-9, `right ${t}`);
			assert.strictEqual(down[t * 2], 1);
			assert.strictEqual(x(X, t, 10), x(own, t, 10), `left ${t}`);
		}
		// (Free of it, back to its own way.)
		assert.isAbove(x(X, 25, 11), x(X, 23, 11));
		assert.strictEqual(x(X, 29, 11), x(own, 29, 11));
	});

	test("turning round on a foot he stands on, it turns on its ball with him", () => {
		const n = 30;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2).fill(1);
		const man = at(0, 0);
		for (let i = 0; i < n; i++) {
			// (A third of the way round in a second, his feet left as they were.)
			const by = Math.max(0, i - 8) * 0.14;
			const [cos, sin] = [Math.cos(by), Math.sin(by)];
			for (let p = 0; p < N3; p += 3) {
				const feet = p >= 30 && p < 48;
				const [x, y] = [man[p]!, man[p + 1]!];
				X[i * N3 + p] = feet ? x : x * cos - y * sin;
				X[i * N3 + p + 1] = feet ? y : x * sin + y * cos;
				X[i * N3 + p + 2] = man[p + 2]!;
			}
		}
		feetHeld(X, down, n, 8, n);
		const c = (t: number, p: number, k: number) => X[t * N3 + p * 3 + k]!;
		for (let t = 9; t < n; t++) {
			for (const [toe, heel] of [
				[12, 14],
				[13, 15],
			] as const) {
				const points = Math.atan2(
					c(t, toe, 1) - c(t, heel, 1),
					c(t, toe, 0) - c(t, heel, 0),
				);
				const off = points - facingOf(X, t * N3);
				assert.isBelow(
					Math.abs(Math.atan2(Math.sin(off), Math.cos(off))),
					0.9,
					`${t}`,
				);
				// (The ball of it where it was.)
				assert.closeTo(c(t, toe, 0), man[toe * 3]!, 0.1);
				assert.closeTo(c(t, toe, 1), man[toe * 3 + 1]!, 0.1);
			}
		}
	});

	test("gone further from the foot he turns on than his leg reaches, he has stepped", () => {
		const n = 30;
		const X = new Float64Array(n * N3);
		const down = new Uint8Array(n * 2).fill(1);
		for (let i = 0; i < n; i++) {
			X.set(at(Math.max(0, i - 8) * 0.2, 0), i * N3);
		}
		pivotHeld(X, down, n, 8, n, () => true, 0);
		const gap = (t: number) => {
			const c = (p: number, k: number) => X[t * N3 + p * 3 + k]!;
			return Math.hypot(c(7, 0) - c(11, 0), c(7, 1) - c(11, 1));
		};
		assert.closeTo(X[11 * N3 + 33]!, X[8 * N3 + 33]!, 1e-9);
		for (let t = 8; t < n; t++) {
			assert.isBelow(gap(t), 2.2, `${t}`);
		}
	});

	test("the man with the ball too, taught to be, at a run as well: his own hand on it, but behind his back", () => {
		const { tl } = compile("mover", 24);
		const pids = [...tl.tracks.keys()];
		const from = inPlay(tl, pids);
		setNet(stood({ handles: true, passes: true }));
		const body = bodyOf(78);
		let held = 0;
		let dribbled = 0;
		let ran = 0;
		let had = 0;
		try {
			for (let i = 0; i < 960; i++) {
				const t = from + i * 50;
				const on = pids.filter((pid) => shownAt(tl, pid, t));
				for (const bit of selvesAhead(tl, on, t, i === 0)) {
					bit();
				}
				inOnePicture(() => {
					for (const pid of on) {
						const st = evalPlayer(tl, pid, t);
						if (!st.moved || st.moved.w < 1) {
							continue;
						}
						assert(st.moved.j.every(Number.isFinite));
						held += st.holding ? 1 : 0;
						if (st.dribble === undefined) {
							continue;
						}
						dribbled += 1;
						const b = evalPlayer(tl, pid, t + 200);
						ran += Math.hypot(b.x - st.x, b.y - st.y) > 9 * 0.2 ? 1 : 0;
						assert.strictEqual(
							Math.max(...st.moved.hands!) > 0,
							st.round !== undefined,
						);
						// (In his hand, the ball is where that is: going over to the other,
						// round in front of him.)
						const hand = dribblesWith(st)!;
						const [off, back] = st.inHand!;
						if (
							!st.round &&
							!st.dribbleFrom &&
							(st.dribble < off || st.dribble > back)
						) {
							const sk = skeleton(body, poseOf(st));
							const { end } = hand === "R" ? sk.armR : sk.armL;
							const ball = toBody(
								st,
								evalBall(tl, t, () => body),
							);
							assert.isBelow(
								Math.hypot(end.f - ball.f, end.s - ball.s, end.u - ball.u),
								1.3,
							);
							had += 1;
						}
					}
				});
			}
		} finally {
			setNet(undefined);
		}
		assert.isAbove(held, 5);
		assert.isAbove(dribbled, 10);
		assert.isAbove(ran, 10);
		assert.isAbove(had, 10);
	});

	test("taught to catch and throw, he does both himself, and a board, and the ball is between his own hands", () => {
		const { tl } = compile("mover", 24);
		setNet(stood({ handles: true, passes: true }));
		const body = bodyOf(78);
		const kinds = new Set<string>();
		let his = 0;
		let all = 0;
		let went = 0;
		try {
			for (const [pid, plays] of playsOf(tl)) {
				for (const { kind, t } of plays) {
					kinds.add(kind);
					for (let q = t - 1500; q <= t; q += 50) {
						for (const bit of selvesAhead(tl, [pid], q, false)) {
							bit();
						}
					}
					all += 1;
					inOnePicture(() => {
						const st = evalPlayer(tl, pid, kind === "throw" ? t - 1 : t + 1);
						if ((st.moved?.holds ?? 0) < 0.99) {
							return;
						}
						his += 1;
						assert(st.holding || st.grip! > 0.9);
						const { sk, ball } = holdOf(st, body, poseOf(st));
						const off = [sk.armR.end, sk.armL.end].map((h) =>
							Math.hypot(h.f - ball.f, h.s - ball.s, h.u - ball.u),
						);
						assert.isBelow(Math.min(...off), 0.75);
					});
					// (Thrown, his hands go on through it for a while.)
					const sentAt = (q: number) =>
						inOnePicture(() => evalPlayer(tl, pid, q).moved?.sent?.w ?? 0);
					if (kind === "throw") {
						went = Math.max(went, sentAt(t + 200));
						assert.strictEqual(sentAt(t - 1), 0);
					}
				}
			}
		} finally {
			setNet(undefined);
		}
		assert.isAbove(all, 10);
		assert.isAbove(his / all, 0.6);
		assert(kinds.has("board"), "no board of theirs");
		assert.isAbove(went, 0.9);
	});

	test("taught to go to the rim, he lays it in and throws it down himself, the ball in his hands till it goes", () => {
		const { tl } = compile("rim", 24);
		const body = bodyOf(78);
		let all = 0;
		let his = 0;
		setNet(stood({ handles: true, passes: true, leaps: true, finishes: true }));
		try {
			assert(
				![...playsOf(tl).values()].flat().some((p) => p.kind === "finish"),
				"his, and he was never taught it",
			);
			for (const [pid, plays] of playsOf(tl, true)) {
				for (const { kind, t, act } of plays) {
					if (kind !== "finish") {
						continue;
					}
					for (let q = t - 2500; q <= t; q += 50) {
						for (const bit of selvesAhead(tl, [pid], q, false)) {
							bit();
						}
					}
					all += 1;
					inOnePicture(() => {
						const st = evalPlayer(tl, pid, t - 1);
						assert(act && act.t0 < t && act.t1 > t);
						if ((st.moved?.w ?? 0) < 0.99) {
							return;
						}
						his += 1;
						const { sk, ball } = holdOf(st, body, poseOf(st));
						const off = [sk.armR.end, sk.armL.end].map((h) =>
							Math.hypot(h.f - ball.f, h.s - ball.s, h.u - ball.u),
						);
						assert.isBelow(Math.min(...off), 0.75);
					});
				}
			}
		} finally {
			setNet(undefined);
		}
		assert.isAbove(all, 4);
		assert.isAbove(his / all, 0.6);
	});

	test("made over the next moments, no finish of his further on is looked at yet", () => {
		const { tl } = compile("rim", 44);
		const from = 60_000;
		const looked = new Set<number>();
		let far = 0;
		setNet(stood({ handles: true, passes: true, leaps: true, finishes: true }));
		try {
			for (const [pid, plays] of playsOf(tl, true)) {
				for (const { kind, act, t } of plays) {
					if (kind !== "finish" || t < from + 20000) {
						continue;
					}
					far += 1;
					// (Read as his hands at it are worked out - see men.ts finishAt.)
					const { rim } = act!;
					Object.defineProperty(act, "rim", {
						get: () => {
							if (new Error("who").stack!.includes("finishAt")) {
								looked.add(t);
							}
							return rim;
						},
					});
				}
				for (let t = from; t < from + 6000; t += 50) {
					for (const bit of selvesAhead(tl, [pid], t, false)) {
						bit();
					}
				}
			}
		} finally {
			setNet(undefined);
		}
		assert.isAbove(far, 2);
		assert.deepStrictEqual([...looked], []);
	});

	test("up in the air for it: a lob in his hands on his way to the rim is his own, and a ball tipped back up", () => {
		const hold = (pid: number, t0: number) => ({
			kind: "hold",
			t0,
			pid,
			style: "hold",
		});
		const spot = { x: 88, y: 25, z: 9 };
		const act = (anim: string, t0: number, more = {}) => ({
			anim,
			t0,
			t1: t0 + 1100,
			jump: [0.24, 0.93, 2],
			...more,
		});
		const plays = (ball: unknown[], acts: unknown[]) =>
			playsOf(
				{
					end: 9000,
					ball,
					tracks: new Map([
						[
							1,
							{ pid: 1, acts: [act("passOverhead", 400, { jump: undefined })] },
						],
						[2, { pid: 2, acts }],
					]),
				} as unknown as Parameters<typeof playsOf>[0],
				true,
			);
		const lob = plays(
			[
				hold(1, 0),
				{ kind: "fly", t0: 1000, t1: 1800, from: { pid: 1 }, to: { pid: 2 } },
				hold(2, 1800),
				{ kind: "fly", t0: 2000, t1: 2100, from: { pid: 2 }, to: spot },
			],
			[act("layup", 1300, { lobbed: 1800 })],
		);
		assert.deepEqual(
			lob.get(2)!.map(({ kind, t, up }) => [kind, t, up]),
			[
				["board", 1800, "lob"],
				["finish", 2000, "lob"],
			],
		);
		assert.deepEqual(
			lob.get(1)!.map(({ kind }) => kind),
			["throw"],
		);
		// (Off the rim and gone again off his hand; held on to, it is only a board.)
		const off = (gone: number) =>
			(
				plays(
					[
						{ kind: "fly", t0: 1000, t1: 1800, from: spot, to: { pid: 2 } },
						hold(2, 1800),
						{
							kind: "fly",
							t0: gone,
							t1: gone + 200,
							from: { pid: 2 },
							to: spot,
						},
					],
					[act("rebound", 1300)],
				).get(2) ?? []
			).map(({ kind, up }) => [kind, up]);
		assert.deepEqual(off(1870), [
			["board", "tip"],
			["finish", "tip"],
		]);
		assert.deepEqual(off(2300), [["board", undefined]]);
	});

	test("the ball says what he does with it: by way of the floor, off it, handed over, up as if to shoot", () => {
		const hold = (pid: number, t0: number) => ({
			kind: "hold",
			t0,
			pid,
			style: "hold",
		});
		const fly = (t0: number, t1: number, from: unknown, to: unknown) => ({
			kind: "fly",
			t0,
			t1,
			from,
			to,
		});
		const floor = { x: 60, y: 20, z: 0.4 };
		const plays = (ball: unknown[], first: unknown[], second: unknown[] = []) =>
			playsOf({
				end: 9000,
				ball,
				tracks: new Map([
					[1, { pid: 1, acts: first }],
					[2, { pid: 2, acts: second }],
				]),
			} as unknown as Parameters<typeof playsOf>[0]);
		const act = (anim: string, t0: number, t1: number) => ({ anim, t0, t1 });
		const his = (p: ReturnType<typeof plays>, pid: number) =>
			(p.get(pid) ?? []).map(({ kind, t, other, there, low }) => [
				kind,
				t,
				other,
				there,
				low === true,
			]);
		// (Two flights, one pass: to the man who gets it, from the man who threw it.)
		const bounced = plays(
			[
				hold(1, 0),
				fly(1000, 1400, { pid: 1 }, floor),
				fly(1400, 1700, floor, { pid: 2 }),
				hold(2, 1700),
			],
			[act("passBounce", 760, 1180)],
			[act("catch", 1600, 1900)],
		);
		assert.deepEqual(his(bounced, 1), [["throw", 1000, 2, 1700, true]]);
		assert.deepEqual(his(bounced, 2), [["catch", 1700, 1, 1000, true]]);
		// (Nobody threw it.)
		const loose = plays(
			[fly(1400, 1700, floor, { pid: 2 }), hold(2, 1700)],
			[],
			[act("snatch", 1500, 2050)],
		);
		assert.deepEqual(his(loose, 2), [["board", 1700, 2, 1400, false]]);
		const given = plays(
			[hold(1, 0), fly(1000, 1160, { pid: 1 }, { pid: 2 }), hold(2, 1160)],
			[act("hold", 500, 1100)],
		);
		assert.deepEqual(his(given, 1), [["throw", 1000, 2, 1160, false]]);
		assert.deepEqual(his(given, 2), [["catch", 1160, 1, 1000, false]]);
		// (Only with it in his hands.)
		const fakes = [act("shotFake", 1000, 1640)];
		assert.deepEqual(
			his(plays([hold(1, 0)], fakes), 1).map(([kind]) => kind),
			["fake"],
		);
		assert.deepEqual(his(plays([hold(2, 0)], fakes), 1), []);
	});

	test("told of the man he is up against: where he is, who is set and whose back is into whom, how long till they are nearest", () => {
		const net = stood({ meets: true });
		const st = newStretch(0, framesIn(3000));
		for (let i = 0; i < PAST; i++) {
			putFrame(st, i, at(0, 0), true, true);
			putFrame(st, st.most - PAST + i, at(0, 0), true, true);
		}
		windowMade(net, st, {
			spot: () => [0, 0],
			facing: () => 0,
			ball: () => undefined,
			seed: 7,
			meets: () => [
				{
					from: 1200,
					till: 1600,
					t: 1400,
					at: () => [1.5, -3],
					stands: 1,
					back: 0,
					like: { at: [1.5, -0.75, 1.5, 0.75, 1.5, -0.75, -1, 2, 3.2, 0.5, 0] },
				},
			],
		});
		const wide = NX + NC + NC_MEETS;
		const told = Array.from({ length: FRAMES }, (_, i) => {
			const o = (i >> 1) * 2 * wide + (i & 1) * wide + NX + NC;
			return Array.from(net.into.subarray(o, o + NC_MEETS));
		});
		const nothing = Array.from({ length: NC_MEETS }, () => 0);
		assert.deepEqual(told[10], nothing);
		assert.deepEqual(told[21]!.slice(0, 5), [1, 0.5, -1, 1, 0]);
		assert.closeTo(told[21]![5]!, 0, 1e-6);
		assert.closeTo(told[18]![5]!, 0.2, 1e-6);
		assert.isTrue(told[14]![0]! > 0 && told[14]![0]! < told[16]![0]!);
		assert.deepEqual(told[29], nothing);
		// (And how he is to have himself: his wrists, his feet, his hips, his chest.)
		const how = [1, -0.5, 1, 0.5, 1, -0.5, -0.5, 1, 0.5, 0.5, 0];
		for (const [i, v] of told[21]!.slice(6).entries()) {
			assert.closeTo(v, how[i]!, 1e-5);
		}
	});

	test("the real man he does it like: of his kind, the other way round for one the other way round", () => {
		const meeting = { stands: 0, back: 1, kind: 2 } as const;
		const pace = (pid: number) => (pid % 5) * 2 - 2;
		const like = (turned: 1 | -1, pid: number) =>
			likeWhom(
				{ ...meeting, from: 0, till: 600, t: 300, who: undefined! },
				{
					at: (t) => [(t / 1000) * pace(pid), turned * (t / 1000) * 2],
					faces: () => turned * 0.4,
					other: (t) => [
						(t / 1000) * pace(pid) - 1.5,
						turned * ((t / 1000) * 2 - 0.4),
					],
				},
				pid,
			);
		const men = new Set<number>();
		for (let pid = 0; pid < 40; pid++) {
			const [a, b] = [like(1, pid), like(-1, pid)];
			men.add(a.man);
			assert.strictEqual(MEN_AT_IT[a.man * 25], meeting.kind);
			if (a.man === b.man && a.mirror !== b.mirror) {
				const [r, l] = [a.at.slice(0, 3), b.at.slice(3, 6)];
				assert.closeTo(r[0]!, l[0]!, 1e-6);
				assert.closeTo(r[1]!, -l[1]!, 1e-6);
				assert.closeTo(r[2]!, l[2]!, 1e-6);
				assert.closeTo(a.at[6]!, -b.at[6]!, 1e-6);
				assert.closeTo(a.at[7]!, b.at[7]!, 1e-6);
			}
		}
		// (One going another way at it is like another man.)
		assert.isAbove(men.size, 3);
	});

	test("set for a screen, getting by one, boxing out: his own once the network has learned it", () => {
		const own = (flags = {}) => {
			const { tl } = compile("mover", 24);
			setNet(stood(flags));
			let all = 0;
			let his = 0;
			for (const [pid, tr] of tl.tracks) {
				for (const a of tr.acts.filter(isUpAgainst)) {
					const met = meetingOf(tl, tr, a, (o, t) => evalPlayer(tl, o.pid, t));
					if (!met) {
						continue;
					}
					assert.notStrictEqual(met.who.team, tr.team);
					const mid = (a.t0 + a.t1) / 2;
					all += 1;
					for (let t = mid - 1500; t <= mid; t += 50) {
						for (const bit of selvesAhead(tl, [pid], t, false)) {
							bit();
						}
					}
					inOnePicture(() => {
						his += (evalPlayer(tl, pid, mid).moved?.w ?? 0) > 0.99 ? 1 : 0;
					});
				}
			}
			assert.isAbove(all, 5);
			return his / all;
		};
		try {
			// (But one over so quick he is still on his way out into the game's own man.)
			assert.isBelow(own(), 0.1);
			assert.isAbove(own({ meets: true }), 0.5);
		} finally {
			setNet(undefined);
		}
	});

	test("a runner's foot hangs off his ankle in the air, his toes down behind him, and he comes down on his heel", () => {
		// (Real men's points 67 to 90 degrees further down than it stands, going 8 to 16
		// ft/s, off film and men with markers; ours was held up at 43.)
		const net = readNet(
			new Uint8Array(gunzipSync(readFileSync("public/img/moves/mover.bin"))),
		);
		// (The faster he runs, the further: 82 to 101 at a sprint. A man alone and told
		// nothing of his arms, as here, less than one in a game, who is at 62 to 75 further
		// than he stands at the first of these, and at 88 at a sprint: one 13 less here.)
		for (const [pace, least] of [
			[0.012, 48],
			[0.017, 74],
		] as const) {
			const hangs: number[] = [];
			for (const seed of [3, 11, 19, 27, 35, 43, 51, 59]) {
				const n = framesIn(6000);
				const st = newStretch(0, n);
				const way = (t: number) => [t * pace, 0] as const;
				for (let i = 0; i < PAST; i++) {
					putFrame(st, i, at(...way((i * 1000) / 15)), true, true);
					const k = n - PAST + i;
					putFrame(st, k, at(...way((k * 1000) / 15)), true, true);
				}
				const says = {
					spot: way,
					facing: () => 0,
					ball: (t: number) => [t * pace + 20, 6, 4] as const,
					hoop: (side: number) => (side > 0 ? 90 : -10),
					seed,
				} as unknown as Says;
				while (st.n < st.most) {
					windowMade(net, st, says);
				}
				for (const [ank, toe] of [
					[10, 12],
					[11, 13],
				] as const) {
					const down: number[] = [];
					for (let i = PAST + 15; i < n - PAST - 15; i++) {
						const c = (q: number, k: number) => st.X[i * N3 + q * 3 + k]!;
						down.push(
							(Math.atan2(c(ank, 2) - c(toe, 2), c(toe, 0) - c(ank, 0)) * 180) /
								Math.PI,
						);
					}
					const stands = [...down].sort((a, b) => a - b)[down.length >> 1]!;
					assert.isBelow(Math.min(...down), stands - 5);
					// (The most of every second or so.)
					for (let i = 0; i + 15 <= down.length; i += 15) {
						hangs.push(Math.max(...down.slice(i, i + 15)));
					}
				}
			}
			hangs.sort((a, b) => a - b);
			assert.isAbove(hangs[hangs.length >> 1]!, 18 + least);
		}
	});

	test("a foot hung in the air has its toes, as he is drawn, as far off the floor as he has them, on as long a leg", () => {
		// (His left foot hung down at 60 degrees, his toes so far up.)
		const man = (off: number) => {
			const X = new Float64Array(N3);
			const put = (p: number, x: number, y: number, z: number) => {
				X.set([x, y, z], p * 3);
			};
			const back = Math.cos((78 * Math.PI) / 180) * 0.633;
			const hung = 0.125 + off + Math.sin((78 * Math.PI) / 180) * 0.633;
			for (const [s, y] of [
				[0, 0.3],
				[1, -0.3],
			] as const) {
				put(s, 0, y * 2, 4.7);
				put(6 + s, 0, y, 3.1);
				put(8 + s, 0.55, y, 1.75);
				put(10 + s, s ? 0 : -1, y, s ? 0.325 : hung);
				put(12 + s, s ? 0.6 : back - 1, y, 0.125 + (s ? 0 : off));
				put(14 + s, s ? -0.2 : -1.2, y, s ? 0.1 : hung);
			}
			const long = (k: number) =>
				Math.hypot(
					...[0, 1, 2].map((c) => X[k * 3 + c]! - X[(k - 2) * 3 + c]!),
				);
			const were = [long(8), long(10)];
			const j = jointsOf(X, 0, 0, 0);
			return { j, bones: [long(8) / were[0]!, long(10) / were[1]!] };
		};
		// (His toes over where they are stood, his own foot as long as it is.)
		const b = bodyOf();
		const down = b.ankleH - b.ankleR;
		const by = LEG / (b.thigh + b.shin);
		const foot = Math.hypot(b.foot * TOE_JOINT, down);
		const toes = (j: Float32Array) => {
			const d = [0, 1, 2].map((c) => j[18 + c]! - j[12 + c]!);
			return j[13]! * LEG + ((foot * d[1]!) / Math.hypot(...d) + down) * by;
		};
		for (const off of [0.12, 0.18, 0.25]) {
			const { j, bones } = man(off);
			assert.closeTo(toes(j), off, 0.03);
			assert.closeTo(bones[0]!, 1, 1e-6);
			assert.closeTo(bones[1]!, 1, 1e-6);
		}
		assert.closeTo(
			man(0).j[13]! * LEG,
			0.633 * Math.sin((78 * Math.PI) / 180) - 0.2,
			0.001,
		);
	});

	test("a foot turned round from his shin past what an ankle does is bent back, and not through the floor", () => {
		const X = at(0, 0);
		// (Stood on his right, his toes back behind him.)
		const put = (p: number, x: number, y: number, z: number) => {
			X.set([x, y, z], p * 3);
		};
		put(7, 0, -0.35, 2.95);
		put(9, 0.52, -0.65, 1.6);
		put(11, 0.08, -1.48, 0.33);
		put(13, -0.5, -1.17, 0.1);
		put(15, 0.2, -1.55, 0.16);
		const body = bodyOf();
		const drawn = skeleton(body, {
			...poseAt("ready", 0),
			moved: { ...movedSelf(jointsOf(X, 0, 0, 0), 1), x: 0, y: 0, yaw: 0 },
		});
		const floor = Math.min(drawn.legR.end.u, drawn.legL.end.u) - body.ankleH;
		for (const leg of [drawn.legR, drawn.legL]) {
			assert.isAbove(leg.tip!.u - floor, 0, "his toes");
		}
	});

	test("the game's men without the ball, and only they; none once it is let go of", () => {
		const { tl } = compile("mover", 24);
		const pids = [...tl.tracks.keys()];
		const from = tl.end * 0.3;
		const watch = () => {
			let self = 0;
			for (let i = 0; i < 240; i++) {
				const t = from + i * 50;
				const on = pids.filter((pid) => shownAt(tl, pid, t));
				for (const bit of selvesAhead(tl, on, t, i === 0)) {
					bit();
				}
				inOnePicture(() => {
					for (const pid of on) {
						const st = evalPlayer(tl, pid, t);
						if (!st.moved) {
							continue;
						}
						self += 1;
						assert(!st.holding && st.dribble === undefined);
						assert(Number.isFinite(st.x + st.y + st.yaw));
						assert(st.moved.j.every(Number.isFinite));
					}
				});
			}
			return self;
		};
		setNet(undefined);
		assert.strictEqual(watch(), 0);
		setNet(stood());
		try {
			assert.isAbove(watch(), 200);
		} finally {
			setNet(undefined);
		}
	});

	// (Nobody looks further on than the next eight seconds or so for when he is not free any
	// more: see goesOn.)
	test("free for longer than is looked ahead for, he goes on by himself all the while", () => {
		const { tl } = compile("mover", 24);
		const pids = [...tl.tracks.keys()];
		const own = new Map(pids.map((pid) => [pid, [] as number[]]));
		const from = tl.end * 0.3;
		const till = from + 40_000;
		setNet(stood());
		try {
			for (let t = from; t < till; t += 50) {
				const on = pids.filter((pid) => shownAt(tl, pid, t));
				for (const bit of selvesAhead(tl, on, t, t === from)) {
					bit();
				}
				inOnePicture(() => {
					for (const pid of on) {
						if ((evalPlayer(tl, pid, t).moved?.w ?? 0) < 0.99) {
							own.get(pid)!.push(t);
						}
					}
				});
			}
		} finally {
			setNet(undefined);
		}
		let free = 0;
		for (let t = Math.ceil(from / 8000) * 8000; t < till; t += 8000) {
			for (const [pid, ts] of own) {
				const { acts } = tl.tracks.get(pid)!;
				const near = (q: number) => q > t - 2500 && q < t + 2500;
				if (
					shownAt(tl, pid, t) &&
					!acts.some((a) => a.t1 > t - 3000 && a.t0 < t + 3000) &&
					!ts.some((q) => near(q) && Math.abs(q - t) > 1000)
				) {
					free += 1;
					assert(!ts.some(near), `${pid} at ${t}`);
				}
			}
		}
		assert.isAbove(free, 5);
	});

	// (A highlight begins on a cut, and a reel goes from one to the next.)
	test("cut to, he is himself from there on: nothing of where he was before it", () => {
		const { events, players } = playedGame("hl1", 120);
		const tl = playedCourt({
			events: filterPlayerHighlights(events, 1),
			players,
			gid: 1,
		});
		assert.isAbove(tl.clips!.length, 1);
		setNet(stood());
		try {
			let self = 0;
			for (const c of tl.clips!) {
				let was = new Map<number, { x: number; y: number }>();
				let cut = true;
				for (let t = c - 700; t < c + 1500; t += 1000 / 30) {
					// (Over the cut he may be anywhere: a new picture.)
					const first = was.size === 0 || (cut && t > c + 5);
					if (first && t > c + 5) {
						cut = false;
						was = new Map();
					}
					const on = [...tl.tracks.keys()].filter((p) => shownAt(tl, p, t));
					for (const bit of selvesAhead(tl, on, t, first)) {
						bit();
					}
					inOnePicture(() => {
						for (const pid of on) {
							const st = evalPlayer(tl, pid, t);
							const a = was.get(pid);
							was.set(pid, { x: st.x, y: st.y });
							if (!st.moved) {
								continue;
							}
							self += 1;
							if (a) {
								assert.isBelow(
									Math.hypot(st.x - a.x, st.y - a.y),
									1.5,
									`${pid}, ${Math.round(t - c)} ms from the cut`,
								);
							}
						}
					});
				}
			}
			assert.isAbove(self, 200);
		} finally {
			setNet(undefined);
		}
	});

	// (On his dribble he moves by himself too: his head where the network has it, not
	// where the game's own man would, down over the ball.)
	test("a man on his dribble is leant off as he is seen", () => {
		const { tl } = compile("mover", 24);
		setNet(stood({ handles: true, passes: true }));
		const body = bodyOf();
		try {
			let n = 0;
			let last = -Infinity;
			for (const [i, seg] of tl.ball.entries()) {
				const h = stepOf(seg.t0 + 700);
				// (Each looked at as if cut to: nobody there asked after before.)
				if (
					seg.kind !== "hold" ||
					seg.style === "hold" ||
					seg.pid < 0 ||
					(tl.ball[i + 1]?.t0 ?? tl.end) < h + 200 ||
					h - last < 3000
				) {
					continue;
				}
				last = h;
				for (const bit of selvesAhead(tl, [seg.pid], h - 300, true)) {
					bit();
				}
				const st = inOnePicture(() => evalPlayer(tl, seg.pid, h));
				if (!st.moved || st.moved.w < 1 || st.apart) {
					continue;
				}
				n += 1;
				const head = bodyPoint(st, skeleton(body, poseOf(st)).head);
				const balls = ballsAtStep(tl, tl.tracks.get(seg.pid)!, h);
				const at = balls.length - 4;
				assert.isBelow(
					Math.hypot(balls[at]! - head.x, balls[at + 1]! - head.y),
					0.1,
					`${seg.pid} at ${h}`,
				);
			}
			assert.isAbove(n, 10);
		} finally {
			setNet(undefined);
		}
	});

	// (Out of moving by himself as he goes up: the game's own man under him pushes off
	// all the while, not first as the last of him is that one's.)
	test("he goes up out of moving by himself, not lifted in a frame", () => {
		// (Rated, each has steps of his own to push off.)
		const { events, players } = playedGame("a", 96);
		const ratings = { hgt: 50, spd: 60, jmp: 60, stre: 50, diq: 50, oiq: 50 };
		const tl = playedCourt({
			events,
			players: players.map((p) => ({ ...p, ratings })),
			gid: gidOf("a"),
			step: true,
			possession: true,
			learned: true,
		});
		setNet(stood({ handles: true, passes: true }));
		const body = bodyOf();
		const F = 1000 / 60;
		try {
			const jumps: number[] = [];
			for (const [pid, tr] of tl.tracks) {
				for (const { jump, t0, t1 } of tr.acts) {
					const up = jump && t0 + jump[0] * (t1 - t0);
					if (up === undefined || pid < 0) {
						continue;
					}
					for (const bit of selvesAhead(tl, [pid], up - 400, true)) {
						bit();
					}
					const at = [];
					for (let t = up - 320; t < up + 240; t += F) {
						const st = inOnePicture(() => evalPlayer(tl, pid, t));
						const { z } = bodyPoint(st, skeleton(body, poseOf(st)).pelvis);
						at.push({ w: st.moved?.w ?? 0, z });
					}
					const last = at.findLastIndex(({ w }) => w > 0);
					if (at[0]!.w < 0.9 || last < 2 || last > at.length - 3) {
						continue;
					}
					for (const k of [last, last + 1]) {
						jumps.push(Math.abs(at[k + 1]!.z - 2 * at[k]!.z + at[k - 1]!.z));
					}
				}
			}
			assert.isAbove(jumps.length, 5);
			// (All but one in ten: a jump at a shot, now and then, an inch and a half.)
			const over = jumps.filter((z) => z >= 0.1).length;
			assert.isAtMost(over / jumps.length, 0.1);
			assert.isBelow(Math.max(...jumps), 0.15);
		} finally {
			setNet(undefined);
		}
	});

	// (The ball comes to where a real man's hands would be about then, not to his: they
	// go the rest of the way to it, a moment before it gets there.)
	test("his hands are not put on the ball in a frame as it comes to him", () => {
		const { tl } = compile("mover", 24);
		setNet(stood({ handles: true, passes: true }));
		const body = bodyOf();
		const F = 1000 / 60;
		try {
			const jumps: number[] = [];
			let last = -Infinity;
			for (const seg of tl.ball) {
				const { t0 } = seg;
				if (seg.kind !== "hold" || seg.pid < 0 || t0 - last < 1000) {
					continue;
				}
				last = t0;
				for (const bit of selvesAhead(tl, [seg.pid], t0 - 300, true)) {
					bit();
				}
				const hands = [-3, -2, -1, 0, 1, 2].map((k) => {
					const st = momentAt(
						tl,
						t0 + (k + 0.5) * F,
						[{ pid: seg.pid }],
						() => body,
					).players.find((p) => p.pid === seg.pid);
					if (!st?.moved || st.moved.w < 0.99) {
						return undefined;
					}
					// (Where they are off his hips, the floor's way round.)
					const sk = armsDrawn(st, body);
					const hips = bodyPoint(st, sk.pelvis);
					return [sk.armR.end, sk.armL.end].map((v) => {
						const p = bodyPoint(st, v);
						return [p.x - hips.x, p.y - hips.y, p.z - hips.z] as const;
					});
				});
				if (hands.includes(undefined)) {
					continue;
				}
				for (const h of [0, 1] as const) {
					const at = hands.map((x) => x![h]!);
					jumps.push(
						Math.max(
							...at.slice(2).map((c, i) => {
								const [a, b] = [at[i]!, at[i + 1]!];
								return Math.hypot(
									c[0] - 2 * b[0] + a[0],
									c[1] - 2 * b[1] + a[1],
									c[2] - 2 * b[2] + a[2],
								);
							}),
						),
					);
				}
			}
			jumps.sort((a, b) => a - b);
			assert.isAbove(jumps.length, 80);
			assert.isBelow(jumps[Math.floor(jumps.length * 0.95)]!, 0.35);
		} finally {
			setNet(undefined);
		}
	});

	// (Half on him just as he starts to be himself, as half on him as he was: put on the
	// game's own arm and then on the two mixed, it was three quarters.)
	test("a hand on a man stays as it is as he starts to move by himself", () => {
		const { tl } = compile("mover", 24);
		setNet(stood());
		const body = bodyOf();
		try {
			const pids = [...tl.tracks.keys()].filter((pid) => pid >= 0);
			const himselfAt = (t: number) => {
				for (const bit of selvesAhead(tl, pids, t, true)) {
					bit();
				}
				return inOnePicture(() =>
					pids
						.map((pid) => evalPlayer(tl, pid, t))
						.find((p) => p.moved?.w === 1 && p.dribble === undefined),
				);
			};
			let st: ReturnType<typeof himselfAt>;
			for (let i = 3; !st; i++) {
				st = himselfAt(tl.ball[i]!.t0);
			}
			const { moved, ...him } = st;
			const hand = (w: number) => {
				const q = poseOf({
					...him,
					...(w > 0 ? { moved: { ...moved!, w } } : {}),
					hold: {
						lean: 0,
						knee: 0,
						nod: 0,
						R: {
							at: { f: 1.6, s: 0.3, u: 4.3 },
							fingers: { f: 0, s: 0, u: 1 },
							palm: { f: 1, s: 0, u: 0 },
							elbow: { f: 0, s: -0.6, u: -0.8 },
							w: 0.5,
						},
					},
				});
				return skeleton(body, q).armR.end;
			};
			const a = hand(0);
			const b = hand(0.01);
			assert.isBelow(Math.hypot(a.f - b.f, a.s - b.s, a.u - b.u), 0.1);
		} finally {
			setNet(undefined);
		}
	});

	test("a hand up at a shot is his own once the network has learned to reach", () => {
		const own = (flags = {}) => {
			const { tl } = compile("mover", 24);
			setNet(stood(flags));
			let ups = 0;
			let his = 0;
			for (const [pid, tr] of tl.tracks) {
				for (const { aim, jump } of tr.acts) {
					if (aim === undefined || !jump) {
						continue;
					}
					ups += 1;
					for (let t = aim - 1500; t <= aim; t += 50) {
						for (const bit of selvesAhead(tl, [pid], t, false)) {
							bit();
						}
					}
					inOnePicture(() => {
						his += evalPlayer(tl, pid, aim).moved ? 1 : 0;
					});
				}
			}
			return his / ups;
		};
		try {
			assert.strictEqual(own(), 0);
			assert.isAbove(own({ reaches: true }), 0.6);
		} finally {
			setNet(undefined);
		}
	});

	// (The game so far, and the same with its next part on the end: another
	// timeline - see parts.ts mergeCourt.)
	test("the next part of the game in, each goes on as he was; what it changed, or not made in time, is gone back out of a little at a time", () => {
		const first = compile("mover", 24).tl as Staged;
		first.staging = 1;
		const pids = [...first.tracks.keys()];
		const from = inPlay(first, pids);
		const watch = (
			staging: number,
			swap: number,
			since: number,
			stop = Infinity,
			ahead: readonly number[] = [],
		) => {
			let tl: Staged = { ...first, staging };
			const shares: Map<number, number>[] = [];
			for (let i = 0; i < 400; i++) {
				const t = from + (i * 1000) / 60;
				if (i === swap) {
					tl = {
						...tl,
						tracks: new Map(
							[...tl.tracks].map(([pid, tr]): [number, typeof tr] => [
								pid,
								{ ...tr },
							]),
						),
						seams: [...(tl.seams ?? []), { at: t + since, since: t + since }],
					};
				}
				const on = pids.filter((pid) => shownAt(tl, pid, t));
				if (i % 5 === 0) {
					for (const bit of selvesAhead(tl, on, t, i === 0)) {
						if (i < stop) {
							bit();
						}
					}
					for (const more of ahead) {
						inOnePicture(() => {
							for (const pid of on) {
								evalPlayer(tl, pid, t + more);
							}
						});
					}
				}
				shares.push(
					inOnePicture(
						() =>
							new Map(
								on.map((pid) => [pid, evalPlayer(tl, pid, t).moved?.w ?? 0]),
							),
					),
				);
			}
			return shares;
		};
		const most = (shares: Map<number, number>[]) => {
			let d = 0;
			for (let i = 1; i < shares.length; i++) {
				for (const [pid, w] of shares[i]!) {
					d = Math.max(d, (shares[i - 1]!.get(pid) ?? w) - w);
				}
			}
			return d;
		};
		setNet(stood());
		try {
			const was = watch(2, -1, 0);
			assert(was[200]!.values().some((w) => w === 1));
			assert.deepEqual(watch(3, 200, 1e9), was);
			const changed = watch(4, 200, 0);
			assert(changed[230]!.values().every((w) => w < 1));
			assert.isBelow(most(changed), 0.2);
			assert.isBelow(most(watch(5, -1, 0, 100)), 0.2);
			// (And looked at right up to where he ends, as the steps ahead of the
			// picture are: still not from one picture to the next.)
			const far = Array.from({ length: 20 }, (_, k) => 80 * (k + 1));
			assert.isBelow(most(watch(6, -1, 0, 100, far)), 0.2);
		} finally {
			setNet(undefined);
		}
	});
});
