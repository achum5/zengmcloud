// A man holds the ball in his hands as long, and stands there with it, as NBA
// men do, and goes as they go (inHand.ts).
import { beforeAll, expect, test } from "vitest";
import {
	type LearnedResult,
	type LearnedStart,
	playLearned,
} from "./engine.ts";
import fx from "./engine.fixture.json" with { type: "json" };
import {
	goOdds,
	heldStep,
	type InHand,
	PIVOT_REACH,
	pushOff,
	tillDown,
} from "./inHand.ts";
import { type Nets, parseNets } from "./nets.ts";
import { boardOutOf, boardOutRow } from "./throwFrom.ts";

const importNode = (name: string) => import(/* @vite-ignore */ name);
let N: Nets;
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	N = parseNets(
		buf.buffer.slice(
			buf.byteOffset,
			buf.byteOffset + buf.byteLength,
		) as ArrayBuffer,
	);
});

const cases = fx as unknown as {
	start: LearnedStart;
	result: LearnedResult;
}[];

const stood: InHand = {
	since: 0.8,
	left: 1.5,
	pace: 1,
	was: 1,
	rim: 26,
	room: 5,
	go: 1,
	shot: false,
};

test("he goes when he has somewhere to be, and holds it when he has not", () => {
	const holds = goOdds(stood);
	expect(holds).toBeLessThan(0.02);
	expect(goOdds({ ...stood, go: 14 })).toBeGreaterThan(8 * holds);
	// (About to throw it, there is no time to.)
	expect(goOdds({ ...stood, go: 3, left: 0.3 })).toBeLessThan(0.05);
	// (Waiting on a screen he holds it, and puts it down as it gets there.)
	const by = (screen: number) => goOdds({ ...stood, go: 8, screen });
	expect(by(17)).toBeLessThan(by(40));
	expect(by(5)).toBeGreaterThan(by(40));
	// (It is the screen he puts it down for, however near he lets it go.)
	expect(goOdds({ ...stood, screen: 5 })).toBeGreaterThan(5 * holds);
	// (Handed it he runs on, thrown it he stops to look.)
	const thrown = (ft: number) =>
		goOdds({ ...stood, since: 0, pace: 9, was: 9, go: 11, thrown: ft });
	expect(thrown(3)).toBeGreaterThan(1.3 * thrown(14));
	expect(goOdds({ ...stood, thrown: 3 })).toBe(holds);
});

test("it is down as he goes, 0.3 s on from a hold and sooner off the catch", () => {
	expect(tillDown(8, 0.1)).toBe(3);
	expect(tillDown(0, 0.1)).toBe(0);
	expect(tillDown(0, 1)).toBe(3);
});

test("he comes to a stand with it, and pushes off when he goes", () => {
	const v = heldStep(
		{
			went: [
				[8, 0],
				[9, 0],
				[10, 0],
				[10, 0],
			],
			since: 2,
			left: 2,
			to: [0, 0],
		},
		0,
		0,
	);
	expect(v[0]).toBeLessThan(6);
	const off = pushOff([0, 0], 1.5, [15, 0], false, 0, 0);
	expect(off[0]).toBeGreaterThan(1.5);
	expect(off[1]).toBeCloseTo(0, 6);
});

test("in the engine he is held to his feet till he puts it down", () => {
	// (Touches of 1.5 s and more caught in the play; NBA men had it in their
	// hands still 0.8-1.2 s on 47 times in 100, 1.2-2 s 33.)
	let still = 0;
	let with1 = 0;
	for (const [q, c] of cases.entries()) {
		for (let seed = 1; seed <= 30; seed++) {
			const { frames } = playLearned(N, c.start, c.result, q * 31 + seed);
			let f = 0;
			while (f < frames.length) {
				const m = frames[f]!.holder;
				let e = f + 1;
				while (e < frames.length && frames[e]!.holder === m) {
					e++;
				}
				if (m >= 0 && f > 0 && e - f >= 15) {
					with1++;
					still += frames[f + 10]!.dribbles ? 0 : 1;
					// (Once it is on the floor it stays his dribble.)
					let down = false;
					let foot: [number, number] | undefined;
					for (let k = f; k < e; k++) {
						const { dribbles, xy } = frames[k]!;
						expect(down && !dribbles).toBe(false);
						down ||= dribbles;
						// (A second on he has long since stopped: about his pivot
						// foot, but for his push off it as he goes.)
						if (k >= f + 10 && k + 3 < e && !frames[k + 3]!.dribbles) {
							foot ??= [xy[2 * m]!, xy[2 * m + 1]!];
							expect(
								Math.hypot(xy[2 * m]! - foot[0], xy[2 * m + 1]! - foot[1]),
							).toBeLessThan(2 * PIVOT_REACH + 0.5);
						}
					}
				}
				f = e;
			}
		}
	}
	expect(with1).toBeGreaterThan(180);
	expect(still / with1).toBeGreaterThan(0.3);
	expect(still / with1).toBeLessThan(0.65);
}, 240_000);

test("down with an offensive board he goes out from the rim with it", () => {
	expect(goOdds({ ...stood, board: true })).toBeGreaterThan(2 * goOdds(stood));
	// (Laid to throw it from farther out than he got it, the longer he has it.)
	const more = (dt: number, further: number) =>
		boardOutOf(boardOutRow(dt), further) - boardOutOf(boardOutRow(dt), 0);
	expect(more(0.5, 15)).toBeLessThanOrEqual(0);
	expect(more(0.5, 2.5)).toBeGreaterThan(0);
	expect(more(1.1, 6)).toBeGreaterThan(1);
	expect(more(2.5, 16)).toBeGreaterThan(2);
	expect(more(2.5, -5)).toBeLessThan(0.5);
});
