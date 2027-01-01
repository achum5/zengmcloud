import { afterEach, assert, describe, test, vi } from "vitest";
import type { Move, Track } from "./director.ts";
import { mergeCourt, type Staged } from "./parts.ts";
import {
	legsIn,
	packedForPage,
	packRuns,
	packStrides,
	piecesOf,
	runBefore,
	runCount,
	runMove,
	runMoveOr,
	runsKept,
	runT0,
	runT1,
	stridesInto,
	STRIDES_PER_RUN,
	sweepRuns,
} from "./runs.ts";
import { serveStaging } from "./stager.ts";
import { startsForPage } from "./startsKept.ts";

// A MAN'S RUNS PACKED (see runs.ts): read back, each the very run the
// director laid - every number to the bit, the same keys - and joined, a
// part on the end of the game so far, the very runs a list of them joins to.

const run = (t0: number, extra: Partial<Move> = {}): Move => ({
	t0,
	t1: t0 + 90,
	from: { x: t0 / 1000, y: 3 },
	to: { x: t0 / 1000 + 0.25, y: 3.5 },
	anim: "run",
	...extra,
});
// Runs every tenth of a second, each from where the last ended (as
// director.ts's sharedJoins leaves them), with all a run may say.
const runsOf = (n: number, t = 0): Move[] => {
	const moves: Move[] = [];
	for (let k = 0; k < n; k++) {
		const mv = run(t + k * 100, {
			...(k % 3 === 0 ? { face: k % 2 === 0 ? 1 : -1 } : {}),
			...(k % 4 === 1 ? { v0: k === 1 ? -0 : k / 7 } : {}),
			...(k % 5 === 2 ? { v1: k === 2 ? Number.NaN : 0 } : {}),
			...(k % 7 === 3 ? { steady: true as const } : {}),
			...(k % 9 === 4 ? { anim: "slide" as const } : {}),
		});
		const before = moves.at(-1);
		if (before && k % 11 !== 0) {
			mv.from = before.to;
		}
		moves.push(mv);
	}
	return moves;
};
const track = (moves: Move[], pid = 1): Track => ({
	pid,
	team: 0,
	start: { x: 0, y: 0 },
	moves,
	acts: [],
	arms: [],
	faces: [],
	looks: [],
	shown: [],
});
const packed = (moves: Move[], pid = 1): Track => ({
	...track([], pid),
	runs: piecesOf(packRuns(moves)!),
});
// Every key, in order, and every number to the bit.
const sameRun = (a: Move, b: Move): string | undefined => {
	const ka = Object.keys(a).sort();
	const kb = Object.keys(b).sort();
	if (ka.join() !== kb.join()) {
		return `keys ${ka.join()} vs ${kb.join()}`;
	}
	for (const key of ka) {
		const x = (a as any)[key];
		const y = (b as any)[key];
		if (typeof x === "object" && x !== null && !ArrayBuffer.isView(x)) {
			if (!Object.is(x.x, y.x) || !Object.is(x.y, y.y)) {
				return `${key} ${x.x},${x.y} vs ${y.x},${y.y}`;
			}
		} else if (!Object.is(x, y)) {
			return `${key} ${x} vs ${y}`;
		}
	}
	return undefined;
};

describe("3D: a man's runs packed", () => {
	test("read back, the very runs laid, to the bit", () => {
		const moves = runsOf(300);
		const tr = packed(moves);
		assert.strictEqual(runCount(tr), 300);
		for (let k = 0; k < 300; k++) {
			assert.strictEqual(
				sameRun(runMove(tr, k), moves[k]!),
				undefined,
				`run ${k}`,
			);
			assert.strictEqual(runT0(tr, k), moves[k]!.t0);
			assert.strictEqual(runT1(tr, k), moves[k]!.t1);
		}
		// (Begun where the last ended: the same spot, as laid.)
		assert.strictEqual(runMove(tr, 5).from, runMove(tr, 4).to);
		// (The same run asked for again: the same one.)
		assert.strictEqual(runMove(tr, 7), runMove(tr, 7));
		assert.strictEqual(runMoveOr(tr, -1), undefined);
		assert.strictEqual(runMoveOr(tr, 300), undefined);
	});

	test("found by time as a list of them is", () => {
		// (Some begun at the same moment.)
		const moves = runsOf(50).map((mv, k) =>
			k % 6 === 0 && k > 0 ? { ...mv, t0: (k - 1) * 100 } : mv,
		);
		const tr = packed(moves);
		const listed = track(moves);
		for (let t = -150; t < 5200; t += 25) {
			assert.strictEqual(runBefore(tr, t), runBefore(listed, t), `at ${t}`);
		}
	});

	test("one that says anything else, or goes back in time, left as laid", () => {
		assert.isUndefined(packRuns([run(0), { ...run(100), strides: [1, 2, 3] }]));
		assert.isUndefined(packRuns([run(100), run(0)]));
		assert.isUndefined(packRuns([run(0), run(Number.NaN)]));
		const tl = {
			tracks: new Map([
				[1, track(runsOf(10))],
				[2, track([run(100), run(0)], 2)],
			]),
		};
		const { value, transfer } = packedForPage(tl);
		assert.isDefined(value.tracks.get(1)!.runs);
		assert.deepEqual(value.tracks.get(1)!.moves, []);
		assert.isUndefined(value.tracks.get(2)!.runs);
		assert.strictEqual(value.tracks.get(2)!.moves.length, 2);
		assert.strictEqual(transfer.length, 5);
		// (The game itself as it was: what comes after it is worked out from
		// that.)
		assert.strictEqual(tl.tracks.get(1)!.moves.length, 10);
	});

	test("his strides, once in: on the runs as they lie, and on those made already", () => {
		const moves = runsOf(200);
		const cols = packRuns(moves)!;
		const tr = { ...track([]), runs: piecesOf(cols) };
		const early = runMove(tr, 3);
		const strides = [0.25, 0.5, 0.75, 0.5, -1];
		const legs = packStrides(
			moves.map((mv, k) =>
				k === 3 || k === 150 ? { ...mv, strides } : { ...mv },
			),
		);
		legsIn(cols, legs);
		assert.strictEqual(early.legs, legs);
		assert.strictEqual(early.leg, 3);
		assert.strictEqual(runMove(tr, 150).leg, 150);
		assert.isUndefined(runMove(tr, 151).legs);
	});

	test("his strides packed: read back to the bit, whatever a run's say", () => {
		const { NaN: no } = Number;
		const plain = [
			undefined,
			[0.1, 0.9, 0.8],
			[1.1, 0.9, 0.8, 0.9, -1, no, no],
			[2.1, 0.7, 0.6, no, no, 0.6, -1],
			[-0, 0.7, 0.6, 0.7, -1, 0.6, -1],
			[3.1, 1, 1, no, -1, no, -1],
		];
		// (A foot up through its swing on another stride: kept in full.)
		const other = [...plain, [3.1, 0.7, 0.6, 0.4, 0.2, no, no]];
		for (const list of [plain, other]) {
			const cols = packStrides(
				list.map((strides, k) => ({
					...run(k * 100),
					...(strides ? { strides } : {}),
				})),
			);
			assert.strictEqual(cols.up !== undefined, list === plain);
			const out = new Float64Array(STRIDES_PER_RUN);
			list.forEach((strides, k) => {
				stridesInto(cols, k, out);
				for (let j = 0; j < STRIDES_PER_RUN; j++) {
					assert.isTrue(
						Object.is(out[j], strides?.[j] ?? no),
						`run ${k}, ${j}`,
					);
				}
			});
		}
	});

	test("a run's beginning held once: off the end of the one before", () => {
		const moves = runsOf(300);
		moves.forEach((mv, k) => {
			mv.t1 = mv.t0 + 100;
			mv.v1 = k / 3;
			mv.v0 = k > 0 ? moves[k - 1]!.v1! : 0;
		});
		// (Set off from somewhere else, later, or slower than he was going.)
		moves[50]!.from = { x: 1, y: 2 };
		moves[60]!.t0 += 5;
		moves[70]!.v0 = 9;
		// (How fast not said.)
		delete moves[80]!.v0;
		const cols = packRuns(moves)!;
		const from = moves.filter(
			(mv, k) => k === 0 || mv.from !== moves[k - 1]!.to,
		).length;
		assert.strictEqual(cols.odd.length, from + 2);
		assert.strictEqual(cols.begins.length, cols.odd.length * 4);
		assert.strictEqual(cols.ends.length, moves.length * 4);
		const tr = { ...track([]), runs: piecesOf(cols) };
		moves.forEach((mv, k) => {
			assert.strictEqual(sameRun(runMove(tr, k), mv), undefined, `run ${k}`);
		});
	});

	test("not looked at a while: let go of, and made again the same", () => {
		const moves = runsOf(400);
		const tr = packed(moves);
		const before = runsKept();
		const a = runMove(tr, 10);
		assert.isAtLeast(runsKept(), before + 1);
		for (let i = 0; i < 200; i++) {
			sweepRuns();
		}
		assert.isAtMost(runsKept(), before);
		const b = runMove(tr, 10);
		assert.notStrictEqual(a, b);
		assert.strictEqual(sameRun(a, b), undefined);
		// (Looked at all along: kept.)
		for (let i = 0; i < 200; i++) {
			sweepRuns();
			assert.strictEqual(runMove(tr, 10), b);
		}
	});

	test("a whole part gone through at once is let go of in a few frames, what is looked at kept", () => {
		const tracks = Array.from({ length: 20 }, () => packed(runsOf(1200)));
		for (const tr of tracks) {
			for (let k = 0; k < 1200; k++) {
				runMove(tr, k);
			}
		}
		assert.isAtLeast(runsKept(), 20 * 1200);
		const now = tracks.map((tr) => runMove(tr, 700));
		for (let i = 0; i < 6; i++) {
			sweepRuns();
			tracks.forEach((tr, j) => {
				assert.strictEqual(runMove(tr, 700), now[j]);
			});
		}
		assert.isAtMost(runsKept(), 20 * 64);
	});

	test("a part on the end of the game so far: the runs a list of them joins to", () => {
		const a = runsOf(120, 0);
		// (The part's own begin a little before the join: those of the game
		// so far kept up to it, the part's from it on.)
		const b = runsOf(150, 11_000);
		const part = (moves: Move[], pk: boolean, from?: number): Staged =>
			({
				tracks: new Map([[1, pk ? packed(moves) : track(moves)]]),
				ball: [],
				fx: [],
				beats: [],
				poss: [],
				cuts: [],
				shots: [],
				tension: [],
				fast: [],
				end: from === undefined ? 12_000 : 26_000,
				...(from === undefined ? {} : { from }),
			}) as Staged;
		for (const at of [11_000, 11_950, 12_000, 30_000]) {
			const listed = mergeCourt(part(a, false), part(b, false, at));
			const both = mergeCourt(part(a, true), part(b, true, at));
			const mixed = mergeCourt(part(a, false), part(b, true, at));
			const l = listed.tracks.get(1)!;
			for (const tr of [both.tracks.get(1)!, mixed.tracks.get(1)!]) {
				assert.isDefined(tr.runs);
				assert.strictEqual(runCount(tr), l.moves.length, `at ${at}`);
				l.moves.forEach((mv, k) => {
					assert.strictEqual(
						sameRun(runMove(tr, k), mv),
						undefined,
						`${at} ${k}`,
					);
				});
			}
			assert.deepEqual(both.seams, listed.seams);
			// And again, a third part on the end of that.
			const c = runsOf(80, 25_000);
			const l3 = mergeCourt(listed, part(c, false, 25_500)).tracks.get(1)!;
			const p3 = mergeCourt(both, part(c, true, 25_500)).tracks.get(1)!;
			assert.strictEqual(runCount(p3), l3.moves.length);
			assert.isAtLeast(p3.runs!.pieces.length, 2);
			l3.moves.forEach((mv, k) => {
				assert.strictEqual(sameRun(runMove(p3, k), mv), undefined, `3rd ${k}`);
			});
		}
	});
});

// THE STAGING WORKER'S SIDE (see stager.ts's serveStaging): the game sent
// with each man's runs packed, their memory handed over - then what comes
// after it, worked out from the game as staged, handed over too.
describe("3D: a staged game handed to the page", () => {
	afterEach(() => {
		vi.unstubAllGlobals();
	});
	test("runs packed and handed over, the game worked on from as it was", () => {
		const sent: { msg: any; transfer: ArrayBuffer[] }[] = [];
		const self = {
			postMessage: (msg: unknown, opts?: { transfer?: ArrayBuffer[] }) => {
				sent.push({ msg, transfer: opts?.transfer ?? [] });
			},
			onmessage: undefined as undefined | ((e: { data: unknown }) => void),
		};
		vi.stubGlobal("self", self);
		const laid = runsOf(30);
		let after: unknown;
		serveStaging(
			() => ({ tracks: new Map([[4, track(laid, 4)]]) }),
			() => {},
			(tl: { tracks: Map<number, Track> }) => {
				// (Worked out from the game as the director left it.)
				after = {
					pids: [4],
					legs: [packStrides(tl.tracks.get(4)!.moves)],
					steps: [undefined],
					faces: new Float64Array(2),
				};
				return after;
			},
			{ timeline: packedForPage, after: startsForPage },
		);
		self.onmessage!({ data: { id: 3, input: {} } });
		const [ready, first, second] = sent.filter((s) => !s.msg.alive);
		assert.isTrue(ready!.msg.ready);
		assert.strictEqual(first!.msg.id, 3);
		assert.isTrue(first!.msg.later);
		const tr = first!.msg.timeline.tracks.get(4) as Track;
		assert.deepEqual(tr.moves, []);
		assert.strictEqual(runCount(tr), 30);
		assert.strictEqual(sameRun(runMove(tr, 29), laid[29]!), undefined);
		assert.strictEqual(first!.transfer.length, 5);
		assert.strictEqual(second!.msg.after, after);
		assert.strictEqual(second!.transfer.length, 3);
	});
});
