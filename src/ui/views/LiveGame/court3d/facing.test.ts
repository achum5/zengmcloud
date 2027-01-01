import { assert, describe, test } from "vitest";
import { compileCourt } from "./director.ts";
import { evalPlayer, facingAt } from "./evaluate.ts";
import { fastAt } from "./pictureSpeed.ts";
import { FACE_INPUTS, type FaceSees, facesLike, facesOut } from "./facing.ts";
import { COURT_H, rimX } from "./geometry.ts";
import { fakeGame, gidOf } from "./testGame.ts";

const D = 180 / Math.PI;
const wrap = (a: number) => a - 360 * Math.round(a / 360);
const off = (a: number, b: number) => Math.abs(wrap((a - b) * D));

// A defender on his way back, the rim straight ahead of him and the ball coming
// behind: how fast, how far from the rim.
const back = (pace: number, rim = 30): FaceSees => ({
	rim,
	ball: [-20, 6],
	man: [-6, -8],
	going: [pace, 0],
	goes: [pace, 0],
	offense: false,
	whose: 0,
	since: 0,
});

describe("which way he faces", () => {
	test("in WebAssembly and plainly, the same to the bit", () => {
		const { seen } = [...Array(500).keys()].reduce(
			({ seen, x }) => {
				const row = Array.from({ length: FACE_INPUTS }, () => {
					x = (x * 48271) % 2147483647;
					return x % 7 === 0 ? 0 : (x / 2147483647 - 0.5) * 8;
				});
				seen.push(row);
				return { seen, x };
			},
			{ seen: [] as number[][], x: 17 },
		);
		for (const row of seen) {
			const quick = facesOut(row, true);
			assert.isDefined(quick);
			assert.deepStrictEqual(quick, facesOut(row, false));
		}
	});

	test("the other way round in a mirror", () => {
		const a = back(8);
		const b: FaceSees = {
			...a,
			ball: [a.ball[0], -a.ball[1]],
			man: [a.man![0], -a.man![1]],
		};
		const f = facesLike(a);
		const g = facesLike(b);
		assert.closeTo(f.watch, g.watch, 1e-9);
		assert.closeTo(f.toK, g.toK, 1e-9);
		assert.closeTo(wrap((f.to + g.to) * D), 0, 1e-6);
		assert.closeTo(wrap((f.way + g.way) * D), 0, 1e-6);
	});

	// (Theirs on film: at 7 ft/s about 8 in 10 still turned to the ball, at 10 ft/s
	// 6 in 10, at a sprint 1 in 4.)
	test("the quicker he runs back, the likelier he has turned to go", () => {
		const watch = [7, 10, 16].map((pace) => facesLike(back(pace)).watch);
		assert.isAbove(watch[0]!, 0.65);
		assert.closeTo(watch[1]!, 0.6, 0.2);
		assert.isBelow(watch[2]!, 0.4);
	});

	test("watching is about the ball, going about his way", () => {
		for (const pace of [5, 8, 11]) {
			const s = back(pace);
			const f = facesLike(s);
			assert.isBelow(off(f.to, Math.atan2(s.ball[1], s.ball[0])), 50);
			assert.isBelow(off(f.way, 0), 35);
		}
	});

	// (At a run without the ball NBA men of its side watch it a third of the time or
	// less, defenders half of it and more.)
	test("a man of the ball's side turns to go sooner than a defender", () => {
		const mate = facesLike({ ...back(9), offense: true });
		assert.isBelow(mate.watch, facesLike(back(9)).watch - 0.15);
	});

	test("stood, he watches it", () => {
		for (const offense of [true, false]) {
			const f = facesLike({ ...back(0, 22), ball: [6, 14], offense });
			assert.isAbove(f.watch, 0.65);
		}
	});
});

// A game of ours: defenders on their way back to their rim, 7 to 11 ft/s, the ball
// behind them. (Theirs, 219 such on film: more than 120 degrees off the way they go,
// so backward, 46 in 100. Ours before they learned it: 10.)
test("half the time a defender on his way back goes backward", () => {
	const seed = "facing";
	const { events, players } = fakeGame(seed, 16);
	const tl = compileCourt({
		events,
		// (With ratings, so each is the possession sim's - see CourtTimeline.gaits.)
		players: players.map((p) => ({
			...p,
			ratings: {
				hgt: 50,
				spd: 55,
				jmp: 55,
				stre: 50,
				diq: 50,
				oiq: 50,
				drb: 50,
				pss: 50,
			},
		})),
		gid: gidOf(seed),
		step: true,
		possession: true,
	});
	let all = 0;
	let backward = 0;
	for (let t = 300; t < tl.end - 300; t += 200) {
		const seg = tl.ball.findLast((b) => b.t0 <= t);
		if (seg?.kind !== "hold" || seg.dead || fastAt(tl, t) > 1.001) {
			continue;
		}
		const h = evalPlayer(tl, seg.pid, t);
		for (const tr of tl.tracks.values()) {
			if (tr.pid < 0 || tr.team === h.team) {
				continue;
			}
			const p = evalPlayer(tl, tr.pid, t);
			const a = evalPlayer(tl, tr.pid, t - 270);
			const b = evalPlayer(tl, tr.pid, t + 270);
			const vx = (b.x - a.x) / 0.54;
			const vy = (b.y - a.y) / 0.54;
			const pace = Math.hypot(vx, vy);
			const way = Math.atan2(vy, vx);
			const at = (x: number, y: number) =>
				off(Math.atan2(y - p.y, x - p.x), way);
			if (
				!p.shown ||
				pace < 7 ||
				pace > 11 ||
				at(h.x, h.y) < 120 ||
				at(rimX(h.team), COURT_H / 2) > 50 ||
				Math.hypot(h.x - p.x, h.y - p.y) < 7
			) {
				continue;
			}
			all++;
			if (off(facingAt(tl, tr.pid, t), way) > 120) {
				backward++;
			}
		}
	}
	assert.isAbove(all, 100);
	const share = backward / all;
	assert.isAbove(share, 0.3, `${backward} of ${all}`);
	assert.isBelow(share, 0.7, `${backward} of ${all}`);
}, 300_000);
