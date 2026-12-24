import { afterAll, assert, beforeAll, test } from "vitest";
import { compileCourt } from "./director.ts";
import { armsDrawn, bodyPoint, evalPlayer, poseOf } from "./evaluate.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import { bodyOf } from "./poses.ts";
import { fakeGame, gidOf } from "./testGame.ts";

// (As games are staged: played by the learned engine.)
const importNode = (name: string) => import(/* @vite-ignore */ name);
beforeAll(async () => {
	const fs = await importNode("node:fs");
	const buf: Uint8Array = fs.readFileSync("public/img/possessions/engine.bin");
	setNets(
		parseNets(
			buf.buffer.slice(
				buf.byteOffset,
				buf.byteOffset + buf.byteLength,
			) as ArrayBuffer,
		),
	);
});
afterAll(() => {
	setNets(undefined);
});

// Off on his dribble, a man runs: his chest rides over his hips as steady as
// film's handlers have theirs, and his hips rise and fall on his own steps -
// no lurch forward and dip every bounce, a gallop over legs that run.
const LOOK = 1000 / 30;
const GOING = 8;
// (A moment's own part of it: off how it is over this many looks either side.)
const ROUND = 9;
const quick = (x: readonly number[]): number[] =>
	x.slice(ROUND, x.length - ROUND).map((at, i) => {
		let sum = 0;
		for (let k = 0; k <= 2 * ROUND; k++) {
			sum += x[i + k]!;
		}
		return at - sum / (2 * ROUND + 1);
	});
const spread = (x: readonly number[]): number =>
	Math.sqrt(x.reduce((sum, at) => sum + at * at, 0) / x.length);
const middle = (x: readonly number[]): number =>
	x.toSorted((a, b) => a - b)[x.length >> 1]!;

test("a man running with the ball doesn't gallop", { timeout: 300_000 }, () => {
	const { events, players } = fakeGame("gallop", 40);
	const tl = compileCourt({
		events,
		// (Each with ratings: only men who have them go about their own way.)
		players: players.map((p, i) => ({
			...p,
			ratings: {
				hgt: 25 + 15 * ["PG", "SG", "SF", "PF", "C"].indexOf(p.pos ?? "SF"),
				spd: 70 - (i % 4) * 8,
				jmp: 50,
				stre: 50,
				diq: 50,
				oiq: 50,
			},
		})),
		gid: gidOf("gallop"),
		step: true,
		possession: true,
		learned: true,
	});
	const leans: number[] = [];
	const hips: number[] = [];
	for (const [i, seg] of tl.ball.entries()) {
		if (seg.kind !== "hold" || seg.style === "hold") {
			continue;
		}
		const body = bodyOf(tl.gaits?.get(seg.pid)?.inches ?? 79);
		const till = tl.ball[i + 1]?.t0 ?? tl.end;
		let lean: number[] = [];
		let hip: number[] = [];
		const done = () => {
			if (lean.length > 3 * ROUND) {
				leans.push(spread(quick(lean)));
				hips.push(spread(quick(hip)));
			}
			lean = [];
			hip = [];
		};
		for (let t = seg.t0; t < till; t += LOOK) {
			const st = evalPlayer(tl, seg.pid, t);
			const was = evalPlayer(tl, seg.pid, t - 100);
			const dx = st.x - was.x;
			const dy = st.y - was.y;
			const far = Math.hypot(dx, dy);
			if (!st.shown || far * 10 < GOING || far > 3) {
				done();
				continue;
			}
			const sk = armsDrawn(st, body, poseOf(st));
			const mid = (a: Parameters<typeof bodyPoint>[1], b: typeof a) => {
				const p = bodyPoint(st, a);
				const q = bodyPoint(st, b);
				return { x: (p.x + q.x) / 2, y: (p.y + q.y) / 2, z: (p.z + q.z) / 2 };
			};
			const low = mid(sk.legR.root, sk.legL.root);
			const high = mid(sk.armR.root, sk.armL.root);
			lean.push(((high.x - low.x) * dx + (high.y - low.y) * dy) / far);
			hip.push(low.z);
		}
		done();
	}
	assert.isAbove(leans.length, 20);
	// (Feet: .05 and .09; .09 and .13 with their chests on another man's
	// steps.)
	assert.isBelow(middle(leans), 0.075);
	assert.isBelow(middle(hips), 0.11);
});
