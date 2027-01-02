import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { ballDrawn } from "./ballTrue.ts";
import { compileCourt, type CourtTimeline } from "./director.ts";
import { bodyPoint, poseOf, selvesAhead } from "./evaluate.ts";
import {
	BALL_R,
	COURT_H,
	COURT_W,
	endX,
	RIM_Z,
	withEndsAt,
} from "./geometry.ts";
import { netsForTests } from "./learned/forTests.ts";
import { setNets } from "./learned/load.ts";
import { readNet } from "./mover/net.ts";
import { setNet } from "./mover/men.ts";
import { setFinishes, unpackFinishes } from "./moves/finish.ts";
import { RING } from "./physics.ts";
import { bodyOf, headOf } from "./poses.ts";
import { momentAt } from "./scene.ts";
import { compile, fakeGame, gidOf } from "./testGame.ts";

// A dunk goes over the rim: with the filmed men and the learned one, as every
// device has them, nobody brings the ball up through the ring from under it.
const importNode = (name: string) => import(/* @vite-ignore */ name);
const shipped = async (name: string): Promise<Uint8Array> => {
	const { readFileSync } = await importNode("node:fs");
	const { gunzipSync } = await importNode("node:zlib");
	const file = readFileSync(`public/img/moves/${name}`);
	return new Uint8Array(file[0] === 0x1f ? gunzipSync(file) : file);
};
const body = bodyOf();
// (So long before he throws it down, ms; and so far into the iron nobody sees.)
const BEFORE = 420;
const UNSEEN = 0.15;
// (Brushed by no deeper than this, feet.)
const GRAZES = 0.25;
const COMES = 1500;

// (Every ball thrown down through the ring: whose, and when.)
const dunksOf = (tl: CourtTimeline): { pid: number; t: number }[] =>
	[...tl.tracks.values()].flatMap(({ pid, acts }) =>
		acts.flatMap(({ rim, t0, t1 }) => {
			const down =
				rim &&
				tl.ball.find(
					(b, i) =>
						b.kind === "fly" &&
						"pid" in b.from &&
						b.from.pid === pid &&
						b.t0 > t0 &&
						b.t0 < t1 &&
						tl.ball[i - 1]?.kind === "hold",
				);
			return down ? [{ pid, t: down.t0 }] : [];
		}),
	);

describe("3D: a dunk goes over the rim", () => {
	beforeAll(async () => {
		setFinishes(unpackFinishes(await shipped("finishes.bin")));
		setNet(readNet(await shipped("mover.bin")));
	});
	afterAll(() => {
		setNets(undefined);
		setFinishes([]);
		setNet(undefined);
	});

	test("never up through the ring from under it", { timeout: 240_000 }, () => {
		const wrong: string[] = [];
		let dunks = 0;
		for (const seed of ["a", "b", "c"]) {
			const { tl } = compile(seed);
			for (const { pid, t } of dunksOf(tl)) {
				dunks += 1;
				let was: number | undefined;
				let into = 0;
				for (let ms = -BEFORE; ms <= 0; ms += 1000 / 60) {
					const p = withEndsAt(tl, t + ms, () =>
						ballDrawn(tl, t + ms, () => body),
					);
					const x = withEndsAt(tl, t + ms, () =>
						endX(p.x < COURT_W / 2 ? 0 : 1),
					);
					const out = Math.hypot(p.x - x, p.y - COURT_H / 2);
					into = Math.max(into, BALL_R - Math.hypot(out - RING, p.z - RIM_Z));
					if (was !== undefined && was <= RIM_Z && p.z > RIM_Z && out < 0.6) {
						wrong.push(`${seed}: ${pid} up through it at ${Math.round(t)}`);
					}
					was = p.z;
				}
				if (into > UNSEEN) {
					wrong.push(
						`${seed}: ${pid} ${into.toFixed(2)} ft into the iron at ${Math.round(t)}`,
					);
				}
			}
		}
		assert.isAbove(dunks, 8);
		assert.deepEqual(wrong, []);
	});

	// (The learned plays, and every man moving by himself, as on every device. No NBA dunker on film
	// has it come down out of the net on his head, or his head in the net behind it: he
	// goes by beside the ring.)
	test(
		"down out of the net beside him, not on his head",
		{
			timeout: 240_000,
		},
		async () => {
			setNets(await netsForTests());
			const wrong: string[] = [];
			// (How far over the floor the ball is from him as it goes in: 1.8 ft, the
			// middle one of 114 in the NBA.)
			const clear: number[] = [];
			let dunks = 0;
			for (const seed of ["a", "b", "c", "d"]) {
				const { events, players } = fakeGame(seed, 60);
				const tl = compileCourt({
					events,
					players,
					gid: gidOf(seed),
					step: true,
					possession: true,
					learned: true,
				});
				const pids = [...tl.tracks.keys()].filter((pid) => pid >= 0);
				const roster = pids.map((pid) => ({ pid }));
				const his = new Set<number>();
				for (const { pid, t } of dunksOf(tl)) {
					let nearest = Infinity;
					// (Watched from his run in to it on, as the picture is.)
					for (let at = t - COMES; at <= t + 700; at += 1000 / 60) {
						for (const bit of selvesAhead(tl, pids, at, at < t - COMES + 10)) {
							bit();
						}
						if (at < t + 50) {
							continue;
						}
						const { ball, players: men } = momentAt(tl, at, roster, () => body);
						const st = men.find((p) => p.pid === pid);
						if (!st?.moved) {
							continue;
						}
						his.add(t);
						if (at < t + 50 + 1000 / 60) {
							clear.push(Math.hypot(ball.x - st.x, ball.y - st.y));
						}
						const head = bodyPoint(st, headOf(body, poseOf(st)));
						nearest = Math.min(
							nearest,
							Math.hypot(ball.x - head.x, ball.y - head.y, ball.z - head.z),
						);
					}
					if (nearest < BALL_R + body.headR - GRAZES) {
						wrong.push(
							`${seed}: ${nearest.toFixed(2)} ft from ${pid}'s head after ${Math.round(t)}`,
						);
					}
				}
				dunks += his.size;
			}
			assert.isAbove(dunks, 5);
			clear.sort((a, b) => a - b);
			assert.isAbove(clear[clear.length >> 1]!, 1);
			assert.deepEqual(wrong, []);
		},
	);
});
