import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { compileStaged } from "./director.ts";
import { evalPlayer, floorSpotOf, poseOf, whereIs } from "./evaluate.ts";
import { withEndsAt } from "./geometry.ts";
import { setNets } from "./learned/load.ts";
import { parseNets } from "./learned/nets.ts";
import {
	mergeCourt,
	partsOf,
	periodFrom,
	startsPeriod,
	type Staged,
} from "./parts.ts";
import { bodyOf, skeleton } from "./poses.ts";
import { startsOf } from "./starts.ts";
import { pickShotSpots, withShotsAt } from "../../../../common/shotSpots.ts";
import { simRealGame } from "../../../../worker/core/GameSim.basketball/realGameForTests.ts";

// WHERE ONE PIECE OF A GAME GOES ON INTO THE NEXT (see parts.ts's A LIVE
// JOIN) - every one of them in a game, a period of it at a time. Each man is
// handed over there whole: where he is, his weight on his last steps, the way
// he is turning, his feet. So nothing of him is thrown at a join any more than
// it is between two of them - nobody hopping, nobody spun round, no foot
// dragged over - and a few seconds on he is the very man the piece staged on
// its own (a clip of it) has, drawn on the very same steps.
const importNode = (name: string) => import(/* @vite-ignore */ name);
const FRAME = 1000 / 60;
// Looked at this long (ms) before a join and after it - and as long, this
// far on from it, for how the same men go between joins.
const LOOK = [-600, 1000] as const;
const AWAY = 4000;
// A few seconds on, and for how long from there.
const SETTLED = 5000;
const SAME_FOR = 12_000;

describe("3D: a game's pieces going on into each other", () => {
	let game: Parameters<typeof compileStaged>[0];
	beforeAll(async () => {
		const { readFileSync } = await importNode("node:fs");
		const buf: Uint8Array = readFileSync("public/img/possessions/engine.bin");
		setNets(
			parseNets(
				buf.buffer.slice(
					buf.byteOffset,
					buf.byteOffset + buf.byteLength,
				) as ArrayBuffer,
			),
		);
		const real = await simRealGame(11);
		pickShotSpots(real.events, 4242);
		game = {
			events: withShotsAt(real.events),
			players: real.players,
			gid: 4242,
			gender: "male",
			step: true,
			possession: true,
			floor: false,
			learned: true,
			moves: false,
		};
	});
	afterAll(() => {
		setNets(undefined);
	});

	const body = bodyOf();
	const seen = (tl: Staged, pid: number, t: number) =>
		withEndsAt(tl, t, () => evalPlayer(tl, pid, t));
	// His hips, head and feet over the floor, and which way he faces.
	const partsAt = (tl: Staged, pid: number, t: number) =>
		withEndsAt(tl, t, () => {
			const st = evalPlayer(tl, pid, t);
			if (!st.shown) {
				return undefined;
			}
			const sk = skeleton(body, poseOf(st));
			const c = Math.cos(st.yaw);
			const s = Math.sin(st.yaw);
			return {
				yaw: st.yaw,
				at: [{ f: 0, s: 0, u: 0 }, sk.head, sk.legR.end, sk.legL.end].map(
					(v) => [
						st.x + v.f * c + v.s * s,
						st.y + v.f * s - v.s * c,
						st.z + v.u,
					],
				),
			};
		});
	// The hardest each is thrown over [a, b] - how much its speed changes from
	// one frame to the next, feet a second - and the most he turns in a frame.
	const thrown = (tl: Staged, pid: number, a: number, b: number) => {
		const most = { hips: 0, head: 0, feet: 0, turn: 0 };
		let was: ReturnType<typeof partsAt>;
		let went: number[][] | undefined;
		for (let t = a; t <= b; t += FRAME) {
			const now = partsAt(tl, pid, t);
			const goes =
				now &&
				was &&
				now.at.map((p, i) =>
					p.map((x, k) => ((x - was!.at[i]![k]!) * 1000) / FRAME),
				);
			if (now && was) {
				const d = now.yaw - was.yaw;
				most.turn = Math.max(
					most.turn,
					Math.abs(Math.atan2(Math.sin(d), Math.cos(d))),
				);
			}
			if (goes && went) {
				const by = goes.map((v, i) =>
					Math.hypot(...v.map((x, k) => x - went![i]![k]!)),
				);
				most.hips = Math.max(most.hips, by[0]!);
				most.head = Math.max(most.head, by[1]!);
				most.feet = Math.max(most.feet, by[2]!, by[3]!);
			}
			was = now;
			went = goes;
		}
		return most;
	};
	const most = (list: number[], share: number) =>
		[...list].sort((a, b) => a - b)[Math.floor(share * (list.length - 1))]!;

	// What each man is thrown by at every join, and between them.
	const joins: Record<string, number[]> = {};
	const between: Record<string, number[]> = {};
	test.each([0, 1, 2, 3])(
		"every join in a game, period %i: nobody hops, spins or drags a foot, and a clip is the game's own",
		(period) => {
			const { events } = game;
			const parts = partsOf(events);
			const begins = parts.filter(
				(p) => p.from === 0 || startsPeriod(events, p.from),
			);
			assert.strictEqual(begins.length, 4);
			const from = begins[period]!.from;
			const mine = parts.filter((p) => periodFrom(events, p.from) === from);
			assert.isAbove(mine.length, 5);
			const put = (into: Record<string, number[]>, x: object) => {
				for (const [k, v] of Object.entries(x)) {
					assert.isTrue(Number.isFinite(v), k);
					(into[k] ??= []).push(v);
				}
			};
			let was: Staged | undefined;
			for (const part of mine) {
				const alone: Staged = compileStaged({
					...game,
					part,
					last: part === parts.at(-1),
				});
				startsOf(alone);
				if (was) {
					// (Every one the same kind: with the ball in play.)
					assert.isTrue(alone.live);
					const at = alone.from!;
					const into = mergeCourt(was, structuredClone(alone));
					for (const [pid, tr] of into.tracks) {
						if (pid < 0) {
							continue;
						}
						if (floorSpotOf(tr, at)) {
							const x = thrown(into, pid, at + LOOK[0], at + LOOK[1]);
							put(joins, x);
							// (A third of a foot in a frame is 20 of these: no man
							// at any join.)
							const who = `${pid} at the join after line ${part.from - 1}`;
							assert.isBelow(x.hips, 15, who);
							assert.isBelow(x.turn, 0.35, who);
						}
						// (At a few moments on from each: one alone may be a quiet
						// one, or a busy one.)
						for (const k of [1, 2, 3]) {
							const t = at + k * AWAY;
							if (t + LOOK[1] < alone.end && floorSpotOf(tr, t)) {
								put(between, thrown(into, pid, t + LOOK[0], t + LOOK[1]));
							}
						}
						const till = Math.min(alone.end, at + SETTLED + SAME_FOR);
						for (let t = at + SETTLED; t < till; t += 400) {
							const a = seen(alone, pid, t);
							const b = seen(into, pid, t);
							if (!a.shown) {
								continue;
							}
							const who = `${pid}, ${t - at} ms after line ${part.from - 1}`;
							assert.isBelow(Math.hypot(a.x - b.x, a.y - b.y), 0.01, who);
							const d = a.yaw - b.yaw;
							assert.isBelow(
								Math.abs(Math.atan2(Math.sin(d), Math.cos(d))),
								0.01,
								who,
							);
							const p = whereIs(alone, pid, t);
							const q = whereIs(into, pid, t);
							assert.isBelow(Math.hypot(p.x - q.x, p.y - q.y), 0.001, who);
						}
					}
				}
				was = alone;
			}
		},
		300_000,
	);

	// (A period has a hundred of them, one in ten of those a foot or two: the
	// four together.)
	// (A head's middle one 1.43 times as hard, and 1.51 since defenses keep the
	// lane shut: 3.38 and then 3.23 at the joins, 2.37 and then 2.13 between.)
	test("all of them together, no harder than between joins", () => {
		assert.isAbove(joins.hips!.length, 200);
		for (const k of ["hips", "head", "feet"]) {
			for (const share of [0.5, 0.9]) {
				assert.isBelow(
					most(joins[k]!, share),
					1.6 * most(between[k]!, share),
					`${k}, ${share}`,
				);
			}
		}
	});
});
