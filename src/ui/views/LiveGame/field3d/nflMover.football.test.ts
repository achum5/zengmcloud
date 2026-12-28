import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import { afterAll, assert, beforeAll, describe, test } from "vitest";
import { bodyPoint, inOnePicture } from "../court3d/evaluate.ts";
import { setNet } from "../court3d/mover/men.ts";
import { readNet, sumsSoon } from "../court3d/mover/net.ts";
import { type Body, skeleton } from "../court3d/poses.ts";
import { compileField, type FieldTimeline, type Play } from "./director.ts";
import { manAt, spotIn } from "./evaluate.ts";
import { gridironBody, gridironState } from "./gridiron.ts";
import { lockedUp, type OnField } from "./gridironContact.ts";
import { fallsOf } from "./nflFalls.ts";
import { nflAsWas, nflHandsOf, nflSelf, nflSelvesAhead } from "./nflMover.ts";
import { lets, throwsOf } from "./nflThrows.ts";
import { simGames } from "./testGames.ts";

// Football's men moving by themselves (see nflMover.ts), by the network that is
// in the game.
let plain: FieldTimeline;
let timed: FieldTimeline;
let bodies: Map<number, Body>;
beforeAll(async () => {
	const [game] = await simGames([41]);
	const input = { events: game!.events, players: game!.roster, gid: 0 };
	plain = compileField(input);
	timed = compileField({ ...input, nfl: true });
	bodies = new Map(game!.roster.map((p) => [p.pid, gridironBody(73, 215)]));
	const file = readFileSync("public/img/moves/moverFootball.bin");
	setNet(readNet(new Uint8Array(gunzipSync(file)), await sumsSoon()));
}, 60_000);
afterAll(() => setNet(undefined));

// (All of it made that is, as it is with the men lining up for it.)
const lineUp = (play: Play) => {
	for (let t = play.snap - 4000; t < play.snap - 1000; t += 80) {
		for (const bit of nflSelvesAhead(play, bodies, t, t === play.snap - 4000)) {
			bit();
		}
	}
};
// Everybody on a play, thirty times a second: `f` told each man as he stands
// and as he is by himself.
const watch = (
	play: Play,
	f: (
		role: string,
		me: ReturnType<typeof nflSelf>,
		was: ReturnType<typeof nflSelf>,
		t: number,
	) => void,
) => {
	lineUp(play);
	for (let i = 0, t = play.snap - 1000; t < play.whistle; i++, t += 1000 / 30) {
		if (i % 3 === 0) {
			for (const bit of nflSelvesAhead(play, bodies, t)) {
				bit();
			}
		}
		inOnePicture(() => {
			for (const part of play.parts) {
				const st = manAt(play, part, t);
				if (st) {
					const body = bodies.get(part.pid)!;
					const was = gridironState(st, body);
					const now = nflAsWas(play, part.pid, t) ?? st;
					f(part.role, nflSelf(play, now, body, t), was, t);
				}
			}
		});
	}
};
const fromScrimmage = (tl: FieldTimeline) =>
	tl.plays.filter((p) => p.kind === "run" || p.kind === "pass");

// Who catches a pass on it, and when.
const caughtBy = (play: Play) =>
	play.ball.flatMap((b, k) => {
		const next = play.ball[k + 1];
		const part =
			b.kind === "fly" &&
			b.t0 > play.snap + 500 &&
			b.t1 < play.whistle &&
			next?.kind === "held" &&
			play.parts.find(
				(p) =>
					p.pid === next.pid &&
					p.legs.some(
						(l) =>
							l.t0 <= b.t1 &&
							l.t1 >= b.t1 &&
							(l.arms === "catch" ||
								l.move === "catch" ||
								l.move === "leapCatch"),
					),
			);
		return part ? [{ part, t: b.t1 }] : [];
	});

describe("football's men moving by themselves", () => {
	test("everybody on it nearly all of the time, the line and the quarterback too, each of them where the play has him", () => {
		const share: Record<string, [number, number]> = {};
		for (const play of fromScrimmage(timed).slice(0, 2)) {
			const last = new Map<number, number[]>();
			watch(play, (role, me, was, t) => {
				const s = (share[role] ??= [0, 0]);
				s[0] += me.moved ? 1 : 0;
				s[1] += 1;
				if (!me.moved) {
					last.delete(me.pid);
					return;
				}
				assert(Number.isFinite(me.x + me.y + me.yaw + (me.look ?? 0)));
				assert(me.moved.j.every(Number.isFinite));
				assert.isBelow(Math.hypot(me.x - was.x, me.y - was.y), 2);
				// (On from where he was a thirtieth of a second ago.)
				const before = last.get(me.pid);
				if (before) {
					assert.isBelow(
						Math.hypot(me.x - before[0]!, me.y - before[1]!),
						1.3,
						`${role} at ${t - play.snap}`,
					);
				}
				last.set(me.pid, [me.x, me.y]);
			});
		}
		assert.isAbove(share.CB![0] / share.CB![1], 0.6);
		assert.isAbove(share.FS![0] / share.FS![1], 0.6);
		for (const role of ["LT", "C", "RT", "DT", "QB"]) {
			assert.isAbove(share[role]![0] / share[role]![1], 0.6, role);
		}
	});

	test("the ball in his hands, the arm he has it in is the play's own", () => {
		let runs = 0;
		for (const play of timed.plays
			.filter((p) => p.kind === "run")
			.slice(0, 5)) {
			watch(play, (_, me, was, t) => {
				const part = play.parts.find((p) => p.pid === me.pid)!;
				// (All the while round then: his legs are many a second.)
				const [ball, ...more] = new Set(
					part.legs
						.filter((x) => x.t0 < t + 200 && x.t1 > t - 200)
						.map((x) => x.ball),
				);
				if (
					!me.moved ||
					more.length > 0 ||
					(ball !== "carry" && ball !== "carryL")
				) {
					return;
				}
				runs += 1;
				const arm = me.posed!.moved!.arm!;
				assert.strictEqual(arm.hand, ball === "carry" ? "R" : "L");
				assert.closeTo(arm.w, 1, 1e-6);
				assert.isBelow(Math.hypot(me.x - was.x, me.y - was.y), 2);
			});
		}
		assert.isAbove(runs, 0);
	});

	test("out for a ball, spinning and cutting he is his own too: both hands on it as it gets there, high or low, all the way round", () => {
		const up: number[] = [];
		const round: number[] = [];
		const handsOf = nflHandsOf(bodies);
		const all = fromScrimmage(timed);
		const plays = new Set([
			...all.filter((p) => caughtBy(p).length > 0).slice(0, 5),
			...all
				.filter((p) =>
					p.parts.some((q) =>
						q.legs.some((l) => l.move === "spin" && l.t0 < p.whistle),
					),
				)
				.slice(0, 2),
		]);
		for (const play of plays) {
			const caught = caughtBy(play);
			lineUp(play);
			const spun = new Map<number, number>();
			const last = new Map<number, number>();
			for (let k = 0, t = play.snap - 1000; t < play.whistle; k++, t += 40) {
				if (k % 2 === 0) {
					for (const bit of nflSelvesAhead(play, bodies, t)) {
						bit();
					}
				}
				for (const { part, t: at } of caught) {
					if (at < t || at >= t + 40) {
						continue;
					}
					const st = manAt(play, part, at)!;
					const body = bodies.get(part.pid)!;
					const me = nflSelf(play, st, body, at);
					assert.isAbove(me.moved?.w ?? 0, 0.9, part.role);
					const ball = handsOf(st, { play, t: at })!;
					const sk = skeleton(body, me.posed!);
					// (The middle of his wrists: half a foot off it as he holds it.)
					const [r, l] = [sk.armR, sk.armL].map((a) => bodyPoint(me, a.end));
					assert.isBelow(
						Math.hypot(
							(r!.x + l!.x) / 2 - ball.x,
							(r!.y + l!.y) / 2 - ball.y,
							(r!.z + l!.z) / 2 - ball.z,
						),
						0.75,
						`${part.role} at ${ball.z}`,
					);
					up.push(ball.z);
				}
				for (const part of play.parts) {
					const l = part.legs.find((x) => x.t0 <= t && x.t1 > t);
					const st = l?.move === "spin" && manAt(play, part, t);
					if (!st) {
						last.delete(part.pid);
						continue;
					}
					const me = nflSelf(play, st, bodies.get(part.pid)!, t);
					const was = last.get(part.pid);
					if (was !== undefined && me.moved) {
						const d = me.yaw - was;
						spun.set(
							part.pid,
							(spun.get(part.pid) ?? 0) + Math.atan2(Math.sin(d), Math.cos(d)),
						);
					}
					last.set(part.pid, me.yaw);
				}
			}
			round.push(...[...spun.values()].map(Math.abs));
		}
		assert.isAbove(up.length, 3);
		assert.isAbove(Math.max(...up) - Math.min(...up), 1);
		assert.isAbove(round.length, 0);
		assert.isAbove(Math.min(...round), Math.PI);
	}, 20_000);

	test("brought down, the two of them are their own till they are up again: down on the turf together, and up off it", () => {
		const plays = fromScrimmage(timed)
			.filter((p) =>
				p.parts.some((q) => fallsOf(p, q).some((f) => f.hold < 0 && f.up)),
			)
			.slice(0, 4);
		let both = 0;
		for (const play of plays) {
			lineUp(play);
			const men = play.parts.flatMap((part) =>
				fallsOf(play, part)
					.filter((f) => f.up)
					.map((f) => ({ part, f })),
			);
			const high = new Map<string, number>();
			const end = Math.max(...men.map(({ f }) => f.up![1]));
			for (let t = play.snap - 1000; t < end; t += 40) {
				for (const bit of nflSelvesAhead(play, bodies, t)) {
					bit();
				}
				for (const { part, f } of men) {
					for (const [is, at] of [
						["held", f.held[0]],
						["down", f.t1 + 300],
						["up", f.up![1] - 20],
					] as const) {
						if (at < t || at >= t + 40) {
							continue;
						}
						const st = manAt(play, part, at)!;
						const body = bodies.get(part.pid)!;
						const me = nflSelf(play, st, body, at);
						assert.isAbove(me.moved?.w ?? 0, 0.9, `${part.role} ${is}`);
						const sk = skeleton(body, me.posed!);
						high.set(`${part.pid} ${is}`, bodyPoint(me, sk.pelvis).z);
					}
				}
			}
			for (const { part } of men) {
				both++;
				assert.isAbove(high.get(`${part.pid} held`)!, 1.8, part.role);
				assert.isBelow(high.get(`${part.pid} down`)!, 1.3, part.role);
				assert.isAbove(high.get(`${part.pid} up`)!, 2.2, part.role);
			}
		}
		assert.isAbove(both, 5);
	}, 20_000);

	test("a quarterback's throw is his own: his hand up over his shoulder as it goes, and it leaves from there", () => {
		const handsOf = nflHandsOf(bodies);
		let thrown = 0;
		for (const play of timed.plays
			.filter((p) => p.kind === "pass")
			.slice(0, 6)) {
			const part = play.parts.find((p) => throwsOf(play, p).length > 0);
			if (!part) {
				continue;
			}
			const [x] = throwsOf(play, part);
			lineUp(play);
			for (let t = play.snap - 1000; t < x!.t; t += 80) {
				for (const bit of nflSelvesAhead(play, bodies, t)) {
					bit();
				}
			}
			const st = manAt(play, part, x!.t - 1)!;
			const me = nflSelf(play, st, bodies.get(part.pid)!, x!.t - 1);
			assert.isAbove(me.moved?.w ?? 0, 0.9);
			const from = handsOf({ ...st, ball: "throw" }, undefined, {
				play,
				t: x!.t - 1,
			})!;
			const at = lets(x!, me);
			assert.isBelow(
				Math.hypot(from.x - at.x, from.y - at.y, from.z - at.z),
				1.2,
			);
			thrown++;
		}
		assert.isAbove(thrown, 2);
	}, 20_000);

	test("up against each other on the line, no helmet through another, hands on the man", () => {
		let near = 0;
		let through = 0;
		let on = 0;
		for (const play of fromScrimmage(timed).slice(0, 2)) {
			lineUp(play);
			for (let t = play.snap - 1000; t < play.whistle; t += 80) {
				for (const bit of nflSelvesAhead(play, bodies, t)) {
					bit();
				}
				const men = play.parts.flatMap((part) => {
					const of = manAt(play, part, t);
					const body = bodies.get(part.pid)!;
					return of ? [{ of, body, st: nflSelf(play, of, body, t) }] : [];
				}) as OnField[];
				if (t < play.snap + 600) {
					continue;
				}
				const heads = lockedUp(men).flatMap((m) =>
					m.of.move === "engage" || m.of.move === "passSet"
						? [
								{
									m,
									at: bodyPoint(m.st, skeleton(m.body, m.st.posed).head),
								},
							]
						: [],
				);
				for (const a of heads) {
					on += (a.m.st.posed.holdOn?.R?.w ?? 0) > 0.5 ? 1 : 0;
					for (const b of heads) {
						if (a.m.st.team < b.m.st.team) {
							const d = Math.hypot(
								a.at.x - b.at.x,
								a.at.y - b.at.y,
								a.at.z - b.at.z,
							);
							near += d < 2 ? 1 : 0;
							through += d < 0.9 ? 1 : 0;
						}
					}
				}
			}
		}
		assert.isAbove(near, 20);
		assert.isAbove(on, 20);
		assert.isBelow(through / near, 0.1);
	});

	test("today's live field knows nothing of it", () => {
		const [play] = fromScrimmage(plain);
		assert.isEmpty(nflSelvesAhead(play, bodies, play!.snap));
		const part = play!.parts.find((p) => p.role === "CB")!;
		const st = manAt(play!, part, play!.snap)!;
		const body = bodies.get(part.pid)!;
		assert.deepEqual(
			nflSelf(play, st, body, play!.snap),
			gridironState(st, body),
		);
		assert.isUndefined(nflAsWas(play!, part.pid, play!.snap));
		assert.isDefined(spotIn(play!, part, play!.snap));
	});
});
