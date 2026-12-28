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
import { nflAsWas, nflSelf, nflSelvesAhead } from "./nflMover.ts";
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
