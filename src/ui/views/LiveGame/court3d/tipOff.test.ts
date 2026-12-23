import { assert, describe, test } from "vitest";
import {
	compileCourt,
	type CourtPlayer,
	type CourtTimeline,
	type RawEvent,
} from "./director.ts";
import { makeCamera, project, REPLAY_RIG } from "./camera.ts";
import { ballSpot } from "./crewSense.ts";
import { TOSS } from "./officials.ts";
import { cameraCuts, whereIs } from "./evaluate.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";
import { tipView } from "./tipOff.ts";

const game = (gid: number): CourtTimeline => {
	const players: CourtPlayer[] = [];
	const events: RawEvent[] = [{ type: "init", boxScore: {} }];
	for (const raw of [0, 1] as const) {
		for (const [j, pos] of ["PG", "SG", "SF", "PF", "C"].entries()) {
			const pid = raw * 10 + j + 1;
			players.push({ pid, team: raw === 0 ? 1 : 0, pos });
			events.push(
				{ type: "stat", t: raw, pid, s: "pts", amt: 0 },
				{ type: "stat", t: raw, pid, s: "gs", amt: 1 },
			);
		}
	}
	events.push(
		{ type: "jumpBall", t: 0, pid: 5, pid2: 15, clock: 12 },
		{ type: "fgaTp", t: 0, pid: 2, clock: 11.7, desperation: false },
		{ type: "tp", t: 0, pid: 2, clock: 11.6 },
		{ type: "stat", t: 0, pid: 2, s: "pts", amt: 3 },
		{ type: "endOfPeriod", t: 0, reason: "noShot", clock: 0 },
		{ type: "gameOver" },
	);
	return compileCourt({ events, players, gid });
};
const JUMPERS = [5, 15];
const shotOf = (tl: CourtTimeline) => {
	const s = tl.shots[0]!;
	assert.equal(s.kind, "tip");
	const toss = tl.fx.find((f) => f.kind === "toss")!.t;
	return { s, toss, at: (t: number) => tipView(tl, s, t, false) };
};
// A point on the picture: shares of it, across and down.
const W = 1600;
const H = 900;
const onPicture = ({ at, shot }: ReturnType<typeof tipView>, p: Pt3) => {
	const cam = makeCamera(shot, W, H, { ...REPLAY_RIG, at });
	const q = project(cam, p);
	return { x: q.x / W, y: q.y / H, depth: q.depth };
};

describe("the opening tip", () => {
	test("one shot, from them coming out to the circle till the ball is won", () => {
		const tl = game(3);
		const { s, toss } = shotOf(tl);
		assert.equal(s.t0, tl.beats[0]!.preStart);
		assert.isAbove(s.t1, toss + 1500);
		// (Play goes on through the end of it: no dip there, a straight cut.)
		assert.include(cameraCuts(tl), s.t0);
		assert.notInclude(cameraCuts(tl), s.t1);
	});

	test("the two who jump for it beside each other, one of them all in sight, the ball in the picture all the way up", () => {
		for (const gid of [3, 8, 21]) {
			const tl = game(gid);
			const { toss, at } = shotOf(tl);
			const view = at(toss - 100);
			const place = (p: Pt) => onPicture(view, { ...p, z: 5 });
			const them = JUMPERS.map((pid) => place(whereIs(tl, pid, toss - 100)));
			assert.isAbove(Math.abs(them[0]!.x - them[1]!.x), 0.07);
			const others = [
				TOSS,
				...[...tl.tracks.keys()]
					.filter((pid) => !JUMPERS.includes(pid))
					.map((pid) => whereIs(tl, pid, toss - 100)),
			].map(place);
			for (const p of others) {
				assert.isAbove(p.depth, 8);
			}
			// (In front of him, and over him by more than half a man.)
			const clear = them.filter((q) =>
				others.every(
					(p) => p.depth > q.depth - 1 || Math.abs(p.x - q.x) > 0.05,
				),
			);
			assert.isAtLeast(clear.length, 1, `${gid}`);
			const top = onPicture(at(toss + 520), {
				x: COURT_W / 2,
				y: COURT_H / 2,
				z: 10.8,
			});
			assert.isAbove(top.y, 0.05);
			// The man who has won it, in the picture with it.
			const won = tl.shots[0]!.t1 - 1;
			const ball = { ...ballSpot(tl, won), z: 3 };
			const has = onPicture(at(won), ball);
			assert.isAbove(has.x, 0.08);
			assert.isBelow(has.x, 0.92);
		}
	});

	test("one move on the floor, on the same way in on every device", () => {
		const tl = game(3);
		const { s, at } = shotOf(tl);
		let was = at(s.t0);
		for (let t = s.t0 + 50; t < s.t1; t += 50) {
			const view = at(t);
			// (Slower than a man walks, no higher than his head, off the front
			// row.)
			assert.isBelow(
				Math.hypot(view.at.x - was.at.x, view.at.y - was.at.y),
				0.25,
			);
			assert.isBelow(view.at.z, 7);
			assert.isAtMost(view.at.y, COURT_H + 2.01);
			was = view;
		}
		assert.deepEqual(shotOf(game(3)).at(s.t1 - 400), at(s.t1 - 400));
	});
});
