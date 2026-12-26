import { assert, describe, test } from "vitest";
import { bodyOf } from "./body.ts";
import {
	BALL_OVER,
	ballOn,
	commitLead,
	cushionOf,
	decide,
	defenderOf,
	guardSpot,
	laneFrom,
	moveOn,
	ownSide,
	roomFrom,
	threatOf,
} from "./defense.ts";
import { stood } from "./movement.ts";

const rim = { x: 5.25, y: 25 };
const mid = threatOf(undefined);
const d = defenderOf(7, undefined, bodyOf(undefined));
const dist = (a: { x: number; y: number }, b: { x: number; y: number }) =>
	Math.hypot(a.x - b.x, a.y - b.y);

describe("3D possession sim: a defender's spot", () => {
	test("off the ball he sits where real NBA defenders do: sunk toward the rim and over to the ball, the more the farther the ball", () => {
		// (A man on the wing, 22 ft out.)
		const man = { x: 5.25 + 22 * Math.cos(0.9), y: 25 + 22 * Math.sin(0.9) };
		const near = guardSpot(
			man,
			rim,
			{ x: man.x + 12, y: man.y - 2 },
			false,
			mid,
			d,
		);
		const mid20 = guardSpot(
			man,
			rim,
			{ x: man.x + 15, y: man.y - 13 },
			false,
			mid,
			d,
		);
		const far = guardSpot(
			man,
			rim,
			{ x: man.x + 4, y: man.y - 38 },
			false,
			mid,
			d,
		);
		// (Real medians: 5.5 ft off him within 15 ft of the ball, 6.7 at 20
		// with it just past the arc, 10.9 past 35.)
		assert.closeTo(dist(near, man), 5.5, 1);
		assert.closeTo(dist(mid20, man), 6.7, 1.2);
		assert.closeTo(dist(far, man), 10.5, 1.2);
		// (Between him and the rim: nearer it than his man is.)
		for (const p of [near, mid20, far]) {
			assert.isBelow(dist(p, rim), dist(man, rim));
		}
		// (The ball that far off but still coming up the floor: nearer him.)
		const up = guardSpot(
			man,
			rim,
			{ x: man.x + 36, y: man.y - 14 },
			false,
			mid,
			d,
		);
		assert.isBelow(dist(up, man), dist(far, man) - 2);
	});

	test("off a man who can't shoot he sinks farther; on a shooter he stays closer", () => {
		const man = { x: 27, y: 25 };
		const ball = { x: 30, y: 2 };
		const poor = guardSpot(
			man,
			rim,
			ball,
			false,
			{ ...mid, three: 0, shot: 0 },
			d,
		);
		const great = guardSpot(
			man,
			rim,
			ball,
			false,
			{ ...mid, three: 1, shot: 1 },
			d,
		);
		assert.isAbove(dist(poor, man), dist(great, man) + 2);
	});

	test("on the ball, between his man and the rim, a step and a half off at the arc", () => {
		const man = { x: 29, y: 25 };
		const p = guardSpot(man, rim, man, true, mid, d);
		assert.closeTo(p.y, 25, 1e-9);
		assert.isBelow(p.x, man.x);
		assert.closeTo(dist(p, man), 5.3, 0.6);
		// (Tighter on a shooter, looser on a man who gets by people.)
		assert.isBelow(
			cushionOf(24, { ...mid, three: 1 }, d),
			cushionOf(24, mid, d) - 0.8,
		);
		assert.isAbove(
			cushionOf(24, { ...mid, drive: 1 }, d),
			cushionOf(24, mid, d) + 0.3,
		);
		// (Up close in the paint, out farther picking him up.)
		assert.isBelow(cushionOf(8, mid, d), 3.5);
		assert.isAbove(cushionOf(45, mid, d), 8);
	});
});

describe("3D possession sim: a defender going about it", () => {
	test("sliding, he goes no faster than his slide - and faces the ball", () => {
		const m = stood({ x: 21, y: 22 });
		const { goal, anim } = decide(
			m,
			{
				man: { x: 26, y: 20, vx: 0, vy: -6 },
				on: true,
				ball: { x: 26, y: 20 },
				rim,
				threat: mid,
			},
			d,
		);
		assert.isDefined(goal.face);
		assert.isAtMost(goal.most ?? Infinity, d.slide);
		assert.include(["slide", "shuffle"], anim);
	});

	test("beaten on the drive, he turns and runs with him", () => {
		const m = { ...stood({ x: 24, y: 25 }), vx: -9, vy: 0 };
		const { goal, anim } = decide(
			m,
			{
				// (His man by him on the way to the rim, going hard.)
				man: { x: 22, y: 27, vx: -14, vy: 0 },
				on: true,
				ball: { x: 22, y: 27 },
				rim,
				threat: mid,
			},
			d,
		);
		assert.isUndefined(goal.most);
		assert.isUndefined(goal.face);
		assert.strictEqual(goal.effort, 1);
		assert.include(["run", "shuffle", "slide"], anim);
	});

	test("never through anybody: he steps aside", () => {
		let m = stood({ x: 20, y: 25.3 });
		const other = { x: 15, y: 25 };
		let nearest = Infinity;
		for (let k = 0; k < 60; k++) {
			const was = m;
			m = moveOn(m, { to: { x: 10, y: 25 }, effort: 1 }, d, [other]);
			nearest = Math.min(nearest, dist(m, other));
			// (Never shoved over faster than a man steps.)
			assert.isAtMost(dist(m, was) / 0.05, d.body.top + 8 + 1e-6);
		}
		assert.isAbove(nearest, 1.5);
	});

	test("flat out at a man stood in his way, his spot beyond him: slowed for him in time, not stopped dead on him", () => {
		let m = { ...stood({ x: 20, y: 25 }), vx: 18, vy: 0 };
		const o = { x: 30, y: 25, vx: 0, vy: 0 };
		let nearest = Infinity;
		const paces = [Math.hypot(m.vx, m.vy)];
		for (let k = 0; k < 30; k++) {
			m = moveOn(m, { to: { x: 40, y: 25 }, effort: 1 }, d, [o]);
			nearest = Math.min(nearest, dist(m, o));
			paces.push(Math.hypot(m.vx, m.vy));
		}
		// (Never slower in a tenth of a second by more than a body brakes in
		// one - well short of a jolt, 8 ft/s.)
		for (let k = 2; k < paces.length; k++) {
			assert.isBelow(paces[k - 2]! - paces[k]!, 4);
		}
		assert.isAbove(nearest, 1.5);
		// (And by him, going on.)
		assert.isAbove(m.x, o.x + 2);
	});

	test("on the heels of a man running on ahead of him the same way: kept up with, not stopped dead behind him", () => {
		let m = { ...stood({ x: 20, y: 25 }), vx: 15.8, vy: 0.3 };
		let o = { x: 22.5, y: 25.6, vx: 11.6, vy: -0.4 };
		const paces = [Math.hypot(m.vx, m.vy)];
		for (let k = 0; k < 10; k++) {
			m = moveOn(m, { to: { x: o.x + 6, y: 29 }, effort: 1 }, d, [o]);
			o = { ...o, x: o.x + o.vx * 0.05, y: o.y + o.vy * 0.05 };
			paces.push(Math.hypot(m.vx, m.vy));
		}
		// (No jolt - 8 ft/s slower in a tenth of a second - and on at his pace.)
		for (let k = 2; k < paces.length; k++) {
			assert.isBelow(paces[k - 2]! - paces[k]!, 8);
		}
		assert.isAbove(Math.min(...paces), 9);
	});

	test("a man running through: he steps aside, not backed up the way he goes", () => {
		let m = stood({ x: 20, y: 25 });
		let o = { x: 26, y: 25.2, vx: -15, vy: 0 };
		let nearest = Infinity;
		for (let k = 0; k < 20; k++) {
			m = moveOn(m, { to: { x: 20, y: 25 }, effort: 1 }, d, [o]);
			o = { ...o, x: o.x + o.vx * 0.05 };
			nearest = Math.min(nearest, dist(m, o));
		}
		assert.isAbove(m.x, 18.5);
		assert.isAbove(nearest, 1.2);
	});

	test("going the other way, he sets off sooner for something of his", () => {
		const to = { x: 30, y: 25 };
		const toward = { ...stood({ x: 20, y: 25 }), vx: 8, vy: 0 };
		const still = stood({ x: 20, y: 25 });
		const away = { ...stood({ x: 20, y: 25 }), vx: -8, vy: 0 };
		assert.isBelow(commitLead(toward, to, d), commitLead(still, to, d));
		assert.isBelow(commitLead(still, to, d) + 300, commitLead(away, to, d));
		// (From a stand, 10 ft takes about a second, and a moment to spare.)
		assert.closeTo(commitLead(still, to, d), 1900, 300);
	});

	test("each man his own, the same every time", () => {
		const a = defenderOf(31, { diq: 70, spd: 60 }, bodyOf({ spd: 60 }));
		const b = defenderOf(31, { diq: 70, spd: 60 }, bodyOf({ spd: 60 }));
		assert.deepEqual(a, b);
		// (The sharper his head, the quicker he answers - and the more he
		// reads ahead.)
		const dull = defenderOf(31, { diq: 35 }, bodyOf(undefined));
		assert.isBelow(a.react, dull.react - 80);
		assert.isAbove(a.lead, dull.lead);
	});
});

describe("3D possession sim: getting back", () => {
	const run = (y: number, x = 60) => ({ ...stood({ x, y }), vx: -14, vy: 0 });
	// (His man on the way up the floor, the ball well behind him.)
	const back = (m: ReturnType<typeof run>, mates: ReturnType<typeof run>[]) =>
		decide(
			m,
			{
				man: { x: 55, y: 25, vx: -14, vy: 0 },
				on: false,
				ball: { x: 75, y: 25 },
				rim,
				threat: mid,
				since: 2,
				mates,
			},
			d,
		).goal.to;

	test("down his own side of the floor, over to his spot as he goes", () => {
		const spot = { x: 30, y: 25 };
		const far = laneFrom({ x: 72, y: 40 }, spot, rim, 14);
		const near = laneFrom({ x: 36, y: 40 }, spot, rim, 14);
		assert.isAbove(far, 3);
		assert.isBelow(far, near);
		assert.isBelow(near, 15);
		assert.closeTo(laneFrom({ x: 60, y: 25 }, spot, rim, 14), 0, 1e-9);
		assert.isAbove(back(run(40), []).y, back(run(25), []).y + 2);
	});

	test("up the floor first, the ball only just theirs, across it as he goes", () => {
		// (30 ft over from his place, 25 up the floor from it.)
		const over = (since: number) => {
			const { x, y } = decide(
				{ ...stood({ x: 60, y: 45 }), vx: -9, vy: 0 },
				{
					man: { x: 65, y: 20, vx: -10, vy: 0 },
					on: false,
					ball: { x: 80, y: 25 },
					rim,
					threat: mid,
					since,
					mates: [],
					ahead: 10,
					soon: {
						man: { x: 55, y: 18 },
						ball: { x: 70, y: 25 },
						on: false,
						ms: 1000,
					},
				},
				d,
			).goal.to;
			return (45 - y) / (60 - x);
		};
		assert.isBelow(over(0.5), 0.75 * over(3.5));
		assert.isAbove(over(0.5), 0);
	});

	test("on his way back already as it changes hands, he keeps his pace up", () => {
		const most = (going: number) =>
			decide(
				{ ...stood({ x: 60, y: 25 }), vx: -going, vy: 0 },
				{
					man: { x: 55, y: 25, vx: -10, vy: 0 },
					on: false,
					ball: { x: 80, y: 25 },
					rim,
					threat: mid,
					since: 1,
					mates: [],
					ahead: 5,
					set: { out: 55, ahead: 5, going },
				},
				d,
			).goal.most!;
		assert.isAbove(most(2), 0);
		assert.isAtLeast(most(16), 16);
		assert.isAbove(most(16), most(2));
	});

	test("nor eases off for being back ahead of the rest already", () => {
		// (45 ft out, his man still at the other end. NBA men going back at 12 ft/s
		// as a rebound was had still went 10 from there.)
		const next = (going: number) => {
			const m = { ...stood({ x: 50, y: 25 }), vx: -going, vy: 0 };
			const { goal } = decide(
				m,
				{
					man: { x: 85, y: 25, vx: -6, vy: 0 },
					on: false,
					ball: { x: 86, y: 25 },
					rim,
					threat: mid,
					since: 0.4,
					mates: [],
					ahead: 25,
					set: { out: 50, ahead: 25, going },
					soon: {
						man: { x: 79, y: 25 },
						ball: { x: 80, y: 25 },
						on: false,
						ms: 1000,
					},
				},
				d,
			);
			return m.x - goal.to.x;
		};
		assert.isAbove(next(12), 9.5);
		assert.isBelow(next(3), 8.5);
	});

	test("clear of a teammate beside him, not of one across the floor", () => {
		const m = run(25);
		assert.isAbove(back(m, [run(23)]).y, back(m, []).y + 2);
		assert.isBelow(back(m, [run(27)]).y, back(m, []).y - 2);
		assert.deepEqual(roomFrom(m, [run(45)]), { x: 0, y: 0 });
		// (Coming up on one stood still in his way: over before he is there.)
		const slow = { ...stood({ x: 48, y: 24 }), vx: -2, vy: 0 };
		assert.isAbove(roomFrom(m, [slow]).y, 0.5);
	});

	test("which side of his place he comes back on: another draw each trip, as wide as NBA men's", () => {
		const all: number[] = [];
		for (let pid = 1; pid <= 40; pid++) {
			for (let k = 0; k < 40; k++) {
				all.push(ownSide(pid, 5000 + k * 24_100));
			}
		}
		const mean = all.reduce((a, b) => a + b, 0) / all.length;
		const sd = Math.sqrt(
			all.reduce((a, b) => a + (b - mean) ** 2, 0) / all.length,
		);
		assert.closeTo(mean, 0, 0.1);
		assert.closeTo(sd, 1, 0.1);
		assert.isAtMost(Math.max(...all.map(Math.abs)), 3);
		// (He does not always go the same way: trips after one another.)
		let same = 0;
		for (let k = 1; k < 40; k++) {
			same += all[k]! * all[k - 1]! > 0 ? 1 : 0;
		}
		assert.isTrue(same > 8 && same < 32);
		// (And comes back that far over to it: .7 of as far as NBA men were, the
		// rest comes by itself in a game - see SIDE_BY. The ball just theirs,
		// hardly yet.)
		const over = (side: number, since: number, x = 50) =>
			decide(
				{ ...stood({ x, y: 25 }), vx: -12, vy: 0 },
				{
					man: { x: x + 10, y: 25, vx: -12, vy: 0 },
					on: false,
					ball: { x: x + 12, y: 25 },
					rim,
					threat: mid,
					since,
					side,
					mates: [],
					soon: {
						man: { x: x - 2, y: 25 },
						ball: { x, y: 25 },
						on: false,
						ms: 1000,
					},
				},
				d,
			).goal.to.y - 25;
		assert.isAbove(over(1, 3), 2);
		assert.isBelow(over(1, 3), 2.8);
		assert.closeTo(over(-1, 3), -over(1, 3), 0.2);
		assert.isBelow(over(1, 0), 1.9);
		assert.closeTo(over(0, 3), 0, 0.1);
		// (Not so far from the rim, he keeps closer to it.)
		assert.isBelow(over(1, 3, 24), over(1, 3) - 0.28);
		assert.isAbove(over(1, 3, 24), 1.5);
	});

	test("the ball on its way is where it has got to, not where he last saw it", () => {
		const t = d.react / 1000;
		const at = { x: 60, y: 20 };
		const seen = (v: number) =>
			ballOn(at, { x: at.x + (v * BALL_OVER) / 1000, y: at.y }, d);
		assert.closeTo(seen(15).ball!.x, at.x - 15 * t, 0.01);
		assert.closeTo(seen(15).ballV!.x, -15, 0.01);
		// (A pass up the floor is not run after as thrown.)
		assert.isAbove(seen(60).ball!.x, at.x - 30 * t);
		assert.deepEqual(ballOn(at, undefined, d), { ball: at });
	});

	test("his man still up the floor, he does not go out to meet him", () => {
		const man = { x: 5.25 + 38, y: 40, vx: 0, vy: 0 };
		const ball = { x: 5.25 + 34, y: 22 };
		const m = stood(guardSpot(man, rim, ball, false, mid, d, 0.5, 3));
		const { toV } = decide(
			m,
			{
				man,
				on: false,
				ball,
				ballV: { x: 16, y: 0 },
				rim,
				threat: mid,
				since: 3,
			},
			d,
		).goal;
		assert.isAtMost(toV!.x * (m.x - rim.x) + toV!.y * (m.y - rim.y), 1e-6);
	});

	test("getting back, clear of a teammate all the way to his place", () => {
		// (His man in at the arc by now, a teammate a step off his spot.)
		const m = { ...stood({ x: 26, y: 26 }), vx: -8, vy: 0 };
		const to = (gettingBack: boolean, mates: ReturnType<typeof stood>[]) =>
			decide(
				m,
				{
					man: { x: 28, y: 32, vx: -8, vy: 0 },
					on: false,
					ball: { x: 34, y: 20 },
					rim,
					threat: mid,
					since: 4,
					mates,
					gettingBack,
				},
				d,
			).goal.to;
		const mate = { ...stood({ x: 25, y: 24 }), vx: -8, vy: 0 };
		assert.isAbove(to(true, [mate]).y, to(true, []).y + 1);
		assert.deepEqual(to(false, [mate]), to(false, []));
	});

	test("in the half court his spot is as it was", () => {
		const m = stood({ x: 18, y: 25 });
		const at = (mates: ReturnType<typeof stood>[]) =>
			decide(
				m,
				{
					man: { x: 26, y: 20, vx: 0, vy: 0 },
					on: false,
					ball: { x: 26, y: 35 },
					rim,
					threat: mid,
					mates,
				},
				d,
			).goal.to;
		assert.deepEqual(at([stood({ x: 19, y: 25 })]), at([]));
	});
});
