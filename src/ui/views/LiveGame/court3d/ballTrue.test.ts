import { assert, beforeAll, describe, test } from "vitest";
import { ballDrawn, type BallDrawn } from "./ballTrue.ts";
import { crewAt } from "./crew.ts";
import { crewFor } from "./crewWho.ts";
import type { CourtTimeline } from "./director.ts";
import {
	bounceTimes,
	armsDrawn,
	ballIndexAt,
	bodyPoint,
	cameraCuts,
	GRAVITY,
	type PlayerState,
	poseOf,
	shownAt,
	whereIs,
} from "./evaluate.ts";
import {
	BALL_R,
	COURT_H,
	COURT_W,
	endX,
	RIM_Z,
	type Pt3,
	withEndsAt,
} from "./geometry.ts";
import { ballInPlay, intoRim, playShot, upTheNet } from "./physics.ts";
import { fastAtIn } from "./pictureSpeed.ts";
import { type Body, bodyOf } from "./poses.ts";
import { momentAt } from "./scene.ts";
import { compileStepped, gidOf } from "./testGame.ts";

// NOTHING MOVES THE BALL BUT WHAT TOUCHES IT (see ballTrue.ts): out of everybody's
// hands it goes straight over the floor and falls, till the floor, the iron, the
// glass, the net or a man is there to turn it; and it goes into hands and out of
// them as it was going, never put there.
const body = bodyOf();
const HZ = 120;
const H = 1000 / HZ;
const s = H / 1000;

const toLine = (p: Pt3, a: Pt3, b: Pt3): number => {
	const d = { x: b.x - a.x, y: b.y - a.y, z: b.z - a.z };
	const l = d.x ** 2 + d.y ** 2 + d.z ** 2 || 1e-9;
	const u = Math.max(
		0,
		Math.min(
			1,
			((p.x - a.x) * d.x + (p.y - a.y) * d.y + (p.z - a.z) * d.z) / l,
		),
	);
	return Math.hypot(
		p.x - a.x - d.x * u,
		p.y - a.y - d.y * u,
		p.z - a.z - d.z * u,
	);
};

// Anything that stands there with the ball on it: floor, iron, glass, net.
const onSomething = (p: Pt3): boolean => {
	if (p.z < BALL_R + 0.25) {
		return true;
	}
	const rim = { x: endX(p.x < COURT_W / 2 ? 0 : 1), y: COURT_H / 2 };
	const out = Math.hypot(p.x - rim.x, p.y - rim.y);
	const back = Math.abs(p.x - rim.x);
	return (
		(out < 1.4 && p.z > 7.7 && p.z < 10.7) ||
		(back > 0.6 && back < 2.4 && Math.abs(p.y - rim.y) < 3.6 && p.z > 8.7)
	);
};
// How far its middle is from the nearest of a man's hands, and from the rest of him
// (his skin: arms, legs, trunk and head as thick as these) - the officials too, who
// have it with play stopped.
const ARM = 0.12;
const THIGH = 0.27;
const SHIN = 0.2;
const FOOT = 0.15;
const TRUNK = 0.45;
const HEAD = 0.4;
const refs = crewFor(gidOf("a"), undefined, undefined).filter(
	(m) => m.role === "ref",
);
const fromMen = (tl: CourtTimeline, t: number, p: Pt3, officials = refs) => {
	let hand = Infinity;
	let man = Infinity;
	const roster = [...tl.tracks.keys()]
		.filter((pid) => {
			const at = whereIs(tl, pid, t);
			return Math.hypot(at.x - p.x, at.y - p.y) < 6 && shownAt(tl, pid, t);
		})
		.map((pid) => ({ pid }));
	const men: [PlayerState, Body][] = [
		...withEndsAt(tl, t, () => momentAt(tl, t, roster, () => body)).players.map(
			(st): [PlayerState, Body] => [st, body],
		),
		...crewAt(tl, t, officials).states.map((st, i): [PlayerState, Body] => [
			st,
			bodyOf(officials[i]!.hgt, officials[i]!.weight),
		]),
	];
	for (const [st, bd] of men) {
		const sk = armsDrawn(st, bd, poseOf(st));
		const on = (q: { f: number; s: number; u: number }) => bodyPoint(st, q);
		for (const { root, mid, end, tip = end } of [sk.armR, sk.armL]) {
			hand = Math.min(hand, toLine(p, on(end), on(tip)));
			man = Math.min(
				man,
				toLine(p, on(mid), on(end)) - ARM,
				toLine(p, on(root), on(mid)) - ARM,
			);
		}
		for (const { root, mid, end, tip = end } of [sk.legR, sk.legL]) {
			man = Math.min(
				man,
				toLine(p, on(root), on(mid)) - THIGH,
				toLine(p, on(mid), on(end)) - SHIN,
				toLine(p, on(end), on(tip)) - FOOT,
			);
		}
		man = Math.min(
			man,
			toLine(p, on(sk.pelvis), on(sk.chest)) - TRUNK,
			toLine(p, on(sk.head), on(sk.head)) - HEAD,
		);
	}
	return { hand, man };
};

// What turned it, looked at 120 times a second: how much of its way it changed all
// at once (ft/s), falling aside.
type Turn = { t: number; dv: number; held: boolean; p: Pt3 };
const turnsOf = (
	tl: CourtTimeline,
	ballAt: (t: number) => BallDrawn | Pt3,
	from: number,
	to: number,
) => {
	const cuts = cameraCuts(tl);
	const turns: Turn[] = [];
	let looks = 0;
	let was: Pt3 | undefined;
	let now: Pt3 | undefined;
	for (let t = from; t < to; t += H) {
		if (
			fastAtIn(tl.fast, t) > 1.05 ||
			cuts.some((c) => c > t - 2 * H - 1 && c <= t + 1)
		) {
			was = now = undefined;
			continue;
		}
		const { x, y, z } = ballAt(t);
		const next = { x, y, z };
		if (was && now) {
			looks += 1;
			const dv = Math.hypot(
				(next.x - 2 * now.x + was.x) / s,
				(next.y - 2 * now.y + was.y) / s,
				(next.z - 2 * now.z + was.z) / s + GRAVITY * s,
			);
			if (dv > 0.5) {
				const held = tl.ball[ballIndexAt(tl, t - H)]?.kind === "hold";
				turns.push({ t: t - H, dv, held, p: now });
			}
		}
		was = now;
		now = next;
	}
	return { turns, looks };
};

describe("the ball goes as a ball goes", () => {
	let tl: CourtTimeline;
	// (Every time nobody has it: a pass, a shot, a miss, a loose ball.)
	let free: { t0: number; t1: number }[];
	beforeAll(() => {
		({ tl } = compileStepped("a"));
		free = tl.ball
			.map(({ kind, t0 }, i) => ({ kind, t0, t1: tl.ball[i + 1]?.t0 ?? t0 }))
			.filter(
				({ kind, t0, t1 }) =>
					(kind === "fly" || kind === "path") &&
					t1 - t0 > 150 &&
					t1 - t0 < 4000,
			);
	}, 240_000);

	test("out of everybody's hands it only falls, till something is there to turn it", () => {
		assert.isAbove(free.length, 100);
		let looks = 0;
		const bad: string[] = [];
		for (const { t0, t1 } of free.slice(0, 160)) {
			const way = turnsOf(tl, (t) => ballDrawn(tl, t, () => body), t0, t1);
			looks += way.looks;
			for (const { t, dv, held, p } of way.turns) {
				if (held || onSomething(p)) {
					continue;
				}
				const { hand, man } = fromMen(tl, t, p);
				if (hand > BALL_R + 0.45 && man > BALL_R + 0.3) {
					bad.push(`${dv.toFixed(1)} ft/s at ${(t / 1000).toFixed(2)} s`);
				}
			}
		}
		assert.isAbove(looks, 5000);
		// (One dead ball a referee takes in with his hands not quite on it is 10 to
		// 17 looks at 1 to 3 ft/s: a game in two has one.)
		assert.isAtMost(bad.length / looks, 0.0035, bad.slice(0, 12).join(", "));
	});

	test("into hands and out of them as it goes, never put there", () => {
		const roster = [...tl.tracks.keys()]
			.filter((pid) => pid >= 0)
			.map((pid) => ({ pid }));
		const from = tl.ball.find((b) => b.kind === "fly" && b.t0 > 60_000)!.t0;
		const { turns, looks } = turnsOf(
			tl,
			(t) => withEndsAt(tl, t, () => momentAt(tl, t, roster, () => body)).ball,
			from,
			from + 25_000,
		);
		const hard = turns.filter(({ dv, p }) => dv > 8 && !onSomething(p));
		assert.isAbove(looks, 1500);
		assert.isAtMost(
			hard.length,
			8,
			hard
				.map(({ t, dv }) => `${dv.toFixed(0)} at ${(t / 1000).toFixed(2)}`)
				.join(", "),
		);
	});

	// (A straight arm goes round with it: only stopped, the ball went on ahead of it.)
	// (Up over his head off a rebound till his dribble began, it was on the floor a
	// tenth of a second later: 90 ft/s.)
	test("put down on the floor out of his hands no harder than a man bounces it", () => {
		const bad: string[] = [];
		let n = 0;
		for (const [i, s1] of tl.ball.entries()) {
			const was = tl.ball[i - 1];
			if (
				s1.kind !== "hold" ||
				s1.style === "hold" ||
				was?.kind !== "hold" ||
				was.style !== "hold" ||
				was.pid !== s1.pid ||
				fastAtIn(tl.fast, s1.t0) > 1.05
			) {
				continue;
			}
			const { floor } = bounceTimes(tl, i, s1.t0 + 1)!;
			n += 1;
			for (
				let t = Math.max(was.t0 + 60, floor - 300);
				t < floor - 10;
				t += 10
			) {
				const a = ballDrawn(tl, t, () => body);
				const b = ballDrawn(tl, t + 10, () => body);
				const v = (a.z - b.z) / 0.01;
				if (v > 32) {
					bad.push(`${v.toFixed(0)} ft/s at ${(t / 1000).toFixed(2)} s`);
					break;
				}
			}
		}
		assert.isAbove(n, 10);
		assert.deepStrictEqual(bad, []);
	}, 240_000);

	test("round the iron or over it, never up through the net, never up in the lights", () => {
		const bad: string[] = [];
		let near = 0;
		for (const { t0, t1 } of free) {
			let was: Pt3 | undefined;
			for (let t = t0 + 1; t < t1; t += 10) {
				const p = ballDrawn(tl, t, () => body);
				if (Math.abs(p.z - RIM_Z) < 2 && intoRim(p) > -1) {
					near += 1;
				}
				const up =
					was !== undefined &&
					upTheNet(was, 1) &&
					upTheNet(p, 1) &&
					p.z > was.z + 0.02 &&
					p.z > RIM_Z - 0.3 &&
					was.z < RIM_Z;
				if (intoRim(p) > 0.1 || up || p.z > 20) {
					bad.push(`${(t / 1000).toFixed(2)} s: ${p.z.toFixed(1)} up`);
				}
				was = p;
			}
		}
		assert.isAbove(near, 1000);
		assert.deepEqual(bad, []);
	});

	test("a miss on a foul comes off the iron as any other does", () => {
		let fouled = 0;
		let played = 0;
		for (const f of tl.fx) {
			if (f.kind !== "whistle" || f.call !== "shootingFoul") {
				continue;
			}
			const k = tl.ball.findLastIndex(
				(b) => b.kind === "fly" && "pid" in b.from && b.t0 <= f.t,
			);
			const shot = tl.ball[k];
			const next = tl.ball[k + 1];
			if (shot?.kind !== "fly" || "pid" in shot.to || f.t - shot.t0 > 500) {
				continue;
			}
			fouled += 1;
			played += next?.kind === "path" ? 1 : 0;
		}
		assert.isAbove(fouled, 3);
		assert.isAbove(played / fouled, 0.8);
	});

	test("in the hand of whoever throws it down, all the way to the ring", () => {
		const off: string[] = [];
		let looks = 0;
		for (const { pid, acts } of tl.tracks.values()) {
			for (const { rim, t0, t1 } of acts) {
				// (His to throw down: not one still on its way to him, as the game has it.)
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
				if (!down) {
					continue;
				}
				for (let ms = -100; ms < 34; ms += 1000 / 60) {
					const t = down.t0 + ms;
					const { players, ball } = withEndsAt(tl, t, () =>
						momentAt(tl, t, [{ pid }], () => body),
					);
					const st = players[0]!;
					const sk = armsDrawn(st, body, poseOf(st));
					const far = Math.min(
						...[sk.armR, sk.armL].map(({ end, tip = end }) =>
							toLine(ball, bodyPoint(st, end), bodyPoint(st, tip)),
						),
					);
					looks += 1;
					if (far > BALL_R + 0.25) {
						off.push(`${far.toFixed(2)} at ${ms.toFixed(0)} of ${pid}`);
					}
				}
			}
		}
		// (Two dunks of his own at least.)
		assert.isAbove(looks, 15);
		assert.deepEqual(off, []);
	});

	test("round whoever stands in its way, not through him", () => {
		let looks = 0;
		let within = 0;
		for (const { t0, t1 } of free.slice(0, 60)) {
			for (let t = t0 + 60; t < t1 - 60; t += 50) {
				const p = ballDrawn(tl, t, () => body);
				looks += 1;
				if (fromMen(tl, t, p, []).man < BALL_R - 0.15) {
					within += 1;
				}
			}
		}
		assert.isAbove(looks, 400);
		assert.isAtMost(within / looks, 0.004);
	});
});

// (A clip out of a game comes in on somebody having it, an official since for ever
// before that: two ends of a piece of the ball's at one time, no number apart.)
test("in an official's hands till a clip's first man has it", () => {
	const { tl } = compileStepped("a", 8);
	const k = tl.ball.findIndex((b, i) => i > 5 && b.kind === "hold");
	const clip: CourtTimeline = {
		...tl,
		ball: [
			{ kind: "rest", t0: -Infinity, at: { x: 47, y: 25, z: 4 } },
			...tl.ball.slice(k),
		],
	};
	const till = tl.ball[k]!.t0;
	for (let t = till - 1000; t < till + 300; t += 20) {
		const p = ballDrawn(clip, t, () => body);
		assert.isTrue(Number.isFinite(p.x + p.y + p.z), `at ${t - till}`);
	}
});

// (A pass on its way a moment after his last bounce: the ball has no time to come
// up to his hands for it, and was still down by the floor.)
test("thrown straight off his dribble, it goes from where it is", () => {
	let thrown = 0;
	let jumped = 0;
	const { tl } = compileStepped("straight off", 60);
	for (const [i, s] of tl.ball.entries()) {
		const had = tl.ball[i - 1];
		const was = tl.ball[i - 2];
		if (
			s.kind !== "fly" ||
			!("pid" in s.from) ||
			had?.kind !== "hold" ||
			had.style !== "hold" ||
			had.pid !== s.from.pid ||
			was?.kind !== "hold" ||
			was.style === "hold" ||
			s.t0 - had.t0 < 90
		) {
			continue;
		}
		// (Taken up as it is down at the floor, and gone.)
		const { floor } = bounceTimes(tl, i - 2, had.t0 - 0.6)!;
		if (floor < was.t0 + 300 || floor > had.t0) {
			continue;
		}
		thrown += 1;
		s.t1 -= s.t0 - floor - 60;
		s.t0 = floor + 60;
		had.t0 = floor - 20;
		const a = ballDrawn(tl, s.t0 - 8, () => body);
		const b = ballDrawn(tl, s.t0 + 8, () => body);
		jumped += Math.hypot(b.x - a.x, b.y - a.y, b.z - a.z) > 1.2 ? 1 : 0;
	}
	assert.isAbove(thrown, 40);
	assert.isBelow(jumped / thrown, 0.08);
}, 120_000);

// (A free throw missed with another to come: the official under the basket has it after
// a bounce, right below the rim it came off. Straight to him from there is through it.)
test("off the rim to somebody under it, round the iron and not through it", () => {
	const { tl } = compileStepped("a", 8);
	let missed = 0;
	for (let n = 0; n < 40; n++) {
		const play = playShot(
			0,
			{ x: endX(0) + 3, y: 25.3, z: RIM_Z + 2.4 },
			{ x: -10 - (n % 8) * 0.9, y: -3.4 + Math.floor(n / 8), z: -8 },
		);
		if (play.made || !play.touches.some((h) => h.rim)) {
			continue;
		}
		missed += 1;
		const path = ballInPlay(play, 1000);
		const { p, v } = play.end;
		const down =
			(v.z + Math.sqrt(v.z * v.z + 2 * GRAVITY * (p.z - BALL_R))) / GRAVITY;
		const floor = { x: p.x + v.x * down, y: p.y + v.y * down, z: BALL_R };
		const land = path.t1 + down * 1000;
		const his = { x: endX(0) + 0.8, y: 25.4, z: 3.6 };
		const off: CourtTimeline = {
			...tl,
			ball: [
				path,
				{ kind: "fly", t0: path.t1, t1: land, from: p, to: floor },
				{ kind: "fly", t0: land, t1: land + 588, from: floor, to: his },
				{ kind: "rest", t0: land + 588, at: his },
			] as CourtTimeline["ball"],
		};
		for (let t = path.t0; t < land; t += 10) {
			const into = intoRim(ballDrawn(off, t, () => body));
			assert.isBelow(into, 0.08, `shot ${n} at ${Math.round(t - path.t0)}`);
		}
	}
	assert.isAbove(missed, 15);
});
