import { assert, describe, test } from "vitest";
import { type Cover, project } from "./camera.ts";
import { SPOT_STANDS, standCamera } from "./cameraView.ts";
import { COURT_H, COURT_W } from "./geometry.ts";
import {
	goingOver,
	tvFoot,
	type TvOver,
	type TvPlay,
	tvShot,
} from "./tvCamera.ts";

// THE MAN ON A BROADCAST'S GAME CAMERA (see tvCamera.ts).
const ST = SPOT_STANDS.tv;
const BUG: Cover = { x0: 0.27, x1: 0.73, y0: 0.88 };
const PHONE_BUG: Cover = { x0: 0.14, x1: 0.86, y0: 0.87 };
// A laptop's picture, a phone's upright, a phone's on its side.
const PICTURES: [string, number, Cover | undefined][] = [
	["wide", 16 / 9, BUG],
	["phone", 4 / 3, PHONE_BUG],
	["phone on its side", 2.16, BUG],
	["no bug", 16 / 9, undefined],
];

const camOf = (play: TvPlay, aspect: number, bug?: Cover, lens = 1) => {
	const s = tvShot(play, ST, 1, lens, aspect, bug);
	return standCamera(
		ST,
		{ camX: s.x, camY: s.y, camZ: s.z!, camW: s.width },
		1,
		aspect * 100,
		100,
	);
};
// Where a point is on the picture, as shares of it.
const at = (
	cam: ReturnType<typeof camOf>,
	p: { x: number; y: number },
	z: number,
) => {
	const q = project(cam, { x: p.x, y: p.y, z });
	return { x: q.x / cam.viewW, y: q.y / cam.viewH };
};

// Five out, each with his man a step off him toward the rim, the ball at
// one of them (`left`: at the other end).
const setPlay = (who: number, left = false): TvPlay => {
	const five = [
		{ x: 62, y: 25 },
		{ x: 66, y: 5 },
		{ x: 66, y: 45 },
		{ x: 90, y: 3 },
		{ x: 90, y: 47 },
	];
	const flip = (p: { x: number; y: number }) =>
		left ? { x: COURT_W - p.x, y: p.y } : p;
	const men = [
		...five,
		...five.map((p) => ({
			x: p.x + (88.75 - p.x) * 0.2,
			y: p.y + (25 - p.y) * 0.2,
		})),
	].map(flip);
	const ball = men[who]!;
	return {
		men,
		ball,
		focus: ball,
		ahead: ball.x,
		attack: left ? 5.25 : COURT_W - 5.25,
	};
};

describe("the TV camera", () => {
	test("never leaves midcourt: it turns and tips after the play", () => {
		for (const left of [false, true]) {
			const cam = camOf(setPlay(0, left), 16 / 9, BUG);
			assert.closeTo(cam.pos.x, COURT_W / 2, 1e-6);
			assert.closeTo(cam.pos.y, COURT_H + ST.back, 1e-6);
			assert.strictEqual(cam.pos.z, ST.height);
			assert.isTrue(left ? cam.fwd.x < -0.1 : cam.fwd.x > 0.1);
		}
	});

	test("on a set: all ten, head to foot, the basket and the ball in the picture", () => {
		for (const [name, aspect, bug] of PICTURES) {
			for (let who = 0; who < 5; who++) {
				for (const left of [false, true]) {
					const play = setPlay(who, left);
					const cam = camOf(play, aspect, bug);
					const where = `${name}, ball ${who}${left ? " left" : ""}`;
					for (const m of play.men) {
						const feet = at(cam, m, 0);
						assert.isAtMost(feet.y, 1, `feet, ${where}`);
						assert.isAtLeast(at(cam, m, 6.8).y, 0, `head, ${where}`);
						assert.isAtLeast(feet.x, 0.01, where);
						assert.isAtMost(feet.x, 0.99, where);
					}
					const board = at(cam, { x: left ? 4 : COURT_W - 4, y: 25 }, 13);
					assert.isAtLeast(board.y, 0, `board, ${where}`);
					assert.isAtLeast(board.x, 0.04, `board, ${where}`);
					assert.isAtMost(board.x, 0.96, `board, ${where}`);
				}
			}
		}
	});

	test("as far in as a real broadcast's on a set, the men as big", () => {
		// (On film: the floor under the middle of the picture 40 to 55 ft
		// wide, 21 to 32% of its height a 6 and a half foot man.)
		const s = tvShot(setPlay(0), ST, 1, 1, 16 / 9, BUG);
		assert.isAtLeast(s.width, 39);
		assert.isAtMost(s.width, 55);
		const cam = camOf(setPlay(0), 16 / 9, BUG);
		const p = { x: 73, y: 25 };
		const tall = at(cam, p, 0).y - at(cam, p, 6.5).y;
		assert.isAtLeast(tall, 0.19);
		assert.isAtMost(tall, 0.32);
	});

	test("the floor in the lower half of the picture, as a real broadcast's", () => {
		// (On film: the far sideline 42 to 50% of the way down, the near one 93
		// to 97; the board's top a sixth of the way down or so.)
		for (const left of [false, true]) {
			const cam = camOf(setPlay(0, left), 16 / 9, BUG);
			const x = left ? 24 : 70;
			assert.closeTo(at(cam, { x, y: 0 }, 0).y, 0.42, 0.05);
			assert.closeTo(at(cam, { x, y: COURT_H }, 0).y, 0.94, 0.04);
			const board = at(cam, { x: left ? 4 : COURT_W - 4, y: 25 }, 13);
			assert.closeTo(board.y, 0.15, 0.07);
		}
	});

	test("the last free throw in, he eases out to the other end, never there at once", () => {
		const { men, ...play } = setPlay(3);
		const ball = { x: 88, y: 25 };
		const shown = (t: number, over: TvOver) =>
			tvShot(
				{ ...play, men, ball, focus: ball, ahead: 80, over },
				ST,
				1,
				1,
				16 / 9,
				BUG,
			);
		const line = { attack: COURT_W - 5.25, at: "line" as const };
		const back = { attack: 5.25, at: undefined };
		let over = goingOver(line, 0, undefined);
		const first = shown(0, over);
		let was = first;
		let most = 0;
		for (let t = 20; t <= 2000; t += 20) {
			over = goingOver(back, t, over);
			const now = shown(t, over);
			most = Math.max(most, Math.abs(now.x - was.x), now.width - was.width);
			was = now;
		}
		const all = shown(0, goingOver(back, 0, undefined));
		assert.closeTo(was.x, all.x, 1e-6);
		assert.closeTo(was.width, all.width, 1e-6);
		assert.isAbove(all.width, first.width * 1.3);
		// (Feet, in a fiftieth of a second.)
		assert.isBelow(most, 0.75);
		// A cut: there at once.
		assert.deepEqual(goingOver(back, 9000, goingOver(line, 0, undefined)), {
			t: 9000,
			of: [{ ...back, w: 1 }],
		});
	});

	test("he leaves his zoom alone while they are all in it, then goes all the way once", () => {
		const shot = (men: TvPlay["men"], was?: number) =>
			tvShot({ ...setPlay(0), men }, ST, 1, 1, 16 / 9, BUG, was).half;
		const { men } = setPlay(0);
		const set = shot(men);
		// Men a few feet in and out: no closer, no wider.
		for (const by of [-6, -3, 3, 4]) {
			assert.strictEqual(
				shot(
					men.map((m, i) => (i === 0 ? { ...m, x: m.x + by } : m)),
					set,
				),
				set,
				`${by} ft`,
			);
		}
		// One of them back at the other foul line: out to have him in it - and
		// there he stays, till it is far wider than he need be.
		const back = men.map((m, i) => (i === 0 ? { ...m, x: 40 } : m));
		const out = shot(back, set);
		assert.isAbove(out, set * 1.05);
		assert.strictEqual(shot(back, out), out);
		assert.strictEqual(shot(men, set * 1.5), set);
	});

	test("a phone's picture: the near sideline at the score bug, men no smaller", () => {
		const play = setPlay(0);
		const cam = camOf(play, 4 / 3, PHONE_BUG);
		for (const x of [60, 75, 90]) {
			assert.isAtMost(at(cam, { x, y: COURT_H }, 0).y, PHONE_BUG.y0 + 0.1);
		}
		const p = { x: 73, y: 25 };
		assert.isAtLeast(at(cam, p, 0).y - at(cam, p, 6.5).y, 0.17);
	});

	test("the ball never leaves the picture, wherever it goes and however far in", () => {
		for (const [name, aspect, bug] of PICTURES) {
			for (const lens of [0.5, 1, 1.8]) {
				for (let x = 1; x < COURT_W; x += 4) {
					for (const y of [2, 25, 48]) {
						for (const attack of [5.25, 88.75]) {
							const men = Array.from({ length: 10 }, (_, i) => ({
								x: 8 + i * 8.6,
								y: 4 + ((i * 17) % 42),
							}));
							const ball = { x, y };
							const cam = camOf(
								{ men, ball, focus: ball, ahead: x, attack },
								aspect,
								bug,
								lens,
							);
							const p = at(cam, ball, 0);
							const where = `${name} x${lens}, ball ${x},${y}`;
							assert.isAtLeast(p.x, 0.05, where);
							assert.isAtMost(p.x, 0.95, where);
							assert.isAtMost(p.y, 1, where);
							assert.isAtLeast(p.y, 0.1, where);
						}
					}
				}
			}
		}
	});

	test("up the floor in one pan: no jump as the ball comes over half court", () => {
		let last: number | undefined;
		for (let x = 10; x <= 84; x += 0.25) {
			const play = setPlay(0);
			const ball = { x, y: 25 };
			const s = tvShot(
				{ ...play, ball, focus: ball, ahead: Math.min(84, x + 12) },
				ST,
				1,
				1,
				16 / 9,
				BUG,
			);
			if (last !== undefined) {
				assert.isAtMost(Math.abs(s.x - last), 1, `ball at ${x}`);
			}
			last = s.x;
		}
	});

	test("how far out past the near sideline it ever sees: no less than it does", () => {
		for (const [name, aspect, bug] of PICTURES) {
			const foot = tvFoot(ST, 1, aspect, bug);
			let most = 0;
			for (let who = 0; who < 5; who++) {
				for (const left of [false, true]) {
					const cam = camOf(setPlay(who, left), aspect, bug);
					for (const x of [0, cam.viewW]) {
						const u = (x - cam.cx) / cam.f;
						const v = (cam.viewH - cam.cy) / cam.f;
						const way = (k: "y" | "z") =>
							cam.fwd[k] + cam.right[k] * u - cam.up[k] * v;
						const y = cam.pos.y - (cam.pos.z * way("y")) / way("z");
						most = Math.max(most, y - COURT_H);
					}
				}
			}
			assert.isAtLeast(foot, most, name);
			assert.isAtMost(foot, most + 8, name);
		}
	});

	test("the game run through: all but still, the ball in it from rim to rim, no more under it than ever", () => {
		for (const [name, aspect, bug] of PICTURES) {
			const foot = tvFoot(ST, 1, aspect, bug);
			let lo = Infinity;
			let hi = -Infinity;
			for (let x = 5; x <= 89; x += 4) {
				const ball = { x, y: 25 };
				const play = {
					men: [],
					ball,
					focus: ball,
					ahead: x,
					attack: 88.75,
					through: {},
				};
				const s = tvShot(play, ST, 1, 1, aspect, bug);
				lo = Math.min(lo, s.x);
				hi = Math.max(hi, s.x);
				const cam = camOf(play, aspect, bug);
				const p = at(cam, ball, 0);
				assert.isAtLeast(p.x, 0.01, `${name} ${x}`);
				assert.isAtMost(p.x, 0.99, `${name} ${x}`);
				for (const edge of [0, cam.viewW]) {
					const u = (edge - cam.cx) / cam.f;
					const v = (cam.viewH - cam.cy) / cam.f;
					const way = (k: "y" | "z") =>
						cam.fwd[k] + cam.right[k] * u - cam.up[k] * v;
					const y = cam.pos.y - (cam.pos.z * way("y")) / way("z");
					assert.isAtMost(y - COURT_H, foot, `${name} ${x}`);
				}
			}
			assert.isBelow(hi - lo, 45, name);
		}
	});

	test("in close at the line and on the tip", () => {
		const line = setPlay(0);
		const ball = { x: COURT_W - 19, y: 25 };
		const shot = (at: TvPlay["at"]) =>
			tvShot({ ...line, ball, focus: ball, ahead: ball.x, at }, ST, 1, 1, 1.78)
				.width;
		assert.isBelow(shot("line"), shot(undefined));
	});
});
