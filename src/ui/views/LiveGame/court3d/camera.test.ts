import { assert, describe, test } from "vitest";
import {
	CAM_HOLD,
	cameraSized,
	courtFit,
	depthOf,
	dodgeFor,
	makeCamera,
	MAIN_RIG,
	operate,
	project,
	topDepth,
	type Operator,
} from "./camera.ts";
import { benchX, COURT_H, COURT_W, HUDDLE_Y, type Side } from "./geometry.ts";
import { evalBall, shownAt } from "./evaluate.ts";
import { bodyOf } from "./poses.ts";
import {
	aimFor,
	arenaAim,
	arenaKindAt,
	boardAt,
	floorBoardAt,
	momentAt,
} from "./scene.ts";
import { compileStepped } from "./testGame.ts";

// The games staged for these tests, staged once.
const games = new Map<string, ReturnType<typeof compileStepped>>();
const game = (seed: string) => {
	let g = games.get(seed);
	if (!g) {
		g = compileStepped(seed, 150);
		games.set(seed, g);
	}
	return g;
};

describe("3D camera", () => {
	test("the top of what is stood up is as far off as a man's head there is", () => {
		const shot = { x: 47, y: 0, z: 3, width: 20 };
		const foot = { x: 44, y: -10.75, z: 1.6 };
		const head = { ...foot, z: 6.2 };
		const topOf = (at: { x: number; y: number; z: number }) => {
			const cam = makeCamera(shot, 1000, 560, {
				...MAIN_RIG,
				upright: false,
				at,
			});
			const a = project(cam, foot);
			const b = project(cam, head);
			return {
				said: topDepth(cam, a.depth, b.y, a.y - b.y),
				real: depthOf(cam, head),
				foot: a.depth,
			};
		};
		// (Up in the stands: nearer than his feet.)
		const high = topOf({ x: 44, y: 60, z: 30 });
		assert.closeTo(high.said, high.real, 0.05);
		assert.isBelow(high.said, high.foot - 1);
		const low = topOf({ x: 44, y: 20, z: 0.5 });
		assert.closeTo(low.said, low.real, 0.05);
		assert.isAtLeast(low.said, low.foot - 0.05);
		// (Straight over him: no nearer than he is tall.)
		const over = topOf({ x: 44, y: -10.7, z: 40 });
		assert.isAtLeast(over.said, 40 - 1.6 - 6);
		assert.isAtMost(over.said, over.foot);
		// (Upright, all of him is where his feet are.)
		const main = makeCamera(shot, 1000, 560);
		assert.strictEqual(topDepth(main, 60, 100, 80), 60);
	});
	// However tight the play wants it, both sidelines stay in the picture:
	// the near one above the bottom edge, the far one's players below the top.
	test("the whole floor stays in the picture, sideline to sideline", () => {
		for (const [w, h] of [
			[1280, 720],
			[640, 480],
			[1920, 1080],
		] as const) {
			const fit = courtFit(w / h);
			for (const width of [fit.min, fit.min + 6, fit.min + 20]) {
				for (const x of [20, COURT_W / 2, COURT_W - 20]) {
					const cam = makeCamera({ x, width, y: fit.y(width) }, w, h, MAIN_RIG);
					for (const across of [x - width / 3, x, x + width / 3]) {
						const near = project(cam, { x: across, y: COURT_H, z: 0 });
						const far = project(cam, { x: across, y: 0, z: 7 });
						assert.isBelow(near.y, h, `${w}x${h} ${width}`);
						assert.isAbove(far.y, 0, `${w}x${h} ${width}`);
					}
				}
			}
			// And not zoomed out further than it has to be.
			const tight = makeCamera(
				{ x: COURT_W / 2, width: fit.min, y: fit.y(fit.min) },
				w,
				h,
				MAIN_RIG,
			);
			const near = project(tight, { x: COURT_W / 2, y: COURT_H, z: 0 });
			assert.isAbove(near.y, h * 0.9);
		}
	});

	// At the final buzzer the ball is thrown up and left lying under a
	// basket; the players go to center court to shake hands. The camera goes
	// with them - not parked on the ball, the handshakes at the edge of the
	// picture. (Till the last look round the building, which is from its own
	// camera, the players walking off.)
	test("after the final buzzer, the players - not the ball left lying", () => {
		const body = bodyOf();
		const [w, h] = [1280, 720];
		const fit = courtFit(w / h);
		const OFF_IN = 12_000;
		for (const seed of ["a", "b"]) {
			const { tl, players } = game(seed);
			const over = tl.beats.find((b) => b.type === "gameOver")!;
			const last = tl.shots.at(-1)!.t0;
			for (let t = over.actionStart + 4000; t < last; t += 1000) {
				// (Not while the picture is in close on the interview.)
				if (tl.closeUps?.some((c) => t >= c.t0 && t < c.t1)) {
					continue;
				}
				const m = momentAt(tl, t, players, () => body);
				const aim = aimFor(m, false, tl, fit);
				const cam = makeCamera(aim, w, h, MAIN_RIG);
				let sum = 0;
				let n = 0;
				for (const st of m.players) {
					// (Off to the locker room, his greetings done, or about there:
					// the picture is on those still out there.)
					if (st.y < 0 || st.x < 0 || st.x > COURT_W) {
						continue;
					}
					const p = project(cam, { x: st.x, y: st.y, z: 0 });
					// (Nor only just up off his bench, at the far end of it.)
					if (st.y > 3 && shownAt(tl, st.pid, t + OFF_IN)) {
						assert.isAbove(p.x, w * 0.04, `${seed} @${Math.round(t)}`);
						assert.isBelow(p.x, w * 0.96, `${seed} @${Math.round(t)}`);
					}
					sum += p.x;
					n += 1;
				}
				if (n === 0) {
					continue;
				}
				assert.isBelow(
					Math.abs(sum / n - w / 2),
					w * 0.15,
					`${seed} @${Math.round(t)}`,
				);
			}
		}
	}, 60_000);

	// The hands all shaken, the last look is round the building - the whole
	// of it from up high, the board over center court in it - and the
	// picture ends on that, not on the two lines stood still at center
	// court.
	test("the game over, the last look is round the building", () => {
		const [w, h] = [1280, 720];
		for (const seed of ["a", "b"]) {
			const { tl } = game(seed);
			const over = tl.beats.find((b) => b.type === "gameOver")!;
			const last = tl.shots.at(-1)!;
			const at = `${seed} ${Math.round(last.t0)}`;
			assert.isAbove(last.t0, over.actionStart + 4000, at);
			assert.isAtLeast(tl.end - last.t0, 3000, at);
			for (const t of [last.t0 + 1, (last.t0 + tl.end) / 2, tl.end]) {
				const view = arenaAim(tl, t, false)!;
				assert.isDefined(view, `${at} @${Math.round(t)}`);
				const cam = makeCamera(view.shot, w, h, view.rig);
				// The board, and both baskets.
				const board = project(cam, { x: COURT_W / 2, y: 36, z: 34 });
				assert.isAbove(board.y, h * 0.1, at);
				for (const x of [5.25, COURT_W - 5.25]) {
					const rim = project(cam, { x, y: COURT_H / 2, z: 10 });
					assert.isAbove(rim.x, 0, at);
					assert.isBelow(rim.x, w, at);
				}
			}
			// (Cut to from the game's own picture on the handshakes.)
			assert.isUndefined(arenaAim(tl, last.t0 - 1, false), at);
		}
	}, 60_000);

	// A free throw is shot from in close - the shooter at the line, the men
	// along the lane and the rim filling the picture, all of them in it -
	// not from as far out as the whole floor takes. Zooming in on it, the
	// aim goes on smoothly from the whole floor's.
	test("a free throw: in close on the shooter, the lane and the rim", () => {
		const body = bodyOf();
		for (const [w, h] of [
			[1280, 720],
			[800, 600],
		] as const) {
			const fit = courtFit(w / h);
			assert.isBelow(
				Math.abs(fit.y(fit.min - 0.3) - fit.y(fit.min)),
				0.3,
				`${w}x${h}`,
			);
			let shots = 0;
			for (const seed of ["a", "b"]) {
				const { tl, players, events } = game(seed);
				for (const b of tl.beats) {
					if (b.type !== "ft" && b.type !== "missFt") {
						continue;
					}
					const shooter = (events[b.i] as { pid?: number }).pid;
					// Set at the line, just before he lets it go.
					const t = b.actionStart - 1500;
					const m = momentAt(tl, t, players, () => body);
					const aim = aimFor(m, false, tl, fit);
					assert.isBelow(aim.width, fit.min * 0.8);
					const cam = makeCamera(aim, w, h, MAIN_RIG);
					const at = `${seed} ${w}x${h} @${Math.round(t)}`;
					const rimX = m.ball.x < COURT_W / 2 ? 5.25 : COURT_W - 5.25;
					const inside = (p: { x: number; y: number }, what: string) => {
						assert.isAbove(p.x, 0, `${what} ${at}`);
						assert.isBelow(p.x, w, `${what} ${at}`);
						assert.isAbove(p.y, 0, `${what} ${at}`);
						assert.isBelow(p.y, h, `${what} ${at}`);
					};
					inside(project(cam, { x: rimX, y: 25, z: 10.4 }), "the rim");
					for (const st of m.players) {
						const lane =
							st.pid === shooter ||
							(Math.abs(st.x - rimX) < 15 && Math.abs(st.y - 25) < 9);
						if (lane) {
							inside(project(cam, { ...st, z: 0 }), `${st.pid}'s feet`);
							inside(project(cam, { ...st, z: 7 }), `${st.pid}'s head`);
						}
					}
					shots += 1;
				}
			}
			assert.isAbove(shots, 6);
		}
	}, 60_000);

	// On a break, the camera shows where the play is going: the floor ahead
	// of the ball and the rim it is going to - it looks a way on from the
	// ball, not back toward the players trailing the play.
	test("pushed up the floor, the picture leads the ball", () => {
		const body = bodyOf();
		const fit = courtFit(16 / 9);
		let pushes = 0;
		let ahead = 0;
		let lead = 0;
		for (const seed of ["a", "b"]) {
			const { tl, players } = game(seed);
			const fast = (t: number) => tl.fast.some(([a, b]) => t >= a && t < b);
			for (let t = 5000; t < tl.end - 1000; t += 250) {
				if (fast(t) || fast(t + 800)) {
					continue;
				}
				const m = momentAt(tl, t, players, () => body);
				if (m.ball.holder === undefined) {
					continue;
				}
				const later = evalBall(tl, t + 800, () => body);
				const d = later.x - m.ball.x;
				// Up the floor at 15 ft a second or more, away from either end.
				if (Math.abs(d) < 12 || m.ball.x < 30 || m.ball.x > COURT_W - 30) {
					continue;
				}
				const aim = aimFor(m, false, tl, fit);
				pushes += 1;
				lead += (aim.x - m.ball.x) * Math.sign(d);
				if ((aim.x - m.ball.x) * Math.sign(d) > 1) {
					ahead += 1;
				}
			}
		}
		assert.isAtLeast(pushes, 20);
		const msg = `${ahead} of ${pushes}, ${(lead / pushes).toFixed(1)} ft`;
		assert.isAbove(ahead / pushes, 0.9, msg);
		assert.isAbove(lead / pushes, 6, msg);
	}, 120_000);
});

describe("3D camera operator", () => {
	// The look round the building goes slowly through it (see arenaTakes.ts):
	// that is seen - not the camera parked where it cut in, the aim moving on
	// without it.
	test("the look round the building moves with it", () => {
		const { tl } = game("a");
		const shot = tl.shots.find(
			(s) => arenaKindAt(tl, (s.t0 + s.t1) / 2) === "building",
		)!;
		const op: Operator = {
			camX: 0,
			camW: 0,
			camY: 0,
			camZ: 0,
			camVX: 0,
			camVW: 0,
			camVY: 0,
			camVZ: 0,
		};
		let lag = 0;
		for (let t = shot.t0; t < shot.t1; t += 1000 / 60) {
			const view = arenaAim(tl, t, false)!;
			operate(op, view.shot, undefined, 1 / 60, t === shot.t0);
			lag = Math.max(lag, Math.abs(op.camX - view.shot.x));
		}
		const from = arenaAim(tl, shot.t0, false)!.rig.at!;
		const to = arenaAim(tl, shot.t1 - 1, false)!.rig.at!;
		assert.isAbove(Math.hypot(to.x - from.x, to.y - from.y, to.z - from.z), 3);
		assert.isBelow(lag, 2);
	});

	// Following the play, never tighter than the whole floor - but for a
	// shot that asks to be (a free throw) - however fast it zooms in;
	// never past the stands at either end; aimed across the floor as the
	// whole floor needs.
	test("following the play, the whole floor in the picture", () => {
		const fit = courtFit(16 / 9);
		const op: Operator = {
			camX: 47,
			camW: 120,
			camY: 0,
			camZ: 0,
			camVX: 0,
			camVW: -400,
			camVY: 0,
			camVZ: 0,
		};
		for (const [x, width] of [
			[-40, 60],
			[47, 30],
			[140, 80],
		] as const) {
			for (let i = 0; i < 240; i++) {
				operate(op, { x, width, y: 99 }, fit, 1 / 60, false);
				assert.isAtLeast(op.camW, Math.min(fit.min, width) - 1e-9);
				assert.isAtLeast(op.camX, op.camW / 2 - 12 - 1e-9);
				assert.isAtMost(op.camX, COURT_W + 12 - op.camW / 2 + 1e-9);
				assert.closeTo(op.camY, fit.y(op.camW), 1e-9);
			}
			assert.closeTo(op.camW, Math.max(width, Math.min(fit.min, width)), 0.5);
		}
	});
});

// THE SAME AT ANY FRAME RATE (see followOn): a phone drawing 30 frames a
// second, a computer 60 and a 120 Hz screen follow the same play the same
// way: within a third of an inch of each other, where they were two inches
// apart and more.
test("the camera follows the play the same at any frame rate", () => {
	const body = bodyOf();
	const fit = courtFit(16 / 9);
	const { tl, players } = game("a");
	const t0 = tl.beats.find((b) => b.type === "jumpBall")?.actionStart ?? 0;
	const aims = new Map<number, ReturnType<typeof aimFor>>();
	// (Where the play has it look, every 120th of a second.)
	const aimAt = (k: number) => {
		let a = aims.get(k);
		if (!a) {
			a = aimFor(
				momentAt(tl, t0 + (k * 1000) / 120, players, () => body),
				false,
				tl,
				fit,
			);
			aims.set(k, a);
		}
		return a;
	};
	const along = (fps: number) => {
		const op: Operator = {
			camX: 47,
			camW: 60,
			camY: 25,
			camZ: 2,
			camVX: 0,
			camVW: 0,
			camVY: 0,
			camVZ: 0,
		};
		const every = 120 / fps;
		const out: number[] = [];
		for (let k = 0; k <= 120 * 40; k += every) {
			operate(op, aimAt(k), fit, 1 / fps, k === 0, op.camW * CAM_HOLD);
			out[k] = op.camX;
		}
		return out;
	};
	const at120 = along(120);
	let moved = 0;
	for (const fps of [30, 60]) {
		const x = along(fps);
		let worst = 0;
		x.forEach((v, k) => {
			worst = Math.max(worst, Math.abs(v - at120[k]!));
			moved = Math.max(moved, Math.abs(v - 47));
		});
		assert.isBelow(worst, 0.05, `${fps} fps`);
	}
	assert.isAbove(moved, 10);
}, 60_000);

describe("3D graphics over the picture", () => {
	// The score bug along the foot of the picture: the man with the ball
	// gone down behind it, the camera pans till he is out from behind it -
	// and leaves him be up the floor.
	test("the man with the ball kept out from behind the score bug", () => {
		const [w, h] = [1280, 720];
		const fit = courtFit(w / h);
		const block = { x0: 0.26, x1: 0.74, y0: 0.88 };
		const camAt = (x: number) =>
			makeCamera({ x, width: fit.min, y: fit.y(fit.min) }, w, h, MAIN_RIG);
		const behind = (x: number, at: { x: number; y: number }) => {
			const p = project(camAt(x), { ...at, z: 3 });
			return p.y / h > block.y0 && p.x / w > block.x0 && p.x / w < block.x1;
		};
		let moved = 0;
		for (const camX of [40, 47, 54]) {
			for (const at of [
				{ x: camX - 4, y: 49 },
				{ x: camX, y: 50.5 },
				{ x: camX + 5, y: 49.5 },
			]) {
				const [d] = dodgeFor(camAt(camX), at, block, 0);
				if (!behind(camX, at)) {
					continue;
				}
				moved += 1;
				assert.isFalse(behind(camX + d, at), `${camX} ${at.x},${at.y}`);
				// And the basket at his end still in the picture.
				const rim = project(camAt(camX + d), {
					x: at.x < COURT_W / 2 ? 5.25 : COURT_W - 5.25,
					y: COURT_H / 2,
					z: 10,
				});
				assert.isAbove(rim.x, 0);
				assert.isBelow(rim.x, w);
			}
			// Up the floor, left be.
			assert.strictEqual(
				dodgeFor(camAt(camX), { x: camX, y: 20 }, block, 0)[0],
				0,
			);
		}
		assert.isAtLeast(moved, 3);
	});
});

describe("3D looks round the building", () => {
	// Over a timeout, the picture goes in close on a huddle: everybody in it
	// in the picture, from the knees up - a phone's too.
	test("over a timeout, in on a huddle", () => {
		const body = bodyOf();
		const [w, h] = [1280, 720];
		let huddles = 0;
		for (const seed of ["a", "b"]) {
			const { tl, players } = game(seed);
			for (const s of tl.shots) {
				const t = (s.t0 + s.t1) / 2;
				if (arenaKindAt(tl, t) !== "huddle") {
					continue;
				}
				const narrow = huddles % 2 === 1;
				const view = arenaAim(tl, t, narrow)!;
				const m = momentAt(tl, t, players, () => body);
				const cam = makeCamera(
					view.shot,
					narrow ? 780 : w,
					narrow ? 600 : h,
					view.rig,
				);
				const at = `${seed} @${Math.round(t)}`;
				// The huddle it is on: the one nearest the middle of the picture.
				const team: Side =
					Math.abs(benchX(0) - view.shot.x) < Math.abs(benchX(1) - view.shot.x)
						? 0
						: 1;
				const huddle = m.players.filter(
					(st) =>
						st.team === team &&
						Math.hypot(st.x - benchX(team), st.y - HUDDLE_Y) < 4,
				);
				assert.isAtLeast(huddle.length, 3, at);
				for (const st of huddle) {
					const knees = project(cam, { ...st, z: 1.6 });
					const head = project(cam, { ...st, z: 5 });
					for (const p of [knees, head]) {
						assert.isAbove(p.x, 0, at);
						assert.isBelow(p.x, cam.viewW, at);
						assert.isAbove(p.y, 0, at);
						assert.isBelow(p.y, cam.viewH, at);
					}
				}
				huddles += 1;
			}
		}
		assert.isAbove(huddles, 2);
	}, 60_000);
});

describe("3D boards", () => {
	// DEFENSE goes up while the road team has the ball in play - not over a
	// timeout or a break between periods, and not once the game is over.
	test("no DEFENSE over a break or after the final buzzer", () => {
		for (const seed of ["a", "b"]) {
			const { tl } = game(seed);
			let looked = 0;
			for (const b of tl.beats) {
				if (!["gameOver", "endOfPeriod", "timeout"].includes(b.type)) {
					continue;
				}
				for (let t = b.actionStart + 3300; t < b.end; t += 500) {
					const screen = boardAt(tl, t);
					assert.notInclude(
						["defense", "defense2"],
						screen,
						`${seed} ${b.type} @${Math.round(t)}`,
					);
					// (The home team's name - or a home win up in lights, see
					// crowdFollows.test.)
					if (b.type === "gameOver") {
						assert.include(["name", "win"], screen);
					}
					looked += 1;
				}
			}
			assert.isAbove(looked, 20);
		}
	}, 60_000);
});

describe("the scorer's table", () => {
	// (As at a real game: the building's chants are for the boards up over
	// the crowd.)
	test("the sponsor whose turn it is, but for a big play or a win", () => {
		const { tl } = game("a");
		let sponsors = 0;
		for (let t = 0; t < tl.beats.at(-1)!.end; t += 500) {
			const screen = floorBoardAt(tl, t, "ad12");
			if (screen === "ad12") {
				sponsors += 1;
			} else {
				assert.include(["three", "dunk", "andOne", "block", "win"], screen);
				assert.strictEqual(boardAt(tl, t), screen);
			}
		}
		assert.isAbove(sponsors, 100);
	}, 60_000);

	test("the boards over the crowd: a sponsor with the home team on the ball", () => {
		const { tl } = game("a");
		const seen = new Set<string>();
		for (let t = 0; t < tl.beats.at(-1)!.end; t += 500) {
			const screen = boardAt(tl, t, "ad3", true);
			seen.add(screen);
			// (Whatever else is on them is there without a sponsor too.)
			if (screen !== "ad3") {
				assert.strictEqual(boardAt(tl, t, "ad3"), screen);
			}
		}
		assert.includeMembers([...seen], ["ad3", "defense"]);
	}, 60_000);
});

describe("cameraSized", () => {
	// (A close-up's soft picture is drawn at half size - see gpu/focus.ts:
	// a head worked out on it has to be where his body is on it.)
	test("every point where it was on the picture, at the new size", () => {
		for (const rig of [
			MAIN_RIG,
			{ back: 24, high: 6, slide: 1, upright: false },
		]) {
			const cam = makeCamera({ x: 30, width: 40, y: 25 }, 961, 722, rig);
			const half = cameraSized(cam, 481, 361);
			for (const p of [
				{ x: 20, y: 10, z: 6.5 },
				{ x: 47, y: 40, z: 0 },
				{ x: 31, y: 24, z: 3 },
			]) {
				const a = project(cam, p);
				const b = project(half, p);
				assert.closeTo(b.x, (a.x * 481) / 961, 0.5);
				assert.closeTo(b.y, (a.y * 361) / 722, 0.5);
				assert.closeTo(b.k, (a.k * 481) / 961, 1e-6);
				assert.closeTo(b.depth, a.depth, 1e-9);
			}
		}
	});
});
