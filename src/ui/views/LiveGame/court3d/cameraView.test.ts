import { assert, describe, test } from "vitest";
import { makeCamera, MAIN_RIG, project } from "./camera.ts";
import {
	CAMERA_DEFAULTS,
	type CameraTweak,
	parseCamera,
} from "./cameraSetting.ts";
import {
	endFor,
	followedAt,
	highestAt,
	lensOf,
	lowestAt,
	nearInSight,
	ON_HIM_WIDTH,
	ownShot,
	SPOT_STANDS,
	type Stand,
	standAt,
	standCamera,
	standOf,
} from "./cameraView.ts";
import { COURT_H, COURT_W } from "./geometry.ts";

// THE CAMERA WHEREVER WHOEVER IS WATCHING PUTS IT (see cameraView.ts).

// Where the play may be: all over the floor, out to just past its lines.
const LOOKS: { x: number; y: number }[] = [];
for (let x = -2; x <= COURT_W + 2; x += 8) {
	for (let y = -1; y <= COURT_H + 1; y += 6.5) {
		LOOKS.push({ x, y });
	}
}

// TV's as it comes, and moved: down at courtside, beside a basket at the
// ball's end, up behind the far one, high over the near side.
const { tv } = SPOT_STANDS;
const COURTSIDE: Stand = { ...tv, back: 5.5, height: 4.8, slide: 1, width: 32 };
const BASELINE: Stand = {
	...tv,
	around: 85,
	back: 6,
	height: 6,
	width: 28,
	ends: true,
};
const END: Stand = { ...tv, around: -75, back: 20, height: 26, ends: true };
const HIGH: Stand = { ...tv, back: 22, height: 48, slide: 0.85, width: 64 };
const BASES = { tv, COURTSIDE, BASELINE, END, HIGH };
// And every which way.
const STANDS: [string, Stand][] = [
	...Object.entries(BASES),
	...Object.entries(BASES).flatMap(([name, st]) =>
		[-180, -135, -90, -45, 0, 30, 90, 150].flatMap((around) =>
			[-30, 0, 25, 70].flatMap((back) =>
				[4, 12, 40, 90].map((height): [string, Stand] => [
					`${name} ${around} ${back} ${height}`,
					{ ...st, around, back, height },
				]),
			),
		),
	),
];

describe("3D camera spots", () => {
	test("saved settings: what was saved before still reads, bad values don't", () => {
		assert.deepEqual(parseCamera(undefined), CAMERA_DEFAULTS);
		const odd = parseCamera({
			spot: "blimp",
			tweaks: {
				high: { height: 5 },
				tv: { height: 999, around: "left", lens: 0.1, ends: true },
				seat: { nonsense: 1 },
			},
			follow: 12.5,
		});
		assert.strictEqual(odd.spot, "tv");
		assert.deepEqual(odd.tweaks, {
			tv: { height: 90, lens: 0.5, ends: true },
		});
		assert.isUndefined(odd.follow);
		assert.strictEqual(parseCamera({ follow: 31 }).follow, 31);
	});

	test("a spot there was once: TV's, as TV's was left", () => {
		for (const spot of ["broadcast", "high", "corner", "end", "overhead"]) {
			assert.deepEqual(
				parseCamera({
					spot,
					zoom: 1.4,
					tweaks: { [spot]: { height: 30 }, tv: { lens: 2 } },
				}),
				{ spot: "tv", tweaks: { tv: { lens: 2 } } },
			);
		}
		assert.strictEqual(parseCamera({ spot: "seat" }).spot, "seat");
	});

	test("where TV's stands, unless moved", () => {
		assert.deepEqual(standOf(CAMERA_DEFAULTS), SPOT_STANDS.tv);
		assert.strictEqual(lensOf(CAMERA_DEFAULTS), 1);
		const moved = (t: CameraTweak) =>
			standOf({ ...CAMERA_DEFAULTS, tweaks: { tv: t } });
		const st = moved({ height: 33, back: -4, around: 45, lens: 2 });
		assert.strictEqual(st.height, 33);
		assert.strictEqual(st.back, -4);
		assert.strictEqual(st.around, 45);
		assert.strictEqual(st.width, SPOT_STANDS.tv.width);
		assert.isUndefined(moved({ ends: false }).ends);
		assert.isTrue(moved({ ends: true }).ends);
	});

	test("always in the air: over the men, over the fans, under the scoreboard", () => {
		const wrong: string[] = [];
		for (const [name, st] of STANDS) {
			for (const look of LOOKS) {
				for (const end of [-1, 1]) {
					const p = standAt(st, look, end);
					if (
						p.z < lowestAt(p.x, p.y) - 1e-9 ||
						p.z > highestAt(p.x, p.y) + 1e-9 ||
						// (Over the floor, never down among the men.)
						(p.x > -3 &&
							p.x < COURT_W + 3 &&
							p.y > -3 &&
							p.y < COURT_H + 3 &&
							p.z < 12)
					) {
						wrong.push(`${name} at ${look.x},${look.y} (${end})`);
					}
				}
			}
		}
		assert.deepEqual(wrong.slice(0, 5), []);
		// (Under the scoreboard over the middle of the floor; up to the
		// upper deck's front out over the stands.)
		assert.isAtMost(highestAt(COURT_W / 2, COURT_H / 2), 22);
		assert.isAtLeast(highestAt(COURT_W / 2, COURT_H + 60), 60);
	});

	test("what it follows in the middle of the picture, the right way up", () => {
		// (Checked by hand and gathered, not asserted one by one: there are
		// a quarter of a million of them.)
		const wrong: string[] = [];
		for (const [name, st] of STANDS) {
			for (const look of LOOKS) {
				for (const end of [-1, 1]) {
					const op = { camX: look.x, camY: look.y, camZ: 3, camW: st.width };
					const cam = standCamera(st, op, end, 1600, 900);
					const p = project(cam, { x: look.x, y: look.y, z: 3 });
					// Upright: a man's head over his feet.
					const head = project(cam, { x: look.x, y: look.y, z: 7 });
					if (
						Math.abs(p.x - 800) > 1 ||
						p.y <= 900 * 0.4 ||
						p.y >= 900 * 0.6 ||
						head.y >= p.y ||
						// Not looking straight down: the camera's right lies flat.
						Math.abs(cam.right.z) > 1e-9 ||
						Math.hypot(cam.fwd.x, cam.fwd.y) <= 0.15
					) {
						wrong.push(`${name} at ${look.x},${look.y} (${end})`);
					}
				}
			}
		}
		assert.deepEqual(wrong.slice(0, 5), []);
	});

	test("never so wide that the picture bends, nor so tight it is a blur", () => {
		for (const [name, st] of STANDS) {
			for (const camW of [1, 22, 300]) {
				const cam = standCamera(
					st,
					{ camX: 20, camY: 10, camZ: 3, camW },
					1,
					1600,
					900,
				);
				const fov = (2 * Math.atan(800 / cam.f) * 180) / Math.PI;
				assert.isAtMost(fov, 80 + 1e-6, name);
				assert.isAtLeast(fov, 8 - 1e-6, name);
			}
		}
	});

	test("round to whichever end the ball is at, only once it is well over half court", () => {
		assert.strictEqual(endFor(1, 30), -1);
		assert.strictEqual(endFor(-1, 60), 1);
		assert.strictEqual(endFor(1, COURT_W / 2 - 2), 1);
		assert.strictEqual(endFor(-1, COURT_W / 2 + 2), -1);
		// (And it does go round: behind the basket at each end.)
		const st = BASELINE;
		assert.isAbove(standAt(st, { x: 85, y: 25 }, 1).x, COURT_W);
		assert.isBelow(standAt(st, { x: 10, y: 25 }, -1).x, 0);
	});

	test("down low behind the basket, clear of its stanchion and the photographers", () => {
		// Never in a stanchion, at either end: over the top of it.
		for (const x of [COURT_W + 1, COURT_W + 8, COURT_W - 3, -1, -8, 3]) {
			for (const y of [COURT_H / 2 - 3, COURT_H / 2, COURT_H / 2 + 3]) {
				assert.isAtLeast(lowestAt(x, y), 14, `${x},${y}`);
			}
		}
		// The baseline's camera beside it at the ball's end, a man's height up,
		// back off the floor and short of the photographers along the baseline
		// (from 36.5 ft across: see crew.ts).
		for (const end of [-1, 1]) {
			for (const look of LOOKS) {
				const p = standAt(BASELINE, look, end);
				const where = `${end} at ${look.x},${look.y}`;
				assert.isAtMost(p.z, 7, where);
				assert.isAtLeast(Math.abs(p.y - COURT_H / 2), 4.5, where);
				assert.isBelow(p.y, 36, where);
				assert.isAtLeast(end > 0 ? p.x - COURT_W : -p.x, 5, where);
			}
		}
		// The end's behind the far basket from the ball.
		assert.isBelow(standAt(END, { x: 80, y: 25 }, 1).x, -10);
		assert.isAbove(standAt(END, { x: 14, y: 25 }, -1).x, COURT_W + 10);
	});

	test("one man followed while he is on the floor, the play once he is not", () => {
		const players = [
			{ pid: 1, x: 30, y: 20, z: 0 },
			{ pid: 2, x: 50, y: 30, z: 0 },
			{ pid: 3, x: 40, y: -9, z: 0 },
		];
		const ball = { x: 40, y: 25 };
		const him = followedAt(players, ball, 2);
		assert.strictEqual(him.pid, 2);
		assert.strictEqual(him.x, 50);
		assert.strictEqual(him.y, 30);
		const shot = ownShot(him, COURTSIDE, 2);
		assert.strictEqual(shot.width, ON_HIM_WIDTH / 2);
		// On the bench, or not in the game: the play.
		for (const pid of [3, 99, undefined]) {
			const f = followedAt(players, ball, pid);
			assert.isUndefined(f.pid);
			assert.isAbove(f.x, 30);
			assert.isBelow(f.x, 50);
		}
		assert.strictEqual(
			ownShot(followedAt(players, ball, undefined), HIGH, 1).width,
			HIGH.width,
		);
		// On ahead to where the ball is going, a long way up the floor.
		assert.isAbove(followedAt(players, ball, undefined, 80).x, 50);
	});

	test("the near side of the building drawn only when a camera looks back at it", () => {
		for (const x of [10, 47, 85]) {
			const main = makeCamera({ x, width: 80, y: 20 }, 1600, 900, MAIN_RIG);
			assert.isFalse(nearInSight(main), `main at ${x}`);
			const op = { camX: x, camY: 25, camZ: 3, camW: 50 };
			for (const [spot, st] of Object.entries({ COURTSIDE, HIGH })) {
				const cam = standCamera(st, op, 1, 1600, 900);
				assert.isFalse(nearInSight(cam), `${spot} at ${x}`);
			}
			const far = { ...COURTSIDE, around: 180 };
			assert.isTrue(
				nearInSight(standCamera(far, op, 1, 1600, 900)),
				`far side at ${x}`,
			);
		}
	});
});
