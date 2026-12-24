// THE BALL GOES ROUND A MAN, NOT THROUGH HIM. Where everybody stands keeps a pass
// from going through anybody (see solid.ts), but a man is not a post stood on his
// spot: loose off the rim, bounced along the floor, knocked away, down through the
// net, the ball went by his middle and through his thigh, his hip or his head
// (staged games, 12-24: twice a minute of play, up to its whole half deep).
//
// So in nobody's hands it is solid: wherever its way takes it into a man, as he is
// drawn, it goes by him instead - over to the side of him it is already on, as far
// as has it clear of him where it comes nearest, eased over and back as it goes by.
// (Not out of him by the nearest way at each moment: that is out one side of him
// and then the other.) Nobody's hands or arms: those are at it.
import {
	BALL_R,
	type BallState,
	bodyPoint,
	type PlayerState,
} from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { BALLS, ballsOf } from "./leanApart.ts";
import { ROUND } from "./legsApart.ts";
import type { Body, Skeleton } from "./poses.ts";

// (Flesh gives, and shorts: feet.)
const GIVE = 0.04;
const TALL = 7.06;
// (A man any of whom could be at it, across the floor and up from his feet.)
const NEAR = 3.2;
const OVER = 8;
// (His head is longer than it is wide: his nose, his hair.)
const FACE = 0.07;
// (All the way over to the side from this many times as far off as they would touch
// at - and on its way there over no less than so many times that again, nor
// quicker than this, s.)
const ALL = 0.7;
const OVER_LEAST = 0.9;
const OVER_S = 0.05;
// (All of it, so far off its own way, and never further than the second: feet.)
const MOST = [0.28, 0.45] as const;
// (Nothing of it as it leaves a man's hands or comes into them: ms.)
const HANDS_MS = 120;
// (Hardly going by him, under this, ft/s: there is no side of him it goes by on.)
const STILL = 2;

const smooth01 = (x: number) => {
	const k = Math.max(0, Math.min(1, x));
	return k * k * (3 - 2 * k);
};
const HIM = new Float64Array(BALLS * 4);

// (`v`: how it goes, ft/s; `going`, how each man does; `free`, how long it has been
// out of anybody's hands or will be, whichever is less, ms.)
export const ballOffBodies = (
	ball: BallState,
	v: Pt3,
	free: number,
	players: readonly PlayerState[],
	going: (pid: number) => { x: number; y: number },
	bodyFor: (pid: number) => Body,
	bonesOf: (st: PlayerState) => Skeleton,
): void => {
	const share = smooth01(free / HANDS_MS);
	if (share <= 0) {
		return;
	}
	const at: Pt3 = { x: ball.x, y: ball.y, z: ball.z };
	// (The way it goes by him, one long, and how much of one it is.)
	let wx = 0;
	let wy = 0;
	let wz = 0;
	let goes = 0;
	let long = 0;
	// (By a round of him at (x, y, z), so big.)
	const by = (x: number, y: number, z: number, r: number): void => {
		const R = r + BALL_R - GIVE;
		let dx = at.x - x;
		let dy = at.y - y;
		let dz = at.z - z;
		const along = dx * wx + dy * wy + dz * wz;
		const eased = Math.max(R * OVER_LEAST, long);
		const past = Math.abs(along) - R * ALL;
		if (past >= eased) {
			return;
		}
		dx -= along * wx;
		dy -= along * wy;
		dz -= along * wz;
		const d = Math.hypot(dx, dy, dz);
		if (d >= R || d < 1e-6) {
			return;
		}
		const over = ((R - d) / d) * goes * (1 - smooth01(past / eased));
		at.x += dx * over;
		at.y += dy * over;
		at.z += dz * over;
	};
	for (const st of players) {
		if (
			Math.hypot(st.x - ball.x, st.y - ball.y) >
				NEAR + Math.hypot(v.x, v.y) * OVER_S ||
			ball.z - st.z > OVER
		) {
			continue;
		}
		const his = going(st.pid);
		wx = v.x - his.x;
		wy = v.y - his.y;
		wz = v.z;
		const pace = Math.hypot(wx, wy, wz);
		goes = smooth01(pace / STILL - 1);
		if (goes <= 0) {
			continue;
		}
		long = pace * OVER_S;
		wx /= pace;
		wy /= pace;
		wz /= pace;
		const body = bodyFor(st.pid);
		const sk = bonesOf(st);
		const size = body.H / TALL;
		const him = ballsOf(HIM, sk, body, 1, (p) => bodyPoint(st, p));
		for (let i = 0; i < him.length; i += 4) {
			const face = i === him.length - 4 ? FACE * size : 0;
			by(him[i]!, him[i + 1]!, him[i + 2]!, him[i + 3]! + face);
		}
		for (const l of [sk.legR, sk.legL]) {
			const leg = [l.root, l.mid, l.end, l.tip ?? l.end].map((p) =>
				bodyPoint(st, p),
			);
			for (let i = 0; i < 3; i++) {
				const a = leg[i]!;
				const b = leg[i + 1]!;
				const x = b.x - a.x;
				const y = b.y - a.y;
				const z = b.z - a.z;
				const u = Math.max(
					0,
					Math.min(
						1,
						((at.x - a.x) * x + (at.y - a.y) * y + (at.z - a.z) * z) /
							(x * x + y * y + z * z || 1),
					),
				);
				by(
					a.x + x * u,
					a.y + y * u,
					a.z + z * u,
					(ROUND[i]! + (ROUND[i + 1]! - ROUND[i]!) * u) * size,
				);
			}
		}
	}
	const x = at.x - ball.x;
	const y = at.y - ball.y;
	const z = at.z - ball.z;
	const far = Math.hypot(x, y, z);
	if (far < 1e-4) {
		return;
	}
	const spare = MOST[1] - MOST[0];
	const k =
		(share *
			(far <= MOST[0]
				? far
				: MOST[0] + spare * Math.tanh((far - MOST[0]) / spare))) /
		far;
	const off = {
		x: x * k,
		y: y * k,
		z: Math.max(BALL_R, ball.z + z * k) - ball.z,
	};
	ball.x += off.x;
	ball.y += off.y;
	ball.z += off.z;
	ball.off = off;
};
