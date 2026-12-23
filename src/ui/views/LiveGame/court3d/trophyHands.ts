import { bodyPoint, type PlayerState, poseOf, toBody } from "./evaluate.ts";
import type { Pt3 } from "./geometry.ts";
import { type Body, type HandOn, skeleton, type V3 } from "./poses.ts";
import { hash01 } from "./stepper.ts";
import { trophyPlace } from "./trophyHold.ts";
import type { TitleStage } from "./titleTimes.ts";

// THE REST OF THEIR HANDS ON IT. Whoever is in round the man with the trophy
// (poses.ts reachIn) has a hand up to it: laid on it where he can get to it,
// as high up it as he is long, each his own spot round it - or under his arms
// who has it, holding them up with it - and out of his reach, up after it as
// far as his arm goes.

// Where on it: this high up it (feet) - and how far out from its middle it is
// there: its foot, or the body of it; or, that far under it, his wrists who is
// holding it up.
const ON_IT = {
	arms: -0.7,
	behind: -0.05,
	low: 0.1,
	high: 1.15,
	foot: 0.4,
	body: 0.2,
	footTo: 0.24,
	wrists: 0.36,
} as const;
// (Nobody this far off it, along the floor, is reaching for it.)
const NEAR = 4.6;
// How much of his arm he has out for it, and how far over he leans to it at
// the most (degrees), so much for each foot he is short.
const REACH = 0.95;
const LEAN = { most: 13, ft: 16 } as const;
const PALM_OFF = 0.1;
const HALF_HAND = 0.26;

const norm = (p: Pt3): Pt3 => {
	const l = Math.hypot(p.x, p.y, p.z) || 1;
	return { x: p.x / l, y: p.y / l, z: p.z / l };
};
const smooth = (x: number) => {
	const k = Math.min(1, Math.max(0, x));
	return k * k * (3 - 2 * k);
};

export const handsOnTrophy = (
	all: PlayerState[],
	s: TitleStage,
	t: number,
	grip: number,
	bodyFor: (pid: number) => Body,
): PlayerState[] => {
	// How much of him is in it: into it, and out of it again, over a moment.
	const inIt = (st: PlayerState) => {
		const was = st.from?.anim === "reachIn" ? st.from.w : 0;
		return st.anim === "reachIn" ? 1 - (was ? 0 : (st.from?.w ?? 0)) : was;
	};
	if (!all.some((st) => inIt(st) > 0)) {
		return all;
	}
	const at = trophyPlace(s, t, grip, (pid) => {
		const st = all.find((x) => x.pid === pid);
		return st && { st, sk: skeleton(bodyFor(pid), poseOf(st)) };
	});
	// (Which way its front is: the way he faces who has it.)
	const facing = Math.atan2(at.y[1], at.y[0]);
	const up = (h: number): Pt3 => ({
		x: at.o[0] + at.z[0] * h,
		y: at.o[1] + at.z[1] * h,
		z: at.o[2] + at.z[2] * h,
	});
	return all.map((st) => {
		const w = inIt(st);
		if (w <= 0 || Math.hypot(st.x - at.o[0], st.y - at.o[1]) > NEAR) {
			return st;
		}
		const body = bodyFor(st.pid);
		const sk = skeleton(body, poseOf(st));
		const root = bodyPoint(st, st.mirror ? sk.armL.root : sk.armR.root);
		const reach = (body.upper + body.fore) * REACH;
		// (His side of it, and a little round it from there, his own way.)
		const a =
			Math.atan2(root.y - at.o[1], root.x - at.o[0]) +
			(hash01(st.pid, 41) - 0.5) * 1.1;
		const out = { x: Math.cos(a), y: Math.sin(a), z: 0 };
		const spot = (h: number): Pt3 => {
			const c = up(h);
			const r =
				(h < 0 ? ON_IT.wrists : h < ON_IT.footTo ? ON_IT.foot : ON_IT.body) +
				PALM_OFF;
			return { x: c.x + out.x * r, y: c.y + out.y * r, z: c.z };
		};
		// (Fingers up it, and round it.)
		const fingers = norm({ x: -out.x * 0.35, y: -out.y * 0.35, z: 1 });
		const wrist = (h: number): Pt3 => {
			const p = spot(h);
			return {
				x: p.x - fingers.x * HALF_HAND,
				y: p.y - fingers.y * HALF_HAND,
				z: p.z - fingers.z * HALF_HAND,
			};
		};
		const far = (p: Pt3) =>
			Math.hypot(p.x - root.x, p.y - root.y, p.z - root.z) - reach;
		let h: number = ON_IT.low + (ON_IT.high - ON_IT.low) * hash01(st.pid, 43);
		// (From behind him, not down over his face.)
		const under =
			out.x * Math.cos(facing) + out.y * Math.sin(facing) < 0
				? ON_IT.behind
				: ON_IT.arms;
		while (h > under && far(wrist(h)) > LEAN.most / LEAN.ft / 2) {
			h = Math.max(under, h - 0.12);
		}
		const p = wrist(h);
		const lean = Math.min(LEAN.most, Math.max(0, far(p)) * LEAN.ft);
		const way = (v: Pt3): V3 =>
			toBody(st, { x: st.x + v.x, y: st.y + v.y, z: st.z + v.z });
		const side = st.mirror ? -1 : 1;
		const on: HandOn = {
			at: toBody(st, p),
			fingers: way(fingers),
			palm: way({ x: -out.x, y: -out.y, z: 0 }),
			elbow: way(
				norm({
					x: -Math.sin(st.yaw) * side * 0.8,
					y: Math.cos(st.yaw) * side * 0.8,
					z: -0.6,
				}),
			),
			w: smooth(w),
		};
		return {
			...st,
			hold: {
				knee: 0,
				nod: 0,
				...st.hold,
				lean: (st.hold?.lean ?? 0) + lean * smooth(w),
				...(st.mirror ? { L: on } : { R: on }),
			},
		};
	});
};
