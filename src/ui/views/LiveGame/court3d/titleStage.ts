import {
	COMMISSIONER,
	mix3,
	castState,
	type Beat,
	type Cam,
} from "./draftStage.ts";
import { COURT_W, dist, type Pt, type Pt3 } from "./geometry.ts";
import { hash01 } from "./stepper.ts";
import { mobPlaces, mobRows } from "./mob.ts";
import { ANIMS, JOY_LEAP, TROPHY_PASS, type AnimName } from "./poses.ts";
import type { PlayerState } from "./evaluate.ts";
import { TITLE_AT, type TitleStage } from "./titleTimes.ts";

// THE TROPHY PRESENTED, a title won in a season it is done on the floor
// (from the late 1990s on - before that in the locker room: the
// celebrating on the floor is all there is). As it is done at a real one,
// seen in the pictures of a dozen of them, home and away: a black stage
// carried out onto the floor, facing the main cameras, the house lights
// down and the light on it; the whole team up there in the champions'
// shirts and caps; the trophy on a stand at the front of it, picked up by
// the commissioner and handed to the coach, who lifts it, then to the man
// who won it for them - over his head in both hands, all of them in round
// him reaching for it - the photographers down on a knee in front.
//
// The celebrating on the floor over, the picture cuts to it (see director
// gameOver) and stays: who is on it, where each stands and what he does
// here, all of it from who they are and the time - nothing of it worked
// out as the game is staged but who, and when.

// THE STAGE (feet, on the floor): its edges, its height; the steps up each
// end of it.
export const STAGE = { x0: 33, x1: 59, y0: 16.5, y1: 31, z: 2.6 } as const;
export const STEPS = { wide: 4.5, y: 24, n: 3, run: 0.95 } as const;
// The stand the trophy waits on, and its height.
export const STAND = { x: 40.6, y: 29, z: 2.75, wide: 1.5 } as const;
// (Where the floor is under a spot.)
export const stageGround = (x: number, y: number): number => {
	if (y < STAGE.y0 || y > STAGE.y1) {
		return 0;
	}
	if (x >= STAGE.x0 && x <= STAGE.x1) {
		return STAGE.z;
	}
	return 0;
};

// Where they stand: the commissioner behind the stand, the coach next to
// him, the star next to the coach; whoever has the microphone at the end.
const PASS_APART = 3.35;
const COMM: Pt = { x: STAND.x, y: 27.35 };
const COACH: Pt = { x: COMM.x + PASS_APART, y: 27 };
const STAR: Pt = { x: COACH.x + PASS_APART, y: 27 };
const HOST: Pt = { x: COMM.x - 3.2, y: 28 };
export const TITLE_SPOTS = { COMM, COACH, STAR, HOST } as const;

export const PICK_MS = 1700;
export const PASS_MS = 1700;
export const LIFT_MS = 1150;
const DOWN_MS = 850;
const FOREVER = 60 * 60_000;

const FRONT: Pt = { x: COURT_W / 2, y: 80 };
const yawTo = (a: Pt, b: Pt) => Math.atan2(b.y - a.y, b.x - a.x);
const beat = (
	t0: number,
	t1: number,
	at: Pt,
	look: Pt,
	anim: AnimName,
	o: Partial<Beat> = {},
): Beat => ({ t0, t1, at, yaw: yawTo(at, look), anim, ...o });
// An act over and over, till `t1`.
const again = (
	t0: number,
	t1: number,
	each: number,
	at: Pt,
	look: Pt,
	anim: AnimName,
): Beat[] => {
	const n = Math.max(1, Math.round((t1 - t0) / each));
	return Array.from({ length: n }, (_, k) =>
		beat(
			t0 + ((t1 - t0) * k) / n,
			t0 + ((t1 - t0) * (k + 1)) / n,
			at,
			look,
			anim,
		),
	);
};

type Plan = {
	men: Map<number, Beat[]>;
	crew: Map<number, Beat[]>;
};
// Leaping up and down with it, or an arm up to it, or arm in arm with the men
// beside him - his own way of it, in turns, on and on to the end (and, held on
// the last of it, round again: see roundAt). His own leaps at his own pace; the
// ones arm in arm all together, on the same beat (TOGETHER_MS).
const TOGETHER_MS = 620;
const leapMs = (pid: number) => 560 + 190 * hash01(pid, 612);
const beatAfter = (t: number) => Math.ceil(t / TOGETHER_MS) * TOGETHER_MS;
const together = (t: number, n: number, at: Pt, look: Pt): Beat[] => {
	const t0 = beatAfter(t);
	return [
		...(t0 - t > 60 ? [beat(t, t0, at, look, "linkStand")] : []),
		...again(
			t0 - t > 60 ? t0 : t,
			t0 + n * TOGETHER_MS,
			TOGETHER_MS,
			at,
			look,
			"linkLeap",
		),
	];
};
const mad = (
	pid: number,
	t0: number,
	at: Pt,
	look: Pt,
	near: boolean,
): Beat[] => {
	const out: Beat[] = [];
	let t = t0;
	for (let k = 0; t < TITLE_AT.end; k++) {
		const u = hash01(pid * 7 + k, 611);
		// (In next to him: a hand on it first, and most of the time.)
		if (near ? k === 0 || u < 0.68 : u < 0.12) {
			const t1 = Math.min(TITLE_AT.end, t + 2600 + u * 3200);
			out.push(
				beat(t, t1, at, look, "reachIn", pid % 3 === 0 ? { mirror: true } : {}),
			);
			t = t1;
		} else if (near ? u < 0.9 : u < 0.4) {
			const n = 2 + Math.floor(u * 4);
			const each = leapMs(pid);
			out.push(...again(t, t + n * each, each, at, look, "joyLeap"));
			t += n * each;
		} else if (!near && u < 0.86) {
			const all = together(t, 5 + Math.floor(u * 5), at, look);
			out.push(...all);
			t = all.at(-1)!.t1;
		} else {
			const t1 = t + 1500 + 500 * u;
			out.push(beat(t, t1, at, look, u < 0.93 ? "celebrateBoth" : "skyPoint"));
			t = t1;
		}
	}
	return out;
};

// (Who is in it, and what each does: worked out once.)
const plans = new WeakMap<TitleStage, Plan>();
const planOf = (s: TitleStage): Plan => {
	let p = plans.get(s);
	if (p) {
		return p;
	}
	const A = TITLE_AT;
	const men = new Map<number, Beat[]>();
	const crew = new Map<number, Beat[]>();
	// The rest of the team, packed in behind the two of them shoulder to
	// shoulder till the star has the trophy, then all in round him.
	const rest = s.men.filter((pid) => pid !== s.star);
	const rows = [Math.ceil(rest.length / 2), Math.floor(rest.length / 2)];
	const stood = rest.map((_, i): Pt => {
		const row = i < rows[0]! ? 0 : 1;
		const k = row === 0 ? i : i - rows[0]!;
		const n = rows[row]!;
		return {
			x:
				(COACH.x + STAR.x) / 2 +
				(k - (n - 1) / 2) * 2.05 +
				(row ? 0.35 : 0) +
				(hash01(i, 78) - 0.5) * 0.3,
			y: (row === 0 ? 24.95 : 22.9) + hash01(i, 77) * 0.3,
		};
	});
	const from = [COACH, ...stood];
	const near = from
		.map((q, i) => ({ i, d: dist(q, STAR) }))
		.sort((a, b) => a.d - b.d || a.i - b.i);
	const first = near.slice(0, 4).map((x) => x.i);
	const later = near.slice(4).map((x) => x.i);
	const at: Pt[] = [];
	mobPlaces(
		STAR,
		first.map((i) => from[i]!),
		true,
	).forEach((q, k) => {
		at[first[k]!] = q;
	});
	mobRows(
		STAR,
		later.map((i) => from[i]!),
		true,
	).forEach((q, k) => {
		at[later[k]!] = q;
	});
	// (On the stage, all of them, not over the edge of it.)
	const onIt = (q: Pt): Pt => ({
		x: Math.min(STAGE.x1 - 1.2, Math.max(STAGE.x0 + 1.2, q.x)),
		y: Math.min(STAGE.y1 - 1.2, Math.max(STAGE.y0 + 1.2, q.y)),
	});
	const WALKS = 4.6;
	const inTo = (pid: number, a: Pt, b0: Pt, t: number): Beat[] => {
		const b = onIt(b0);
		const d = dist(a, b);
		const near = dist(b, STAR) < 3;
		if (d < 0.4) {
			return mad(pid, t, a, STAR, near);
		}
		// (A step or two: up and down as he comes in on him, not walked over.)
		if (d < 5.5) {
			const each = leapMs(pid);
			const n = Math.ceil(d / 2.4);
			const on = (k: number): Pt => ({
				x: a.x + ((b.x - a.x) * k) / n,
				y: a.y + ((b.y - a.y) * k) / n,
			});
			return [
				...Array.from({ length: n }, (_, k) =>
					beat(t + k * each, t + (k + 1) * each, on(k), STAR, "joyLeap", {
						to: on(k + 1),
						hop: [JOY_LEAP.off, JOY_LEAP.land],
					}),
				),
				...mad(pid, t + n * each, b, STAR, near),
			];
		}
		const t1 = t + Math.max(300, (d / WALKS) * 1000);
		return [
			{ t0: t, t1, at: a, to: b, yaw: yawTo(a, b), anim: "walk" },
			...mad(pid, t1, b, STAR, near),
		];
	};
	rest.forEach((pid, i) => {
		const q = stood[i]!;
		const u = (k: number) => hash01(pid * 3 + k, 95);
		const set = A.crowd + u(0) * 700;
		// (Two or three next to each other, arm in arm through all of it.)
		const row = i < rows[0]! ? 0 : 1;
		const pals = hash01(row * 10 + Math.floor((i - row * rows[0]!) / 3), 96);
		const arms = pals < 0.62;
		const up = A.coachLift + 150 + u(4) * 450;
		const down = A.coachDown + u(5) * 500;
		const by = dist(q, COACH) < 3.4;
		const each = leapMs(pid);
		const t1 = 2600 + u(1) * 1500;
		men.set(pid, [
			// Arm in arm, clapping, or stood taking it in, as it is said.
			...(arms
				? [beat(0, A.pick + 600 + u(1) * 900, q, FRONT, "linkStand")]
				: [
						beat(0, t1, q, FRONT, u(2) < 0.6 ? "photoClap" : "easy"),
						beat(t1, A.pick + 600 + u(1) * 900, q, COMM, "easy"),
					]),
			beat(A.pick + 600 + u(1) * 900, up, q, COACH, "photoClap"),
			...(by
				? [beat(up, down, q, COACH, "reachIn")]
				: arms
					? together(up, Math.round((down - up) / TOGETHER_MS), q, COACH)
					: u(3) < 0.6
						? again(up, down, each, q, COACH, "joyLeap")
						: [beat(up, down, q, COACH, "celebrateBoth")]),
			beat(
				arms && !by
					? beatAfter(up) + Math.round((down - up) / TOGETHER_MS) * TOGETHER_MS
					: down,
				set,
				q,
				STAR,
				arms && u(6) < 0.5 ? "linkStand" : "photoClap",
			),
			...inTo(pid, q, at[i + 1]!, set),
		]);
	});
	men.set(s.star, [
		beat(0, A.pick, STAR, FRONT, "easy"),
		beat(A.pick, A.coachLift + 300, STAR, COACH, "photoClap"),
		...again(
			A.coachLift + 300,
			A.coachDown - 300,
			leapMs(s.star),
			STAR,
			COACH,
			"joyLeap",
		),
		beat(A.coachDown - 300, A.pass, STAR, COACH, "photoClap"),
		beat(A.pass, A.pass + PASS_MS, STAR, COACH, "trophyTake"),
		beat(A.pass + PASS_MS, A.starLift, STAR, FRONT, "trophyHold", {
			turn: 500,
		}),
		beat(A.starLift, A.starLift + LIFT_MS, STAR, FRONT, "trophyLift"),
		// (Shown to the whole building: to one end of it, the other, the front.)
		...[0, 2900, 5200, 7900].map((t, k, all) =>
			beat(
				A.starLift + LIFT_MS + t,
				k < all.length - 1 ? A.starLift + LIFT_MS + all[k + 1]! : FOREVER,
				STAR,
				[FRONT, { x: 15, y: 62 }, { x: 78, y: 64 }, FRONT][k]!,
				"trophyHigh",
				{ turn: 1100 },
			),
		),
	]);
	const coach = -11 - s.side;
	crew.set(coach, [
		beat(0, A.turn, COACH, COMM, "photoClap"),
		beat(A.turn, A.give, COACH, COMM, "easy"),
		beat(A.give, A.give + PASS_MS, COACH, COMM, "trophyTake"),
		beat(A.give + PASS_MS, A.coachLift, COACH, FRONT, "trophyHold", {
			turn: 450,
		}),
		beat(A.coachLift, A.coachLift + LIFT_MS, COACH, FRONT, "trophyLift"),
		beat(A.coachLift + LIFT_MS, A.coachDown, COACH, FRONT, "trophyHigh"),
		beat(A.coachDown, A.coachDown + DOWN_MS, COACH, FRONT, "trophyDown"),
		beat(A.coachDown + DOWN_MS, A.pass, COACH, STAR, "trophyHold", {
			turn: 450,
		}),
		beat(A.pass, A.pass + PASS_MS, COACH, STAR, "trophyGive"),
		...inTo(coach, COACH, at[0]!, A.pass + PASS_MS),
	]);
	crew.set(COMMISSIONER, [
		beat(0, A.pick, COMM, FRONT, "talk"),
		beat(A.pick, A.pick + PICK_MS, COMM, FRONT, "trophyPick"),
		beat(A.pick + PICK_MS, A.give, COMM, COACH, "trophyHold", { turn: 600 }),
		beat(A.give, A.give + PASS_MS, COMM, COACH, "trophyGive"),
		beat(A.give + PASS_MS, FOREVER, COMM, COACH, "photoClap"),
	]);
	crew.set(HOST_PID, [
		beat(0, A.pick, HOST, COMM, "mic"),
		beat(A.pick, FOREVER, HOST, COACH, "mic"),
	]);
	p = { men, crew };
	plans.set(s, p);
	return p;
};
export const HOST_PID = -71;

// (Held on the last of it: the last stretch of it round again.)
const ROUND = TITLE_AT.end - TITLE_AT.starLift - LIFT_MS;
const roundAt = (u: number) =>
	u < TITLE_AT.end
		? Math.max(0, u)
		: TITLE_AT.end - ROUND + ((u - TITLE_AT.end) % ROUND);

// The photographers, down in front of it: so many of the building's.
const PRESS = 9;
// (Either side of where the low cameras look up at the lift from: nobody's
// head in the middle of it.)
const LANE = { from: 43.2, to: 51.6 };
const pressSpot = (k: number, n: number): Pt => {
	const left = Math.floor(n / 2);
	const [i, m, a, b] =
		k < left ? [k, left, 33.5, LANE.from] : [k - left, n - left, LANE.to, 62.5];
	return {
		x: a + ((i + 0.5) * (b - a)) / Math.max(1, m) + (hash01(k, 5) - 0.5) * 0.7,
		y: 37.4 + hash01(k, 6) * 1.3,
	};
};

export const titleOn = (
	tl: { title?: TitleStage },
	t: number,
): TitleStage | undefined =>
	tl.title && t >= tl.title.t0 ? tl.title : undefined;

// (All it takes to draw it asked for so long ahead.)
export const TITLE_AHEAD_MS = 25_000;
// Down to black into it and up out of it onto the stage: some time gone by,
// the stage put up.
const DIP_IN_MS = 420;
const DIP_OUT_MS = 520;
export const titleDipAt = (tl: { title?: TitleStage }, t: number): number => {
	if (!tl.title) {
		return 0;
	}
	const d = t - tl.title.t0;
	return Math.max(0, 1 - (d < 0 ? -d / DIP_IN_MS : d / DIP_OUT_MS));
};

// (How high: by himself; arm in arm, all of them alike.)
const LEAP_UP = 1.15;
const LINK_UP = 0.5;
const leapt = (st: PlayerState): PlayerState => {
	const link = st.anim === "linkLeap";
	if (st.anim !== "joyLeap" && !link) {
		return st;
	}
	// (Off the floor and back onto it, as anything thrown up is.)
	const k = (st.phase - JOY_LEAP.off) / (JOY_LEAP.land - JOY_LEAP.off);
	if (k <= 0 || k >= 1) {
		return st;
	}
	const high = link ? LINK_UP : LEAP_UP * (0.5 + 0.5 * hash01(st.pid, 31));
	const up = 4 * k * (1 - k) * high;
	return { ...st, z: st.z + up, aloft: 1 };
};

// EVERYBODY ON IT at a moment: the team, those handing it over, and those
// taking pictures of it (`press`: which of the building's there are).
export const titleCast = (
	s: TitleStage,
	t: number,
	press: readonly number[],
): { men: PlayerState[]; crew: PlayerState[]; flashes: Pt3[] } => {
	const u = roundAt(t - s.t0);
	const p = planOf(s);
	const of = ([pid, beats]: [number, Beat[]]): PlayerState => ({
		...leapt(castState(pid, beats, u, stageGround)),
		team: s.side,
	});
	const flashes: Pt3[] = [];
	const shot = press.slice(0, PRESS);
	const lifted =
		(u > TITLE_AT.coachLift && u < TITLE_AT.coachDown) || u > TITLE_AT.starLift;
	const kneeling = shot.map((pid, k): PlayerState => {
		const at = pressSpot(k, shot.length);
		const goal = u < TITLE_AT.crowd ? COACH : STAR;
		if (lifted) {
			// (A flash now and then, each his own.)
			const every = 900 + hash01(pid, 3) * 1500;
			const n = Math.floor(u / every);
			const since = u - n * every - hash01(pid + n, 4) * 500;
			if (since >= 0 && since < 90) {
				flashes.push({ x: at.x, y: at.y - 0.6, z: 3.4 });
			}
		}
		return {
			pid,
			team: s.side,
			shown: true,
			x: at.x,
			y: at.y,
			z: 0,
			yaw: yawTo(at, goal),
			anim: "kneelShoot",
			phase: (u / 1000) * 0.2 + hash01(pid, 9),
			moving: false,
		};
	});
	return {
		men: [...p.men].map(of),
		crew: [...[...p.crew].map(of), ...kneeling],
		flashes,
	};
};

// WHO HAS THE TROPHY: nobody (on its stand), one of them, or one handing it
// to another, so far across (0 to 1).
export type Holding =
	| { by: "stand" }
	| { by: number }
	| { by: number; to: number; k: number };
const across = (u: number, t0: number, ms: number) => {
	const k =
		((u - t0) / ms - TROPHY_PASS.in) / (TROPHY_PASS.out - TROPHY_PASS.in);
	return Math.min(1, Math.max(0, k));
};
export const trophyWith = (s: TitleStage, t: number): Holding => {
	const u = roundAt(t - s.t0);
	const A = TITLE_AT;
	const coach = -11 - s.side;
	if (u < A.pick + PICK_MS * TROPHY_PASS.in) {
		return { by: "stand" };
	}
	if (u < A.give + PASS_MS * TROPHY_PASS.in) {
		return { by: COMMISSIONER };
	}
	const k1 = across(u, A.give, PASS_MS);
	if (k1 < 1) {
		return { by: COMMISSIONER, to: coach, k: k1 };
	}
	const k2 = across(u, A.pass, PASS_MS);
	if (k2 <= 0) {
		return { by: coach };
	}
	return k2 < 1 ? { by: coach, to: s.star, k: k2 } : { by: s.star };
};

// THE CAMERAS on it, each till so far in: out wide on all of it; in on the
// commissioner with it; on a long lens from across the floor,
// level with it, on the coach lifting it; close on the two of them; the long
// lens again and in, on the man himself (as it is shown on television, the
// crowd down in the dark behind him - and nothing of the upper stands in it to
// draw); and round it, out wide.
type Shot = {
	till: number;
	from: Pt3;
	to: Pt3;
	look: [Pt3, Pt3];
	wide: [number, number];
	// (On a phone: this much of it across.)
	narrow: number;
	// On a long lens (see gpu/focus.ts): the building behind them out of
	// focus - or whoever is behind the two of them as well.
	deep?: "all" | "two";
};
const M = STAR.x;
const SHOTS: readonly Shot[] = [
	{
		till: 4200,
		from: { x: 24, y: 78, z: 25 },
		to: { x: 30, y: 73, z: 20 },
		look: [
			{ x: 46, y: 25, z: 4.4 },
			{ x: 46, y: 25, z: 5 },
		],
		wide: [52, 44],
		narrow: 0.84,
	},
	{
		till: TITLE_AT.coachLift - 500,
		from: { x: 45.5, y: 51, z: 7.4 },
		to: { x: 44.2, y: 49, z: 7.2 },
		look: [
			{ x: 41, y: 27, z: 6.7 },
			{ x: 42.4, y: 27, z: 6.7 },
		],
		wide: [13.5, 11.5],
		narrow: 0.8,
		deep: "all",
	},
	{
		till: TITLE_AT.pass - 300,
		from: { x: 38.5, y: 66, z: 7.6 },
		to: { x: 39.4, y: 65, z: 7.3 },
		look: [
			{ x: COACH.x + 0.2, y: 26.4, z: 7.6 },
			{ x: COACH.x + 0.2, y: 26.4, z: 8 },
		],
		wide: [16.5, 14],
		narrow: 0.92,
		deep: "all",
	},
	{
		till: TITLE_AT.starLift - 250,
		from: { x: 50.8, y: 44, z: 6.9 },
		to: { x: 50, y: 43, z: 6.8 },
		look: [
			{ x: 45.8, y: 27, z: 6.9 },
			{ x: 46.8, y: 27, z: 7 },
		],
		wide: [11, 9.6],
		narrow: 1.08,
		deep: "two",
	},
	{
		till: TITLE_AT.starLift + 5400,
		from: { x: M + 5, y: 68, z: 7.2 },
		to: { x: M + 2.6, y: 66, z: 6.8 },
		look: [
			{ x: M, y: 26.6, z: 7.8 },
			{ x: M, y: 26.6, z: 8.45 },
		],
		wide: [18, 14],
		narrow: 0.92,
		deep: "all",
	},
	{
		till: Infinity,
		from: { x: 66, y: 72, z: 17 },
		to: { x: 60, y: 69, z: 14 },
		look: [
			{ x: M, y: 25, z: 6 },
			{ x: M, y: 25, z: 6.6 },
		],
		wide: [44, 36],
		narrow: 0.84,
	},
];
const ease = (x: number) => {
	const k = Math.min(1, Math.max(0, x));
	return k * k * (3 - 2 * k);
};
export const titleCam = (
	s: TitleStage,
	t: number,
	narrow: boolean,
): { cam: Cam; from: number; deep?: "all" | "two" } => {
	const u = Math.max(0, t - s.t0);
	const i = SHOTS.findIndex((x) => u < x.till);
	const shot = SHOTS[i]!;
	const t0 = i === 0 ? 0 : SHOTS[i - 1]!.till;
	// (The last of them drifting in as long as the rest of it, then still.)
	const t1 = Number.isFinite(shot.till) ? shot.till : t0 + 9000;
	const raw = (u - t0) / (t1 - t0);
	// (Going already as it is cut to, and still going as it is cut from.)
	const k = Number.isFinite(shot.till)
		? Math.min(1, raw)
		: Math.sin((Math.min(1, raw) * Math.PI) / 2);
	return {
		cam: {
			at: mix3(shot.from, shot.to, k),
			look: mix3(shot.look[0], shot.look[1], k),
			width:
				(shot.wide[0] + (shot.wide[1] - shot.wide[0]) * k) *
				(narrow ? shot.narrow : 1),
		},
		from: s.t0 + t0,
		...(shot.deep ? { deep: shot.deep } : {}),
	};
};

// Who of them (`all`) is in focus, on a long lens: everybody - or the two of
// them, and whoever is nearer the camera than they are, or hardly further,
// any time in it: worked out once for all of it, so that nobody shifting on
// his feet turns sharp or soft before our eyes.
const AS_NEAR = 1.2;
const nearTwo = new WeakMap<TitleStage, ReadonlySet<number>>();
const nearOf = (s: TitleStage): ReadonlySet<number> => {
	let on = nearTwo.get(s);
	if (!on) {
		const near = new Set<number>();
		const i = SHOTS.findIndex((x) => x.deep === "two");
		const from = SHOTS[i - 1]!.till;
		const { till } = SHOTS[i]!;
		const two = [-11 - s.side, s.star];
		for (let k = 0; k < 8; k++) {
			const t = s.t0 + from + ((till - from) * (k + 0.5)) / 8;
			const { at, look } = titleCam(s, t, false).cam;
			const l = Math.hypot(look.x - at.x, look.y - at.y);
			const far = (p: { x: number; y: number }) =>
				((p.x - at.x) * (look.x - at.x) + (p.y - at.y) * (look.y - at.y)) / l;
			const { men, crew } = titleCast(s, t, []);
			const all = [...men, ...crew];
			const most =
				Math.max(...all.filter((p) => two.includes(p.pid)).map(far)) + AS_NEAR;
			for (const p of all) {
				if (far(p) <= most) {
					near.add(p.pid);
				}
			}
		}
		on = near;
		nearTwo.set(s, on);
	}
	return on;
};
export const titleFocus = (
	s: TitleStage,
	deep: "all" | "two" | undefined,
	all: readonly { pid: number }[],
	press: readonly number[] = [],
): number[] | undefined => {
	if (!deep) {
		return undefined;
	}
	const pids = all.map((p) => p.pid);
	if (deep === "all") {
		return pids;
	}
	const near = nearOf(s);
	return pids.filter((pid) => near.has(pid) || press.includes(pid));
};

// THE HOUSE LIGHTS: how far down they are (0 up, 1 down), and up a little
// again on the lift.
export const houseDown = (s: TitleStage, t: number): number => {
	const u = Math.max(0, t - s.t0);
	return 1 - 0.3 * ease((u - TITLE_AT.starLift) / 1500);
};
// (Every animation in it is one there is - a check for the tests.)
export const titleAnims = (s: TitleStage): AnimName[] => {
	const p = planOf(s);
	const all = new Set<AnimName>();
	for (const beats of [...p.men.values(), ...p.crew.values()]) {
		for (const b of beats) {
			all.add(b.anim);
		}
	}
	return [...all].filter((a) => a in ANIMS);
};
