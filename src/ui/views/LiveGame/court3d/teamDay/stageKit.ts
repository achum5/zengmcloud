import { canvasHere, type PicCanvas, makeCanvas, pen2d } from "../canvases.ts";
import { makeCourtRng } from "../../courtRng.ts";
import type { Authored } from "../authored.ts";
import { filmed, seenOf, type Take, type Walls } from "../camerawork.ts";
import { crewBody } from "../crew.ts";
import { dress, faceFor, type CrewMember } from "../crewWho.ts";
import type { CourtTimeline } from "../director.ts";
import { stillTimeline } from "../timelineBits.ts";
import {
	castState,
	mix3,
	NO_BALL,
	shotOf,
	type Beat,
	type Cam,
} from "../draftStage.ts";
import { withBody, type PlayerState } from "../evaluate.ts";
import { lightness, shade } from "../colors.ts";
import type { Outfit } from "../dress.ts";
import type { Pt, Pt3 } from "../geometry.ts";
import {
	bodyOf,
	poseAt,
	skeleton,
	type AnimName,
	type Body,
} from "../poses.ts";
import { upOnSeat } from "../seated.ts";
import type { Pool } from "./water.ts";

// WHAT EVERY SCENE OF THE TEAM'S DAY IS MADE OF (see planeScene.ts,
// lockerScene.ts): its men round a loop of a minute - each one doing a few
// things over and over, sat or stood, now and then walking somewhere and
// back - and its cameras round the same loop, shot after shot; its coaches;
// the team's colors made into a room's.

// (A minute: as long as a look at the court runs before it starts again -
// see Court3D's preview.)
export const DAY_LOOP = 60_000;
// How long it runs (it goes round): as long as anybody looks at it.
export const DAY_MS = 6 * 60 * 60 * 1000;

export type Staged = Pick<
	Authored,
	| "show"
	| "ms"
	| "moment"
	| "aim"
	| "crew"
	| "cast"
	| "castAt"
	| "seats"
	| "house"
> & {
	seated: number[];
	// Not the team's own there (the press, a hotel's clerk): how its last game
	// went is nothing to them (see mood.ts dayMood).
	strangers?: (pid: number) => boolean;
	// In a cold tub: no shirt on, and the water over him (see water.ts).
	bare?: number[];
	water?: Pool[];
};

// ---- the team's colors ----------------------------------------------------

export const hex = (c: string): string => {
	const m = /^#([\da-f]{6})$/i.exec(c);
	if (m) {
		return c.toLowerCase();
	}
	const r = /rgba?\(\s*([\d.]+)\s*,\s*([\d.]+)\s*,\s*([\d.]+)/i.exec(c);
	if (r) {
		return `#${[r[1], r[2], r[3]]
			.map((v) =>
				Math.max(0, Math.min(255, Math.round(Number(v))))
					.toString(16)
					.padStart(2, "0"),
			)
			.join("")}`;
	}
	const s = /^#([\da-f]{3})$/i.exec(c);
	if (s) {
		return `#${[...s[1]!].map((v) => v + v).join("")}`.toLowerCase();
	}
	return "#808080";
};
const rgbOf = (c: string) => {
	const h = hex(c);
	return [1, 3, 5].map((i) => Number.parseInt(h.slice(i, i + 2), 16)) as [
		number,
		number,
		number,
	];
};
export const saturation = (c: string) => {
	const [r, g, b] = rgbOf(c);
	const hi = Math.max(r, g, b);
	const lo = Math.min(r, g, b);
	return hi === 0 ? 0 : (hi - lo) / hi;
};
export const NO_COLORS: [string, string, string] = [
	"#1d2a3a",
	"#c4ced4",
	"#1d2a3a",
];
export const colorsOf = (colors: [string, string, string] | undefined) =>
	(colors ?? NO_COLORS).map(hex);
// Its colors, darkest first.
export const byDark = (colors: [string, string, string] | undefined) =>
	colorsOf(colors).toSorted((a, b) => lightness(a) - lightness(b));
// Its main color, if that is a color - or its most colorful.
export const vividOf = (colors: [string, string, string] | undefined) => {
	const cs = colorsOf(colors);
	return saturation(cs[0]!) >= 0.35 && lightness(cs[0]!) > 0.05
		? cs[0]!
		: cs.toSorted((a, b) => saturation(b) - saturation(a))[0]!;
};
// A light in its color (a cove, an LED strip): its most colorful, a little
// toward white - a light's, not a paint's; a cool white for a team in
// grays.
export const glowOf = (colors: [string, string, string] | undefined) => {
	const vivid = vividOf(colors);
	return saturation(vivid) < 0.25 ? "#bcd2ff" : hex(shade(vivid, 0.3));
};

// Leather in its colors (a seat's, a cushion's): its darkest that is a
// color at all (navy, not white) - charcoal, not black; never lighter than
// a seat ever is (white, yellow leather).
export const leatherOf = (colors: [string, string, string] | undefined) => {
	const seat = byDark(colors)[0]!;
	if (lightness(seat) < 0.05) {
		return "#2b2c31";
	}
	if (lightness(seat) > 0.42) {
		return hex(shade(seat, -0.55));
	}
	if (lightness(seat) > 0.22) {
		return hex(shade(seat, -0.25));
	}
	return seat;
};

// A color as cloth or carpet has it: some of the way to the gray as light
// as it.
export const muted = (c: string, k: number) => {
	const [r, g, b] = rgbOf(c);
	const gray = 0.2126 * r + 0.7152 * g + 0.0722 * b;
	return hex(
		`rgb(${r + (gray - r) * k}, ${g + (gray - g) * k}, ${b + (gray - b) * k})`,
	);
};

// Its logo on a square, in the middle of it (a headrest's, a carpet's).
export const logoSquare = (
	logo: PicCanvas | undefined,
	n = 256,
	fill = 0.92,
): PicCanvas | undefined => {
	if (!logo || !canvasHere()) {
		return undefined;
	}
	const c = makeCanvas();
	c.width = n;
	c.height = n;
	const g = pen2d(c);
	if (!g) {
		return undefined;
	}
	const k = (n * fill) / Math.max(logo.width, logo.height);
	const w = logo.width * k;
	const h = logo.height * k;
	g.drawImage(logo, (n - w) / 2, (n - h) / 2, w, h);
	return c;
};

// ---- the men round the loop -----------------------------------------------

export const smooth = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};

// His beats in one go round the loop (each the same at its start as at its
// end, so it runs on round without a jump): what he does for how long,
// stood or sat in one place.
export const loopBeats = (
	at: { x: number; y: number },
	yaw: number,
	steps: [AnimName, number][],
	// (With his hands on somebody all the while: see Beat.)
	tends?: Beat["tends"],
): Beat[] => {
	const total = steps.reduce((s, [, ms]) => s + ms, 0);
	const k = DAY_LOOP / total;
	let t = 0;
	return steps.map(([anim, ms]) => {
		const b: Beat = {
			t0: t,
			t1: t + ms * k,
			at,
			yaw,
			anim,
			...(tends ? { tends } : {}),
		};
		t += ms * k;
		return b;
	});
};

// ---- on his way across a room ------------------------------------------------

// At a stroll (feet a second).
export const STROLL = 3.6;
// A piece of it: from there - to there, walked - so many seconds.
export type Leg = {
	from: Pt;
	to?: Pt;
	s: number;
	anim: AnimName;
	yaw: number;
};
// (Its corners cut, and cut again: he turns through them, not at them.)
const rounded = (path: Pt[], times = 3): Pt[] => {
	let pts = path;
	for (let k = 0; k < times; k++) {
		const next: Pt[] = [pts[0]!];
		for (let i = 0; i + 1 < pts.length; i++) {
			const a = pts[i]!;
			const b = pts[i + 1]!;
			if (i > 0) {
				next.push({ x: a.x + (b.x - a.x) * 0.25, y: a.y + (b.y - a.y) * 0.25 });
			}
			if (i + 2 < pts.length) {
				next.push({ x: a.x + (b.x - a.x) * 0.75, y: a.y + (b.y - a.y) * 0.75 });
			}
		}
		next.push(pts.at(-1)!);
		pts = next;
	}
	return pts;
};
// Along a path: turned to face down it first (a moment, stood), then each
// piece of it walked.
export const legsOf = (path: Pt[], idle: AnimName): Leg[] => {
	const pts = rounded(path);
	return [
		{
			from: pts[0]!,
			s: 0.5,
			anim: idle,
			yaw: Math.atan2(pts[1]!.y - pts[0]!.y, pts[1]!.x - pts[0]!.x),
		},
		...pts.slice(1).map((to, k): Leg => {
			const from = pts[k]!;
			return {
				from,
				to,
				s: Math.hypot(to.x - from.x, to.y - from.y) / STROLL,
				anim: "walk",
				yaw: 0,
			};
		}),
	];
};
// Between walks: stood in one place this many seconds, doing these by turns
// (each as long as its share).
export const holds = (
	at: Pt,
	yaw: number,
	seconds: number,
	steps: [AnimName, number][],
): Leg[] => {
	const all = steps.reduce((a, [, k]) => a + k, 0);
	return steps.map(([anim, k]) => ({
		from: at,
		s: (Math.max(1, seconds) * k) / all,
		anim,
		yaw,
	}));
};
// His beats once round the loop, all of it filled.
export const walkBeats = (legs: Leg[]): Beat[] => {
	const total = legs.reduce((a, l) => a + l.s, 0);
	let t = 0;
	return legs.map((l) => {
		const ms = (l.s / total) * DAY_LOOP;
		const b: Beat = {
			t0: t,
			t1: t + ms,
			at: l.from,
			...(l.to ? { to: l.to } : {}),
			yaw: l.yaw,
			anim: l.anim,
		};
		t += ms;
		return b;
	});
};

// A man in the scene: his beats, what he does most (what his hips' height
// sat is taken from), and how high his hips are sat - none, stood.
export type Placed = {
	pid: number;
	beats: Beat[];
	anim: AnimName;
	hips?: number;
	// A white towel round his neck (see gpu/scene.ts).
	towel?: boolean;
	// Sat up high - on a table, his legs hanging: his hips lifted as high
	// as `hips` has them.
	high?: true;
	// The floor his chair is on, for one the scene says the height of (see
	// assemble's `seats`): in place of `hips`.
	floor?: number;
};

// THE COACHES: the head coach (his own face, as at his games - see crewFor)
// and his assistants, in the team's quarter-zips (or what `outfit` has
// them in).
export const coachesOf = (
	team: {
		region?: string;
		name?: string;
		abbrev?: string;
		colors?: [string, string, string];
	},
	assistants: number,
	outfit: Outfit = { sleeves: "long", trousers: true },
): CrewMember[] => {
	const key = `${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;
	const c0 = team.colors?.[0] ?? "#2d3a55";
	const c1 = team.colors?.[1] ?? "#c9b26b";
	const pick = makeCourtRng(`coaches|${key}`);
	const zip = () =>
		dress(
			lightness(c0) > 0.6 ? "#23262d" : hex(shade(c0, -0.12)),
			["#23252b", "#2b2e35", "#3c3f46"][Math.floor(pick() * 3)]!,
			outfit,
			"#141416",
			c1,
		);
	const cr = makeCourtRng(`coach|${key}`);
	return [
		{
			pid: -11,
			role: "coach",
			team: 1,
			hgt: 70 + cr() * 8,
			weight: 180 + cr() * 60,
			face: faceFor(`coach|${key}`, cr() < 0.12),
			dress: zip(),
		},
		...Array.from({ length: assistants }, (_, k): CrewMember => {
			const r = makeCourtRng(`assistant|${key}|${k}`);
			return {
				pid: -61 - k,
				role: "staff",
				team: 1,
				hgt: 69 + r() * 9,
				weight: 175 + r() * 60,
				face: faceFor(`assistant|${key}|${k}`, r() < 0.1),
				dress: zip(),
			};
		}),
	];
};

// ---- the cameras ----------------------------------------------------------

// A shot: how long, and the camera over it (u from 0 to 1, eased).
export type { Take } from "../camerawork.ts";
export type Shot = { ms: number; cam: (u: number) => Cam };
// From one place to another, looking at one thing, closing in (or out).
export const across =
	(from: Pt3, to: Pt3, look: Pt3, w0: number, w1: number) =>
	(u: number): Cam => ({
		at: mix3(from, to, u),
		look,
		width: w0 + (w1 - w0) * u,
	});
// The picture's own timeline: nothing in it but how long it runs (the men
// and the cameras are the scene's - see Authored).
export const emptyTimeline = (): CourtTimeline => stillTimeline(DAY_MS);

// Who a camera goes in close on (see camerawork.ts): the players first, then
// the coach; anybody else of the team's now and then; nobody only there to
// fill the room.
export const worthOf = (cast: readonly CrewMember[]) => {
	const of = new Map(
		cast.map((m) => [m.pid, m.extra ? 0 : m.role === "coach" ? 0.8 : 0.35]),
	);
	return (pid: number) => (pid >= 0 ? 1 : (of.get(pid) ?? 0));
};

// ---- all of it ------------------------------------------------------------

export const assemble = ({
	placed,
	cast,
	shots,
	walls,
	seats,
}: {
	placed: Placed[];
	cast: CrewMember[];
	shots: Take[];
	// The room they are in: nothing of it in front of a man a camera is in
	// close on (see camerawork.ts).
	walls?: Walls;
	// Its chairs, and the tables they are up to (see seated.ts).
	seats?: Staged["seats"];
}): Staged => {
	// How high each man sits: his hips at the seat's, the same whatever he
	// does in it (from what he does most) - his feet on the floor under it,
	// a tall man's knees up higher (see poses.ts onFloorSat).
	const lifts = new Map<number, number>();
	const liftOf = (s: Placed, body: Body) => {
		if (s.hips === undefined) {
			return s.floor ?? 0;
		}
		let z = lifts.get(s.pid);
		if (z === undefined) {
			const pelvis = skeleton(body, poseAt(s.anim, 0)).pelvis.u;
			z = Math.max(
				-0.45,
				s.high ? s.hips - pelvis : Math.min(0.35, s.hips - pelvis),
			);
			lifts.set(s.pid, z);
		}
		return z;
	};
	const castBody = new Map(cast.map((m) => [m.pid, crewBody(m)]));
	const stateOf = (s: Placed, t: number, body: Body): PlayerState => {
		const z = liftOf(s, body);
		return castState(s.pid, s.beats, t % DAY_LOOP, () => z);
	};

	// (The cameras round the same loop as the men: each man as he is - as he
	// was last drawn, or of a player's usual build till he has been.)
	const bodies = new Map<number, Body>();
	const usual = bodyOf(78, 215);
	const worth = worthOf(cast);
	const cameraAt = filmed(
		shots,
		DAY_LOOP,
		(t) =>
			placed.map((s) => {
				const body = castBody.get(s.pid) ?? bodies.get(s.pid) ?? usual;
				const st = stateOf(s, t, body);
				const sat = seats?.(st.x, st.y);
				return seenOf(
					sat ? { ...st, z: st.z + upOnSeat(st, body, sat) } : st,
					body,
					worth(s.pid),
				);
			}),
		walls,
	);
	const tl = emptyTimeline();
	const men = placed.filter((s) => s.pid >= 0);
	const crewPlaced = placed.filter((s) => s.pid < 0);
	return {
		show: { tl, parts: [tl] },
		ms: DAY_MS,
		moment: (time, bodyFor) => ({
			t: time,
			players: men.map((s) => {
				const body = bodyFor(s.pid);
				bodies.set(s.pid, body);
				const st = stateOf(s, time, body);
				return withBody(s.towel ? { ...st, towel: true } : st, body);
			}),
			ball: NO_BALL,
		}),
		aim: (time, narrow) => shotOf(cameraAt(time, narrow)),
		crew: () => false,
		cast,
		castAt: (time) =>
			crewPlaced.map((s) => stateOf(s, time, castBody.get(s.pid)!)),
		seated: men.map((s) => s.pid),
		...(seats ? { seats } : {}),
	};
};
