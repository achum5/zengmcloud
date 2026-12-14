import { canvasHere, type PicCanvas, makeCanvas, pen2d } from "../canvases.ts";
import { makeCourtRng } from "../../courtRng.ts";
import type { Authored } from "../authored.ts";
import { crewBody, dress, faceFor, type CrewMember } from "../crew.ts";
import type { CourtTimeline } from "../director.ts";
import {
	castState,
	mix3,
	NO_BALL,
	shotOf,
	type Beat,
	type Cam,
} from "../draftStage.ts";
import { withBody, type PlayerState } from "../evaluate.ts";
import { lightness, shade, type Outfit } from "../figure.ts";
import type { Pt3 } from "../geometry.ts";
import { poseAt, skeleton, type AnimName, type Body } from "../poses.ts";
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
	"show" | "ms" | "moment" | "aim" | "crew" | "cast" | "castAt"
> & {
	seated: number[];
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
): Beat[] => {
	const total = steps.reduce((s, [, ms]) => s + ms, 0);
	const k = DAY_LOOP / total;
	let t = 0;
	return steps.map(([anim, ms]) => {
		const b: Beat = { t0: t, t1: t + ms * k, at, yaw, anim };
		t += ms * k;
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
export type Shot = { ms: number; cam: (u: number) => Cam };
// From one place to another, looking at one thing, closing in (or out).
export const across =
	(from: Pt3, to: Pt3, look: Pt3, w0: number, w1: number) =>
	(u: number): Cam => ({
		at: mix3(from, to, u),
		look,
		width: w0 + (w1 - w0) * u,
	});
// (A narrow picture - 4:3 on a phone - in a little closer.)
const NARROW = 0.82;
// The shots one after the other, round and round: where the camera is at a
// time.
export const cameraLoop = (shots: Shot[]) => {
	const starts: number[] = [];
	let loopMs = 0;
	for (const s of shots) {
		starts.push(loopMs);
		loopMs += s.ms;
	}
	return (time: number, narrow: boolean): Cam => {
		const u0 = time % loopMs;
		let i = starts.findLastIndex((t0) => u0 >= t0);
		i = Math.max(0, i);
		const shot = shots[i]!;
		const cam = shot.cam(smooth((u0 - starts[i]!) / shot.ms));
		return narrow ? { ...cam, width: cam.width * NARROW } : cam;
	};
};
// The picture's own timeline: nothing in it but how long it runs (the men
// and the cameras are the scene's - see Authored).
export const emptyTimeline = (): CourtTimeline => ({
	tracks: new Map(),
	ball: [],
	fx: [],
	beats: [],
	poss: [[0, 1]],
	cuts: [],
	shots: [],
	tension: [],
	fast: [],
	warmup: true,
	end: DAY_MS,
});

// ---- a clear picture ------------------------------------------------------

// A shot that may be taken from more than one place: from the first of them
// nobody is in the way of (see clearest).
export type Take = { ms: number; cam: Shot["cam"] | Shot["cam"][] };

// How high a man is, stood and sat: the top of his head.
export const STOOD = 6.4;
const SAT = 4.5;
// (Sat up on something high: his head this much over his hips.)
const SAT_HEAD = 2.7;
export type Stood = { x: number; y: number; top: number };
const menAt = (placed: Placed[], t: number): Stood[] =>
	placed.map((s) => {
		const st = castState(s.pid, s.beats, t % DAY_LOOP, () => 0);
		return {
			x: st.x,
			y: st.y,
			// (Sat up high, his head as much higher.)
			top: s.hips === undefined ? STOOD : s.high ? s.hips + SAT_HEAD : SAT,
		};
	});

// HOW MUCH A MAN IS IN THE WAY OF A CAMERA: not at all, unless he is in its
// picture, a good deal nearer than what it looks at, and so near that he
// hardly fits in it, head to foot - the less of him fits, and the nearer
// the middle of it he is, the more. (This much of the way to what it looks
// at; the picture this many times as high as he is, or less; a man this
// far across, his shoulders; at its edge, this much of what he is in the
// middle of it.)
const NEARER = 0.6;
const FITS = 1.25;
const ACROSS = 0.9;
const EDGE = 0.5;
// (A picture this much as high as it is wide - 16:9.)
const HIGH = 0.5625;
const inTheWay = (cam: Cam, men: Stood[]) => {
	const d = {
		x: cam.look.x - cam.at.x,
		y: cam.look.y - cam.at.y,
		z: cam.look.z - cam.at.z,
	};
	const far = Math.hypot(d.x, d.y, d.z) || 1;
	const f = { x: d.x / far, y: d.y / far, z: d.z / far };
	const flat = Math.hypot(f.x, f.y) || 1;
	const r = { x: -f.y / flat, y: f.x / flat };
	// (Up the picture: square to both.)
	const u = { x: -f.z * r.y, y: f.z * r.x, z: f.x * r.y - f.y * r.x };
	let worst = 0;
	for (const m of men) {
		const x = m.x - cam.at.x;
		const y = m.y - cam.at.y;
		for (let h = 0.5; h < m.top + 0.5; h += 1) {
			const z = Math.min(h, m.top) - cam.at.z;
			const depth = x * f.x + y * f.y + z * f.z;
			if (depth < 0.3 || depth > NEARER * far) {
				continue;
			}
			const w = (cam.width * depth) / far;
			const fits = (w * HIGH) / m.top;
			const side = Math.abs(x * r.x + y * r.y);
			if (
				fits < FITS &&
				side < w / 2 + ACROSS &&
				Math.abs(x * u.x + y * u.y + z * u.z) < w * 0.32 + ACROSS
			) {
				const mid = 1 - (1 - EDGE) * Math.min(1, side / (w / 2));
				worst = Math.max(worst, Math.min(1, FITS - fits) * mid);
			}
		}
	}
	return worst;
};

// Of the places a shot may be taken from, the one with the least in its way
// over the time it is on (all through it, and at its worst: a man walking
// past the lens counts, however quickly) - the first of them, as good as
// tied. (`menAt`: where everybody is at a time.)
const LOOKS = 25;
const TIED = 0.03;
export const clearest = (
	cams: Shot["cam"][],
	t0: number,
	ms: number,
	menAt: (t: number) => Stood[],
): Shot["cam"] => {
	if (cams.length < 2) {
		return cams[0]!;
	}
	const sums = cams.map(() => 0);
	const worst = cams.map(() => 0);
	for (let k = 0; k < LOOKS; k++) {
		const u = k / (LOOKS - 1);
		const men = menAt(t0 + u * ms);
		cams.forEach((cam, i) => {
			const way = inTheWay(cam(smooth(u)), men);
			sums[i]! += way / LOOKS;
			worst[i] = Math.max(worst[i]!, way);
		});
	}
	const score = sums.map((s, i) => s + worst[i]!);
	let best = 0;
	score.forEach((s, i) => {
		if (s < score[best]! - TIED) {
			best = i;
		}
	});
	return cams[best]!;
};
// The shots one after the other, each from the clearest of its places:
// fitted to a loop this long, so each comes on with everybody where they
// were the last time it did.
export const takesOf = (
	takes: Take[],
	loopMs: number,
	menAt: (t: number) => Stood[],
): Shot[] => {
	const fit = loopMs / takes.reduce((a, s) => a + s.ms, 0);
	let t0 = 0;
	return takes.map(({ ms, cam }): Shot => {
		const shot = {
			ms: ms * fit,
			cam: Array.isArray(cam) ? clearest(cam, t0, ms * fit, menAt) : cam,
		};
		t0 += shot.ms;
		return shot;
	});
};

// ---- all of it ------------------------------------------------------------

export const assemble = ({
	placed,
	cast,
	shots,
}: {
	placed: Placed[];
	cast: CrewMember[];
	shots: Take[];
}): Staged => {
	// How high each man sits: his hips at the seat's, the same whatever he
	// does in it (from what he does most).
	const lifts = new Map<number, number>();
	const liftOf = (s: Placed, body: Body) => {
		if (s.hips === undefined) {
			return 0;
		}
		let z = lifts.get(s.pid);
		if (z === undefined) {
			const pelvis = skeleton(body, poseAt(s.anim, 0)).pelvis.u;
			z = Math.max(
				-0.2,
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

	// (The cameras round the same loop as the men.)
	const cameraAt = cameraLoop(
		takesOf(shots, DAY_LOOP, (t) => menAt(placed, t)),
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
	};
};
