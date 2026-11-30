import type { Race } from "../../../../../common/types.ts";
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
import { lightness, shade, type Look } from "../figure.ts";
import type { Pt3 } from "../geometry.ts";
import { poseAt, skeleton, type AnimName, type Body } from "../poses.ts";
import { pressFitOf, pressLook } from "../pressDress.ts";
import type { RoomLook, RoomSeat } from "./room.ts";

// THE TEAM ON ITS PLANE, AT NIGHT (see room.ts for the cabin, plane.py for
// how it was built, TeamDayStage.tsx for the page): the coaches round one
// club table up front, a card game at the other, the rest of them spread
// out down the rows a man to a pair of seats - at the window, asleep, on
// their phones, back in their seats. The cameras down the aisle and round
// the cabin, round and round. The same team on the same day is sat the same
// way every time it is looked at.

// (A minute: as long as a look at the court runs before it starts again -
// see Court3D's preview.)
export const PLANE_LOOP = 60_000;
// How long it runs (it goes round): as long as anybody looks at it.
const PLANE_MS = 6 * 60 * 60 * 1000;

// The cabin's own measures (as plane.py's are): its front, its partition,
// the club tables' seats and the table between them.
const PART = 34;
const TABLE_X = 5.95;
const TABLE_Y = 3.1;
// The rows' seats with their reading lights on (see plane.py READING).
const READING = [
	[14, -4.12],
	[24, 4.12],
] as const;
// Where his hips go on a seat: so far in front of the middle of its pan
// (its back is behind), and how high his hips are over the floor sat in it
// (the pan's top, and a little more - sat into its cushion).
const HIPS_ON = -0.15;
const HIPS_UP = 1.8;

export type PlanePlayer = {
	pid: number;
	age: number;
	ovr: number;
	hurt?: boolean;
	race?: Race;
};
export type PlaneTeam = {
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
};

type Sat = {
	pid: number;
	seat: RoomSeat;
	beats: Beat[];
	// What he is doing most of the time: what his hips' height is taken
	// from.
	anim: AnimName;
	cards?: boolean;
	coach?: boolean;
};

const hex = (c: string): string => {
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
const saturation = (c: string) => {
	const [r, g, b] = rgbOf(c);
	const hi = Math.max(r, g, b);
	const lo = Math.min(r, g, b);
	return hi === 0 ? 0 : (hi - lo) / hi;
};

// THE CABIN IN A TEAM'S COLORS: its seats' leather the darkest of its
// colors that is a color at all (navy, not white), stitched in its
// lightest; the cove's light its most colorful, brightened; its logo on the
// headrests (on a square, its middle the logo's).
export const planeLook = (
	colors: [string, string, string] | undefined,
	logo: HTMLCanvasElement | undefined,
): RoomLook => {
	const cs = (colors ?? ["#1d2a3a", "#c4ced4", "#1d2a3a"]).map(hex);
	const byDark = cs.toSorted((a, b) => lightness(a) - lightness(b));
	// (A seat in white or yellow leather is a strange seat: never lighter
	// than this.)
	let seat = byDark[0]!;
	// (Nor black: charcoal leather.)
	if (lightness(seat) < 0.05) {
		seat = "#2b2c31";
	} else if (lightness(seat) > 0.42) {
		seat = hex(shade(seat, -0.55));
	} else if (lightness(seat) > 0.22) {
		seat = hex(shade(seat, -0.25));
	}
	const stitch = byDark.at(-1)!;
	// (Its main color, if that is a color - or its most colorful: grays, a
	// cool white. A little toward white: a light's, not a paint's.)
	const vivid =
		saturation(cs[0]!) >= 0.35 && lightness(cs[0]!) > 0.05
			? cs[0]!
			: cs.toSorted((a, b) => saturation(b) - saturation(a))[0]!;
	const cove = saturation(vivid) < 0.25 ? "#bcd2ff" : hex(shade(vivid, 0.3));
	const look: RoomLook = {
		colors: {
			seat,
			seatDark: hex(shade(seat, -0.35)),
			stitch: lightness(stitch) - lightness(seat) < 0.25 ? "#d8dadc" : stitch,
			logo: seat,
			bag: hex(shade(seat, -0.2)),
			pillow: "#f0efeb",
		},
		cove,
	};
	if (logo) {
		const n = 256;
		const c = document.createElement("canvas");
		c.width = n;
		c.height = n;
		const g = c.getContext("2d");
		if (g) {
			const k = (n * 0.92) / Math.max(logo.width, logo.height);
			const w = logo.width * k;
			const h = logo.height * k;
			g.drawImage(logo, (n - w) / 2, (n - h) / 2, w, h);
			look.logo = c;
		}
	}
	return look;
};

// WHAT HE WEARS ON IT: the team's own travel sweats (its logo on the chest
// - see sculpt.ts jerseySheet, a warm-up top's) or his own clothes, never a
// suit (that's for the walk in, not the flight); hurt, his own.
const SUITED = new Set(["suitTie", "suitOpen"]);
export const planeDress = (
	pid: number,
	seed: string,
	colors: [string, string, string] | undefined,
	hurt: boolean,
	look: Look,
): Look => {
	const rng = makeCourtRng(`plane|dress|${seed}|${pid}`);
	const teamSweats = !hurt && rng() < 0.45;
	let eid = Math.floor(rng() * 100_000);
	for (
		let k = 0;
		k < 8 && SUITED.has(pressFitOf(pid, eid, look.skin).kind);
		k++
	) {
		eid += 1;
	}
	const own = pressLook(pid, eid, look);
	if (!teamSweats) {
		return own;
	}
	const c = (colors ?? ["#1d2a3a", "#c4ced4", "#1d2a3a"]).map(hex);
	const dark = c.toSorted((a, b) => lightness(a) - lightness(b))[0]!;
	// (A black team's sweats are as often its heather gray.)
	const top =
		lightness(dark) > 0.45
			? "#1e2026"
			: lightness(dark) < 0.05
				? rng() < 0.5
					? "#4b4d53"
					: "#141417"
				: rng() < 0.7
					? dark
					: hex(shade(dark, -0.3));
	const pants = rng() < 0.6 ? top : "#1b1c20";
	return {
		...own,
		kit: {
			...own.kit,
			jersey: top,
			trim: top,
			number: top,
			numberEdge: top,
			shorts: pants,
			stripe: pants,
			sock: pants,
		},
		gear: { ...own.gear!, tights: { legs: "RL", color: pants }, sock: pants },
		outfit: { sleeves: "long", plain: true, trousers: true },
		...(look.crest ? { crest: look.crest } : {}),
		wordmark: look.wordmark,
	};
};

const smooth = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};

// His beats in one go round the loop (each the same at its start as at its
// end, so it runs on round without a jump): what he does for how long.
const loopBeats = (
	at: { x: number; y: number },
	yaw: number,
	steps: [AnimName, number][],
): Beat[] => {
	const total = steps.reduce((s, [, ms]) => s + ms, 0);
	const k = PLANE_LOOP / total;
	let t = 0;
	return steps.map(([anim, ms]) => {
		const b: Beat = { t0: t, t1: t + ms * k, at, yaw, anim };
		t += ms * k;
		return b;
	});
};

// Where his hips go in a seat.
const hipsIn = (s: RoomSeat) => ({
	x: s.x + Math.cos(s.angle) * HIPS_ON,
	y: s.y + Math.sin(s.angle) * HIPS_ON,
});

// Which rows are sat in first (see the seating).
const rowFirst = (x: number) =>
	x > PART - 6 && x < PART ? 3 : x > PART ? 2 : x < 16 ? 1 : 0;

// What a man in a row does on a night flight: asleep, his phone, back in
// his seat looking down the cabin.
const ROW_ANIMS: [AnimName, number][] = [
	["planeSleep", 0.4],
	["planePhone", 0.32],
	["planeRest", 0.28],
];

export const stagePlane = ({
	seats,
	players,
	team,
	seed,
}: {
	seats: RoomSeat[];
	players: PlanePlayer[];
	team: PlaneTeam;
	// (The team and the day: the same seats for both, every time.)
	seed: string;
}): Pick<
	Authored,
	"show" | "ms" | "moment" | "aim" | "crew" | "cast" | "castAt"
> & { seated: number[] } => {
	const rng = makeCourtRng(`plane|${seed}`);
	const pick = <T>(of: readonly T[]) =>
		of[Math.min(of.length - 1, Math.floor(rng() * of.length))]!;
	const club = seats.filter((s) => s.kind === "club");
	// The card game's table, and the coaches' (on its other side).
	const cardSide = rng() < 0.5 ? -1 : 1;
	const cardSeats = club.filter((s) => Math.sign(s.y) === cardSide);
	const coachSeats = club
		.filter((s) => Math.sign(s.y) !== cardSide)
		// (The head coach facing back down the cabin, by the window.)
		.toSorted(
			(a, b) =>
				Math.cos(a.angle) - Math.cos(b.angle) || Math.abs(b.y) - Math.abs(a.y),
		);

	// THE COACHES: the head coach (his own face, as at his games - see
	// crewFor) and two of his assistants, in the team's quarter-zips.
	const key = `${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;
	const c0 = team.colors?.[0] ?? "#2d3a55";
	const c1 = team.colors?.[1] ?? "#c9b26b";
	const zip = () =>
		dress(
			lightness(c0) > 0.6 ? "#23262d" : hex(shade(c0, -0.12)),
			pick(["#23252b", "#2b2e35", "#3c3f46"]),
			{ sleeves: "long", trousers: true },
			"#141416",
			c1,
		);
	const cr = makeCourtRng(`coach|${key}`);
	const cast: CrewMember[] = [
		{
			pid: -11,
			role: "coach",
			team: 1,
			hgt: 70 + cr() * 8,
			weight: 180 + cr() * 60,
			face: faceFor(`coach|${key}`, cr() < 0.12),
			dress: zip(),
		},
		...[0, 1].map((k): CrewMember => {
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

	const sat: Sat[] = [];
	// At their table, going over the film (heads down), talking it over.
	cast.forEach((m, k) => {
		const seat = coachSeats[k];
		if (!seat) {
			return;
		}
		const steps: [AnimName, number][] =
			k === 0
				? [
						["planePhone", 7000],
						["sitTalk", 5000],
						["tableSit", 4000],
						["sitListen", 6000],
						["planePhone", 5000],
					]
				: [
						["sitListen", 6000],
						["planePhone", 6000],
						["sitTalk", 4000],
						["tableSit", 5000],
						["sitListen", 6000],
					];
		sat.push({
			pid: m.pid,
			seat,
			beats: loopBeats(hipsIn(seat), seat.angle, steps),
			anim: "tableSit",
			coach: true,
		});
	});

	// THE CARD GAME: the old heads (the oldest four - or three, the fourth
	// seat empty, on a team that young).
	const byAge = players
		.filter((p) => !p.hurt)
		.toSorted((a, b) => b.age - a.age || b.ovr - a.ovr);
	const dealt = byAge.slice(0, byAge.length >= 12 ? 4 : 3);
	// (Their cards in their hands over the table, mostly; a word now and
	// then, a laugh.)
	const cardAnims: AnimName[][] = [
		["planeCards", "sitLaugh", "planeCards", "sitTalk", "planeCards"],
		["planeCards", "planeCards", "sitSmile", "planeCards"],
		["planeCards", "sitTalk", "planeCards", "sitLaugh", "planeCards"],
		["planeCards", "sitSmile", "planeCards", "planeCards"],
	];
	dealt.forEach((p, k) => {
		const seat = cardSeats[k];
		if (!seat) {
			return;
		}
		const anims = cardAnims[k]!;
		const steps: [AnimName, number][] = anims.map((a) => [
			a,
			a === "sitLaugh" || a === "sitSmile" || a === "sitTalk"
				? 3000
				: 5000 + rng() * 4000,
		]);
		// (Round to the same at the end as the start.)
		steps.push([anims[0]!, 2000]);
		sat.push({
			pid: p.pid,
			seat,
			beats: loopBeats(hipsIn(seat), seat.angle, steps),
			anim: "tableSit",
			cards: true,
		});
	});

	// THE REST down the rows: a man to a pair of seats, at the window if he
	// can be, the front of the cabin first; then the rest of the seats.
	const rows = seats.filter((s) => s.kind !== "club");
	const pairs = new Map<string, RoomSeat[]>();
	for (const s of rows) {
		const k = `${s.x.toFixed(1)}|${Math.sign(s.y)}`;
		pairs.set(k, [...(pairs.get(k) ?? []), s]);
	}
	const order = [...pairs.values()]
		// (The middle rows of the front cabin first, then its first, then
		// the back cabin's, the last row before the partition last of all:
		// the cameras look over the first and the last.)
		.map((ss) => ({
			ss,
			r: rng() + rowFirst(ss[0]!.x),
		}))
		.toSorted((a, b) => a.r - b.r)
		.map(({ ss }) =>
			ss
				.filter((s) => s.kind === "row")
				.toSorted((a, b) => Math.abs(b.y) - Math.abs(a.y)),
		)
		.filter((ss) => ss.length > 0);
	const rest = players.filter((p) => !dealt.includes(p));
	const free = [
		...order.map((ss) => ss[0]!),
		...order.flatMap((ss) => ss.slice(1)),
	];
	const placed = rest.flatMap((p, k) => {
		const seat = free[k];
		if (!seat) {
			return [];
		}
		let roll = rng();
		let anim: AnimName = "planeRest";
		for (const [a, n] of ROW_ANIMS) {
			roll -= n;
			if (roll < 0) {
				anim = a;
				break;
			}
		}
		return [{ p, seat, anim }];
	});
	// (Somebody asleep at a window up front, always - for the camera.)
	const upFront = (seat: RoomSeat) => seat.x < PART - 6 && Math.abs(seat.y) > 3;
	if (!placed.some((m) => m.anim === "planeSleep" && upFront(m.seat))) {
		const m = placed.find((m) => upFront(m.seat));
		if (m) {
			m.anim = "planeSleep";
		}
	}
	for (const { p, seat, anim } of placed) {
		// (Now and then, out of it a while and back: a stretch, a look up.)
		const steps: [AnimName, number][] =
			anim === "planeSleep"
				? [[anim, 1]]
				: anim === "planePhone"
					? [
							[anim, 14_000 + rng() * 8000],
							["planeRest", 6000],
							[anim, 8000],
						]
					: [
							[anim, 12_000],
							["planePhone", 9000 + rng() * 5000],
							[anim, 6000],
						];
		sat.push({
			pid: p.pid,
			seat,
			beats: loopBeats(hipsIn(seat), seat.angle, steps),
			anim,
		});
	}

	// How high each man sits: his hips at the seat's, the same whatever he
	// does in it (from what he does most).
	const lifts = new Map<number, number>();
	const liftOf = (s: Sat, body: Body) => {
		let z = lifts.get(s.pid);
		if (z === undefined) {
			const pelvis = skeleton(body, poseAt(s.anim, 0)).pelvis.u;
			z = Math.max(-0.2, Math.min(0.35, HIPS_UP - pelvis));
			lifts.set(s.pid, z);
		}
		return z;
	};
	const castBody = new Map(cast.map((m) => [m.pid, crewBody(m)]));
	const stateOf = (s: Sat, t: number, body: Body): PlayerState => {
		const z = liftOf(s, body);
		return castState(s.pid, s.beats, t % PLANE_LOOP, () => z);
	};

	// THE CAMERAS, round the loop: from the back of the front cabin over the
	// seats; in on the card game; across the aisle at a man asleep at the
	// window; from up front back down the aisle at all their faces; the
	// coaches.
	const card0 = sat.find((s) => s.cards);
	// (In close: a man at a window up front - under his reading light, if
	// one is on over him - or asleep there.)
	const lit = (seat: RoomSeat) =>
		READING.some(
			([x, y]) => Math.abs(seat.x - x) < 0.5 && Math.abs(seat.y - y) < 0.5,
		);
	const sleeper =
		sat.find((s) => !s.cards && !s.coach && lit(s.seat)) ??
		sat.find((s) => s.anim === "planeSleep" && upFront(s.seat)) ??
		sat.find((s) => !s.cards && !s.coach && s.seat.x < PART);
	const coach0 = sat.find((s) => s.coach);
	type Shot = { t0: number; t1: number; cam: (u: number) => Cam };
	const shots: Shot[] = [];
	let t = 0;
	const add = (ms: number, cam: (u: number) => Cam) => {
		shots.push({ t0: t, t1: t + ms, cam });
		t += ms;
	};
	const across =
		(from: Pt3, to: Pt3, look: Pt3, w0: number, w1: number) =>
		(u: number): Cam => ({
			at: mix3(from, to, u),
			look,
			width: w0 + (w1 - w0) * u,
		});
	// Over the seats from the back of the front cabin.
	add(
		13_000,
		across(
			{ x: 32.5, y: 0.6, z: 6.1 },
			{ x: 30.5, y: -0.3, z: 5.9 },
			{ x: 8, y: 0, z: 3.6 },
			15,
			13.5,
		),
	);
	if (card0) {
		// From the far side of the aisle, side on: the four of them.
		const y = Math.sign(card0.seat.y) * TABLE_Y;
		const away = -Math.sign(y);
		add(
			12_000,
			across(
				{ x: TABLE_X + 0.7, y: away * 0.9, z: 5.3 },
				{ x: TABLE_X - 0.5, y: away * 0.7, z: 5.2 },
				{ x: TABLE_X, y, z: 3.3 },
				9.8,
				9.0,
			),
		);
	}
	if (sleeper) {
		const s = sleeper.seat;
		const side = Math.sign(s.y);
		const f = Math.cos(s.angle);
		add(
			11_000,
			across(
				{ x: s.x + f * 3.4, y: -side * 0.7, z: 4.7 },
				{ x: s.x + f * 3.0, y: -side * 0.5, z: 4.6 },
				{ x: s.x - f * 0.2, y: s.y, z: 4.0 },
				5.2,
				4.5,
			),
		);
	}
	// From up front, back down the aisle: their faces.
	add(
		13_000,
		across(
			{ x: 10.2, y: 0.25, z: 6.0 },
			{ x: 11.6, y: -0.2, z: 5.9 },
			{ x: 32, y: 0, z: 3.6 },
			12.5,
			11.5,
		),
	);
	if (coach0) {
		const y = Math.sign(coach0.seat.y) * TABLE_Y;
		add(
			11_000,
			across(
				{ x: 0.6, y: -Math.sign(y) * 0.6, z: 5.0 },
				{ x: 1.2, y: -Math.sign(y) * 0.4, z: 4.9 },
				{ x: TABLE_X + 1, y, z: 3.2 },
				8.6,
				7.6,
			),
		);
	}
	const loopMs = t;
	const cameraAt = (time: number, narrow: boolean): Cam => {
		const u0 = time % loopMs;
		const shot = shots.find((s) => u0 < s.t1) ?? shots.at(-1)!;
		const cam = shot.cam(smooth((u0 - shot.t0) / (shot.t1 - shot.t0)));
		return narrow ? { ...cam, width: cam.width * 0.82 } : cam;
	};

	const tl: CourtTimeline = {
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
		end: PLANE_MS,
	};
	const men = sat.filter((s) => s.pid >= 0);
	const crewSat = sat.filter((s) => s.pid < 0);
	return {
		show: { tl, parts: [tl] },
		ms: PLANE_MS,
		moment: (time, bodyFor) => ({
			t: time,
			players: men.map((s) => {
				const body = bodyFor(s.pid);
				return withBody(stateOf(s, time, body), body);
			}),
			ball: NO_BALL,
		}),
		aim: (time, narrow) => shotOf(cameraAt(time, narrow)),
		crew: () => false,
		cast,
		castAt: (time) =>
			crewSat.map((s) => stateOf(s, time, castBody.get(s.pid)!)),
		seated: men.map((s) => s.pid),
	};
};
