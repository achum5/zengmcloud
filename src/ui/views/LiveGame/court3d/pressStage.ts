import type { Race } from "../../../../common/types.ts";
import { makeCourtRng } from "../courtRng.ts";
import type { Authored } from "./authored.ts";
import {
	filmed,
	held,
	lookFor,
	seenOf,
	settling,
	steady,
} from "./camerawork.ts";
import { coachDress, faceFor, inCloth, type CrewMember } from "./crewWho.ts";
import { crewBody } from "./crew.ts";
import type { CourtTimeline } from "./director.ts";
import {
	castState,
	NO_BALL,
	shotOf,
	type Beat,
	type Cam,
} from "./draftStage.ts";
import { bodyPoint, poseOf, withBody, type PlayerState } from "./evaluate.ts";
import type { Pt, Pt3 } from "./geometry.ts";
import { hungCorners } from "./hungHold.ts";
import { GOT_HIM, SIGNED, TRADED } from "./mood.ts";
import { bodyOf, skeleton, type AnimName, type Body } from "./poses.ts";
import { type Sat, upOnSeat } from "./seated.ts";
import { frontOffice } from "./teamDay/warRoomScene.ts";

// THE PRESS CONFERENCE THAT INTRODUCES HIM (see the worker's
// pressConference.ts for what it is made from, PressStage.tsx for the page,
// pressVenue.ts for the room's pictures, PressBroadcast.tsx for the graphics
// over it): a team showing off who it traded for or signed, in its press
// room - built in Blender (tools/team-day/press.py), drawn on the graphics
// card as the game is. The team's step-and-repeat across the back of a low
// stage; on it, for the pictures, him - and any others it got in the same
// move - stood in a row holding his new jersey out in front of him by its
// shoulders, its back to the cameras (his name and number), in his own
// clothes; the general manager and the coach either side of him, the owner
// too sometimes, a ball in their hands now and then; the photographers'
// flashes going off from the floor in front of the stage. And at the table,
// the microphones in front of them (or stood at the lectern), the general
// manager saying a few words and him answering.
//
// Nobody is there but them: the cameras are in front of the photographers
// and over the reporters' rows, as they are at a real one, so all there
// would ever be of the rest of the room is the backs of a few heads at the
// foot of a picture - three men in four the scene drew.
//
// No two the same (see PressTake): the order of it, who is up there with him
// and where, how he holds it up, the backdrop, which of its jerseys, the
// cameras - each picked from the move and the team, so it plays the same
// every time it is watched.

// ---- the room (feet: x across it, y from the wall behind the stage toward
// the back of the room, z up - as press.py builds it) ----------------------

// Its anchors (see press.py ANCHORS - the room's file has them too, and a
// test holds the two the same).
export const ROOM = {
	hx: 15.5,
	hy: 16,
	h: 11,
	// The stage: how high, half its width, how deep (from the back wall).
	rz: 0.67,
	rx: 12,
	rd: 8.5,
	// The table: where its middle is, how deep, how high its top.
	tgy: -10.4,
	td: 2.5,
	tz: 3.12,
	// The backdrop: where it stands, how wide, how tall.
	bgy: -15.1,
	bw: 22,
	bh: 8.6,
	// The lectern: where its middle is, how high.
	lgy: -11,
	lh: 3.4,
} as const;
// The chairs that can be at the table: one every SEAT_GAP feet - an odd
// number of them about the middle one, an even number either side of it -
// each a group of the room (see press.py), from CHAIR_GROUP, left to right;
// the tables (two or three at one, four, five or six), half their lengths,
// each a group from TABLE_GROUP; the lectern's.
export const SEAT_GAP = 3.1;
export const SEAT_XS = [
	-7.75, -6.2, -4.65, -3.1, -1.55, 0, 1.55, 3.1, 4.65, 6.2, 7.75,
] as const;
export const TABLES = [5.0, 6.6, 9.7] as const;
export const CHAIR_GROUP = 11;
export const TABLE_GROUP = 22;
export const LECTERN_GROUP = 25;
// The anchors as press.py writes them, in its order.
export const ANCHORS = [
	ROOM.hx,
	ROOM.hy,
	ROOM.h,
	ROOM.rz,
	ROOM.rx,
	ROOM.rd,
	ROOM.tgy,
	ROOM.td,
	ROOM.tz,
	ROOM.bgy,
	ROOM.bw,
	ROOM.bh,
	ROOM.lgy,
	ROOM.lh,
	CHAIR_GROUP,
	TABLE_GROUP,
	LECTERN_GROUP,
	...TABLES,
];

// The stage.
export const RISER = {
	x0: -ROOM.rx,
	x1: ROOM.rx,
	y0: -ROOM.hy,
	y1: -ROOM.hy + ROOM.rd,
	h: ROOM.rz,
};
// Where they stand for the pictures (where the table is, taken away): right
// in front of the backdrop, as they are posed - it fills the picture behind
// them.
const ROW_Y = -12.9;
// The chairs at the table: how far from the wall, how high their seats (over
// the stage).
export const SEAT_Y = ROOM.tgy - ROOM.td / 2 - 1.0;
const SEAT_UP = 1.6;
const SEAT_Z = ROOM.rz + SEAT_UP;
// The table's front.
export const TABLE_FRONT = ROOM.tgy + ROOM.td / 2;
// The lectern, for whoever is speaking at it, the others stood either side
// of it: its middle, how wide, deep and high (over the stage); where the
// one speaking at it stands, and how far apart the rest stand beside it.
export const PODIUM = { x: 0, y: ROOM.lgy, w: 2.2, d: 1.5, h: ROOM.lh };
export const AT_PODIUM: Pt = { x: 0, y: ROOM.lgy - PODIUM.d / 2 - 1.0 };
const BESIDE_GAP = 2.3;
const BESIDE_FROM = 2.6;

export const groundAt = (x: number, y: number): number =>
	x >= RISER.x0 && x <= RISER.x1 && y >= RISER.y0 && y <= RISER.y1
		? RISER.h
		: 0;

// Which of the tables for so many at it.
export const tableFor = (n: number) => (n <= 3 ? 0 : n === 4 ? 1 : 2);
// Where so many chairs are, left to right.
export const seatXs = (n: number) =>
	Array.from({ length: n }, (_, i) => (i - (n - 1) / 2) * SEAT_GAP);
export const chairIndex = (x: number) =>
	SEAT_XS.findIndex((s) => Math.abs(s - x) < 0.01);

// WHAT OF THE ROOM IS LEFT OUT (see room.ts RoomLook's hide): all the
// stage's furniture through the pictures; at the table, all but it and its
// chairs; at the lectern, all but it.
const ALL_SET =
	((1 << SEAT_XS.length) - 1) * 2 ** (CHAIR_GROUP - 1) +
	((1 << TABLES.length) - 1) * 2 ** (TABLE_GROUP - 1) +
	2 ** (LECTERN_GROUP - 1);
const bit = (group: number) => 2 ** (group - 1);
export const hideOf = (set: "photo" | "podium" | number): number => {
	if (set === "photo") {
		return ALL_SET;
	}
	if (set === "podium") {
		return ALL_SET - bit(LECTERN_GROUP);
	}
	let shown = bit(TABLE_GROUP + tableFor(set));
	for (const x of seatXs(set)) {
		shown += bit(CHAIR_GROUP + chairIndex(x));
	}
	return ALL_SET - shown;
};

// ---- the take -----------------------------------------------------------------

export type ExecKind = "gm" | "coach" | "owner";
// The cameras through the pictures: from the back of the room, the whole of
// it; in closer, all of them; tight on him and his jersey; from off to the
// side; and from down among the photographers.
export type PhotoShot = "wide" | "medium" | "close" | "angle" | "pit";
export type PressTake = {
	// The table first and then the pictures, or the other way round.
	order: "talkFirst" | "photoFirst";
	// The execs either side of him, the nearest first.
	left: ExecKind[];
	right: ExecKind[];
	// A ball in the execs' hands for the pictures.
	balls: boolean;
	// His jersey held at his chest, or up higher.
	hold: "holdJersey" | "holdJerseyHigh";
	// The pictures come in on it already held up, or on it brought up.
	heldFirst: boolean;
	// Which side of the room the cameras favor.
	side: 1 | -1;
	shots: PhotoShot[];
	// The talk: sat at a table, or stood at the lectern; from the back on
	// all of it, then the two-shot or straight to him.
	talkAt: "table" | "podium";
	twoShot: boolean;
	// Who they look at through the pictures: the photographers to their
	// right, in front, to their left.
	looks: (-1 | 0 | 1)[];
	// The backdrop's look (see pressVenue.ts), and which of its jerseys.
	backdrop: 0 | 1 | 2 | 3;
	edition: "home" | "road";
	photoMs: number;
	talkMs: number;
	// How each of the execs is stood for the pictures, his hands free.
	stood: Record<ExecKind, "photoArm" | "photoFolded" | "photoStand">;
	// Sat back, or up at the table, as somebody else has the floor.
	back: Record<ExecKind | "him", boolean>;
	// Who of the reporters asked the one talking (of all of them, 0 to 1).
	asked: [number, number];
};

const pickOf =
	(rng: () => number) =>
	<T>(of: readonly T[]): T =>
		of[Math.min(of.length - 1, Math.floor(rng() * of.length))]!;

export const takeOf = (eid: number, tid: number): PressTake => {
	const rng = makeCourtRng(`press|${eid}|${tid}`);
	const pick = pickOf(rng);
	const order = rng() < 0.7 ? "talkFirst" : "photoFirst";
	// The GM and the coach, most of the time; the owner in for one of them
	// now and then, or with them both.
	const crew = pick<ExecKind[]>([
		["gm", "coach"],
		["gm", "coach"],
		["gm", "coach"],
		["coach", "gm"],
		["owner", "gm"],
		["gm", "owner"],
		["gm", "coach", "owner"],
		["owner", "gm", "coach"],
	]);
	const left = crew.length === 3 ? [crew[0]!, crew[2]!] : [crew[0]!];
	const right = [crew[1]!];
	const side = rng() < 0.5 ? 1 : -1;
	const opener = pick<PhotoShot>(["wide", "wide", "pit", "pit", "medium"]);
	const middle = pick<PhotoShot[]>([
		["medium", "close"],
		["close", "medium"],
		["close", "angle"],
		["medium", "close", "angle"],
		["pit", "close"],
	]).filter((s) => s !== opener);
	const shots: PhotoShot[] = [opener, ...middle];
	if (shots.at(-1) === "close" && rng() < 0.6) {
		shots.push(pick<PhotoShot>(["wide", "medium", "angle"]));
	}
	const take: PressTake = {
		order,
		left,
		right,
		balls: rng() < 0.4,
		hold: rng() < 0.6 ? "holdJersey" : "holdJerseyHigh",
		heldFirst: order === "photoFirst" ? rng() < 0.5 : rng() < 0.2,
		side,
		shots,
		twoShot: rng() < 0.55,
		looks: pick<(-1 | 0 | 1)[]>([
			[0, -1, 0, 1, 0],
			[0, 1, 0, -1, 0],
			[-1, 0, 1, 0],
			[1, 0, -1, 0],
			[0, 1, -1, 0],
		]),
		backdrop: pick([0, 0, 1, 2, 3] as const),
		edition: rng() < 0.62 ? "home" : "road",
		photoMs: Math.round(8600 + rng() * 1600),
		talkMs: Math.round(6400 + rng() * 1200),
		talkAt: rng() < 0.35 ? "podium" : "table",
		stood: {
			gm: pick(["photoArm", "photoArm", "photoFolded"] as const),
			coach: pick([
				"photoArm",
				"photoFolded",
				"photoFolded",
				"photoStand",
			] as const),
			owner: pick(["photoArm", "photoFolded", "photoStand"] as const),
		},
		back: {
			gm: rng() < 0.3,
			coach: rng() < 0.6,
			owner: false,
			him: rng() < 0.25,
		},
		asked: [rng(), rng()],
	};
	// (Stood at the lectern, a little longer: the general manager has more to
	// say up there.)
	if (take.talkAt === "podium") {
		take.talkMs += 1800;
	}
	return take;
};

// ---- the people -------------------------------------------------------------

export const EXEC_PID: Record<ExecKind, number> = {
	gm: -301,
	coach: -302,
	owner: -303,
};

// (On their name cards at the table.)
export const EXEC_TITLE: Record<ExecKind, string> = {
	gm: "GM",
	coach: "Coach",
	owner: "Owner",
};

export type PressTeam = {
	tid: number;
	region?: string;
	name?: string;
	abbrev?: string;
	colors: [string, string, string];
};
const keyOf = (team: PressTeam) =>
	`${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;

const OWNER_SUITS = ["#1b2436", "#24262c", "#141416", "#2e3340", "#3a3f4a"];
const OWNER_TIES = ["#6b1f2a", "#1e2c52", "#9aa0a8", "#2f5d4a", "#141416"];

// THE TEAM'S PEOPLE: its general manager (the one in its war room - see
// warRoomScene.ts), its head coach (his own face, and what he wears to his
// games that season - see crew.ts crewFor), its owner (the same for a
// decade).
export const execOf = (
	kind: ExecKind,
	team: PressTeam,
	season: number,
): CrewMember => {
	const key = keyOf(team);
	if (kind === "gm") {
		const gm = frontOffice(team, 1)[0]!;
		return { ...gm, pid: EXEC_PID.gm, dress: inCloth(gm.dress) };
	}
	if (kind === "coach") {
		const r = makeCourtRng(`coach|${key}`);
		return {
			pid: EXEC_PID.coach,
			role: "coach",
			team: 1,
			hgt: 70 + r() * 8,
			weight: 180 + r() * 60,
			face: faceFor(`coach|${key}`, r() < 0.12),
			dress: coachDress(makeCourtRng(`coachDress|${key}`), team, season),
		};
	}
	const seed = `press|owner|${key}|${Math.floor(season / 10)}`;
	const r = makeCourtRng(seed);
	const pick = pickOf(r);
	const female = r() < 0.15;
	const suit = pick(OWNER_SUITS);
	return {
		pid: EXEC_PID.owner,
		role: "staff",
		team: 1,
		hgt: female ? 63 + r() * 6 : 67 + r() * 6,
		weight: female ? 125 + r() * 40 : 165 + r() * 60,
		face: faceFor(seed, female),
		dress: inCloth({
			kit: {
				jersey: suit,
				trim: suit,
				number: suit,
				numberEdge: suit,
				shorts: suit,
				stripe: suit,
				sock: suit,
				shoe: "#141416",
				sole: "#2a2a2c",
			},
			gear: {
				tights: { legs: "RL", color: suit },
				shoe: "#141416",
				sole: "#2a2a2c",
				sock: suit,
			},
			outfit: {
				sleeves: "long",
				shirt: r() < 0.7 ? "#f2f2ee" : "#cfdcef",
				...(r() < 0.6 ? { tie: pick(OWNER_TIES) } : {}),
				trousers: true,
			},
		}),
	};
};

// ---- where they all are -------------------------------------------------------

export type Placed = { pid: number; x: number; y: number };

// How far apart they are stood (feet): shoulder to shoulder, as they are
// squeezed in for a picture - a jersey's held elbows' room between two
// players.
const ROW_GAP = { execs: 2.15, beside: 2.3, players: 2.55 } as const;
// Stood in a row along the stage for the pictures: the execs on the
// outside, the players in the middle - the best of them in the middle of
// those (see the worker: best first).
export const lineupOf = (take: PressTake, pids: number[]) => {
	const mid = [...pids];
	// (0 1 2 3 -> 2 0 1 3; 0 1 2 -> 1 0 2.)
	const order =
		mid.length === 3
			? [mid[1]!, mid[0]!, mid[2]!]
			: mid.length >= 4
				? [mid[2]!, mid[0]!, mid[1]!, mid[3]!, ...mid.slice(4)]
				: mid;
	const row: { pid: number; exec?: ExecKind }[] = [
		...[...take.left].reverse().map((k) => ({ pid: EXEC_PID[k], exec: k })),
		...order.map((pid) => ({ pid })),
		...take.right.map((k) => ({ pid: EXEC_PID[k], exec: k })),
	];
	const gaps = row.slice(1).map((b, i) => {
		const a = row[i]!;
		return a.exec && b.exec
			? ROW_GAP.execs
			: a.exec || b.exec
				? ROW_GAP.beside
				: ROW_GAP.players;
	});
	const span = gaps.reduce((s, g) => s + g, 0);
	let x = -span / 2;
	return row.map((r, i) => {
		if (i > 0) {
			x += gaps[i - 1]!;
		}
		// (The execs a little back off his shoulder.)
		return { ...r, x, y: ROW_Y - (r.exec ? 0.35 : 0) };
	});
};
export type Lineup = ReturnType<typeof lineupOf>;

// Sat at the table: the general manager beside him (the coach the other
// side), the owner stood off at the end of the stage.
export const seatsOf = (take: PressTake, pids: number[]) => {
	const sitting = [...take.left, ...take.right].filter((k) => k !== "owner");
	const leftK = sitting.find((k) => k === "gm") ?? sitting[0];
	const rightK = sitting.find((k) => k !== leftK);
	const flip = take.left[0] === "coach";
	const ends = flip ? [rightK, leftK] : [leftK, rightK];
	const row: { pid: number; exec?: ExecKind }[] = [
		...(ends[0] ? [{ pid: EXEC_PID[ends[0]], exec: ends[0] }] : []),
		...pids.map((pid) => ({ pid })),
		...(ends[1] ? [{ pid: EXEC_PID[ends[1]], exec: ends[1] }] : []),
	];
	const xs = seatXs(row.length);
	return row.map((r, i) => ({ ...r, x: xs[i]!, y: SEAT_Y }));
};
export type Seats = ReturnType<typeof seatsOf>;

// Stood at the lectern: who is beside it, either side - the players on one
// side (the best of them nearest), the execs on the other - and after the
// general manager has had his say, him at it and the general manager in his
// place.
export const besideOf = (take: PressTake, pids: number[]) => {
	const execs = [...take.left, ...take.right];
	const gm = execs.includes("gm") ? "gm" : execs[0]!;
	const rest = execs.filter((k) => k !== gm);
	const side = take.side;
	const at = (i: number, way: number): Pt => ({
		x: AT_PODIUM.x + way * (BESIDE_FROM + i * BESIDE_GAP),
		y: AT_PODIUM.y - 0.15 - 0.2 * i,
	});
	return {
		gm: EXEC_PID[gm],
		gmKind: gm,
		players: pids.map((pid, i) => ({ pid, at: at(i, side) })),
		rest: rest.map((k, i) => ({ pid: EXEC_PID[k], exec: k, at: at(i, -side) })),
	};
};
export const tableOf = (seats: Seats) => {
	const half = TABLES[tableFor(seats.length)];
	return {
		x0: -half,
		x1: half,
		y0: ROOM.tgy - ROOM.td / 2,
		y1: TABLE_FRONT,
	};
};

// The photographers for the pictures - a row down on a knee in front of the
// stage, a row stood behind them, none straight in front of him - and at the
// table, off to either side of it (the rest gone).
// (None on his feet down the middle: the cameras behind them see over the
// ones on their knees and between the rest.)
const KNEEL_ROW = [-6.8, 3.9, 8.2];
const STAND_ROW = [-10.6, -6.2, 5.6, 10.0];
const SIDE_SPOTS: Pt[] = [
	{ x: -9.4, y: -6.1 },
	{ x: 13.4, y: -10.4 },
	{ x: 9.6, y: -5.9 },
];
// (Out of the room: behind the wall at the back of the stage.)
const AWAY: Pt = { x: 0, y: -ROOM.hy - 30 };
const pitOf = (take: PressTake) => {
	const rng = makeCourtRng(`press|pit|${take.side}|${take.photoMs}`);
	return [
		...KNEEL_ROW.map((dx, i) => ({
			// (The one in the middle off the side the cameras favor.)
			at: {
				x: (i === 1 ? dx * take.side : dx) + (rng() - 0.5) * 1.0,
				y: -5.6 + rng() * 0.5,
			},
			kneel: true,
		})),
		...STAND_ROW.map((dx) => ({
			at: { x: dx + (rng() - 0.5) * 1.2, y: -3.6 + rng() * 0.9 },
			kneel: false,
		})),
	];
};

// ---- the timeline -------------------------------------------------------------

const yawTo = (from: Pt, to: Pt) => Math.atan2(to.y - from.y, to.x - from.x);
const FACING = Math.PI / 2;
// (Toward the cameras, a little in toward the middle of the room.)
const toRoom = (at: Pt) => yawTo(at, { x: 0, y: 26 });
// Looking off at the photographers to one side or the other: his shoulders a
// little, his head and his eyes the rest of the way, into the lens (see
// authored.ts House) - the one straight in front of them, down on a knee or
// over those who are; those off to either side.
const LOOK_TURN = 0.07;
const lensOf = (take: PressTake, d: -1 | 0 | 1): Pt3 =>
	d === 0
		? { x: 0.7 * take.side, y: -1.2, z: 5.6 }
		: { x: 4.6 * d, y: -3.9, z: 5.2 };
// The reporters in their rows, sat: how far back each row is, how far apart
// they are in it, an aisle down the middle, how high their eyes are.
const REPORTERS: Pt3[] = [-0.8, 2.4, 5.6, 8.8].flatMap((y, i) =>
	[-9.5, -7, -4.5, -2.2, 2.2, 4.5, 7, 9.5].map((x) => ({
		x: x + 0.5 * (i % 2),
		y,
		z: 3.9,
	})),
);
// How far his head turns from the way he faces (`yaw`) to look at somebody
// (degrees) - most of the way there, his eyes the rest; never over his
// shoulder.
const lookFrom = (at: Pt, yaw: number, to: Pt) => {
	const d = yawTo(at, to) - yaw;
	const deg = (Math.atan2(Math.sin(d), Math.cos(d)) * 180) / Math.PI;
	return Math.max(-52, Math.min(52, deg * 0.72));
};

export type PressPlan = {
	photo: { t0: number; t1: number };
	talk: { t0: number; t1: number };
	// When the jerseys come up, and are held up.
	up: number;
	held: number;
	// Who is talking at the table, from when to when.
	gmTalk: [number, number];
	himTalk: [number, number];
	ms: number;
};
const UP_MS = 900;
export const planOf = (take: PressTake): PressPlan => {
	const photoFirst = take.order === "photoFirst";
	const photo = photoFirst
		? { t0: 0, t1: take.photoMs }
		: { t0: take.talkMs, t1: take.talkMs + take.photoMs };
	const talk = photoFirst
		? { t0: take.photoMs, t1: take.photoMs + take.talkMs }
		: { t0: 0, t1: take.talkMs };
	const up = take.heldFirst ? photo.t0 - UP_MS : photo.t0 + 1300;
	const gmShare = take.talkAt === "podium" ? 0.45 : photoFirst ? 0.3 : 0.42;
	const gmEnd = talk.t0 + Math.round((talk.t1 - talk.t0) * gmShare);
	return {
		photo,
		talk,
		up,
		held: up + UP_MS,
		gmTalk: [talk.t0, gmEnd],
		himTalk: [gmEnd + 250, talk.t1],
		ms: Math.max(photo.t1, talk.t1),
	};
};

// ---- the cameras ----------------------------------------------------------------

// Each a camera stood somewhere in the room, looking at a spot, so wide
// across there (feet) - on a squarer picture (a phone), in closer. (Clear of
// the photographers' heads and the reporters' in their rows; never through
// a wall, the soft boxes' stands or the TV cameras.)
// How much there is over a head at the top of a picture (feet), and half how
// high one is of how wide (between a wide one and a phone's squarer one, in
// closer).
const HEAD_ROOM = 0.12;
const HALF_HIGH = 0.292;
const photoCam = (
	shot: PhotoShot,
	take: PressTake,
	row: Lineup,
	star: Placed,
	u: number,
	k: number,
	// How tall the tallest of them is, and he is (feet).
	tall: number,
	starTall: number,
): Cam => {
	const s = take.side;
	const x0 = row[0]!.x;
	const x1 = row.at(-1)!.x;
	const span = x1 - x0;
	const midX = (x0 + x1) / 2;
	const z = RISER.h;
	// (A slow push in, all through it.)
	const push = 1 - 0.07 * u;
	// (Where a picture so wide looks, for a man so tall's head to be just
	// under the top of it.)
	const under = (top: number, width: number) =>
		z + top + HEAD_ROOM - width * push * HALF_HIGH;
	// (At the height of their eyes, from down the aisle between the reporters
	// and over the photographers on their knees - as the pictures of it are
	// taken: close, their heads near the top of it, from their thighs up.)
	const medium = Math.max(9.2, span + 3.7);
	const angle = Math.max(9, span * 0.85 + 3.2);
	const pit = Math.max(9.6, span + 3.8);
	switch (shot) {
		case "wide":
			return {
				at: { x: midX + 1.0 * s, y: 10.6, z: 6.6 },
				look: { x: midX + 0.15 * s, y: ROW_Y, z: z + 3.75 },
				width: Math.max(14.5, span + 6.5) * push * k,
			};
		case "medium":
			return {
				at: { x: midX + 0.7 * s, y: 2.4, z: 6.3 },
				look: { x: midX, y: ROW_Y, z: under(tall, medium) },
				width: medium * push * k,
			};
		case "close":
			return {
				// (His head and his number both in it.)
				at: { x: star.x + 0.9 * s, y: -1.4, z: 6.5 },
				look: { x: star.x + 0.08 * s, y: ROW_Y + 0.6, z: under(starTall, 7.5) },
				width: 7.5 * push * k,
			};
		case "angle":
			return {
				// (Off to one side: the row of them away from it, one behind
				// the other's shoulder.)
				at: { x: midX + 6.4 * s, y: -3.4, z: 6.5 },
				look: { x: midX + 0.2 * s, y: ROW_Y, z: under(tall, angle) },
				width: angle * push * k,
			};
		case "pit":
			return {
				at: { x: midX - 0.9 * s, y: -5.0, z: 4.6 },
				look: { x: midX + 0.15 * s, y: ROW_Y, z: under(tall, pit) },
				width: pit * push * k,
			};
	}
};

// At the table: from the back of the room on all of it; across from off to
// the side on him and the general manager; tight on whoever has the
// microphone (`on`: where his head is).
const talkCam = (
	shot: TalkShot,
	take: PressTake,
	seats: Seats,
	him: Placed,
	gm: Placed | undefined,
	on: Pt3,
	u: number,
	k: number,
): Cam => {
	const s = take.side;
	const x0 = seats[0]!.x;
	const x1 = seats.at(-1)!.x;
	const midX = (x0 + x1) / 2;
	const push = 1 - 0.06 * u;
	// (Their faces, sat - the TV cameras' height, on the platform at the back:
	// the table's edge along the foot of it, the backdrop all the rest.)
	const sz = SEAT_Z + 2.55;
	if (shot === "table") {
		return {
			at: { x: midX + 1.0 * s, y: 10.6, z: 6.3 },
			look: { x: midX + 0.1 * s, y: SEAT_Y + 1.0, z: ROOM.rz + 3.35 },
			width: Math.max(10.5, x1 - x0 + 4.6) * push * k,
		};
	}
	if (shot === "two" && gm) {
		const mx = (him.x + gm.x) / 2;
		const toward = Math.sign(gm.x - him.x) || 1;
		return {
			at: { x: mx - 5.6 * toward, y: 0.6, z: 5.5 },
			look: { x: mx + 0.15 * toward, y: SEAT_Y + 0.3, z: sz - 0.25 },
			width: 6.7 * push * k,
		};
	}
	return inOn(on, s, 5.4, 4.9 * push * k, k < 1);
};
// Tight on a man with the floor, on a long lens from over the reporters'
// rows: his eyes a third of the way down it, a little room on the side he
// is seen from.
const inOn = (
	on: Pt3,
	s: number,
	z: number,
	width: number,
	narrow: boolean,
): Cam => ({
	at: { x: on.x + 1.7 * s, y: 1.4, z },
	look: { x: on.x + 0.12 * s, y: on.y, z: lookFor(on.z, width, narrow) },
	width,
});
// (Off tripods, at the back of the room: hardly any sway - see
// camerawork.ts held.)
const TRIPOD = 0.45;
type TalkShot = "table" | "two" | "him";

// Or at the lectern: from the back of the room on all of them; across from
// off to the side on him at it and the general manager stood beside it;
// tight on whoever is at it.
const podiumCam = (
	shot: TalkShot,
	take: PressTake,
	xs: number[],
	gm: Pt,
	on: Pt3,
	// How tall whoever is at it is (feet).
	tall: number,
	u: number,
	k: number,
): Cam => {
	const s = take.side;
	const x0 = Math.min(...xs);
	const x1 = Math.max(...xs);
	const midX = (x0 + x1) / 2;
	const push = 1 - 0.06 * u;
	const sz = RISER.h + tall * 0.86;
	if (shot === "table") {
		return {
			at: { x: midX + 1.0 * s, y: 10.6, z: 6.6 },
			look: { x: midX + 0.1 * s, y: AT_PODIUM.y + 0.6, z: RISER.h + 3.9 },
			width: Math.max(11, x1 - x0 + 4.6) * push * k,
		};
	}
	if (shot === "two") {
		const mx = (AT_PODIUM.x + gm.x) / 2;
		const toward = Math.sign(gm.x - AT_PODIUM.x) || 1;
		return {
			at: { x: mx - 5.6 * toward, y: 0.6, z: sz + 0.2 },
			look: { x: mx + 0.15 * toward, y: AT_PODIUM.y + 0.3, z: sz - 0.2 },
			width: 7 * push * k,
		};
	}
	return inOn(on, s, sz + 0.25, 5.4 * push * k, k < 1);
};

// ---- the flashes ----------------------------------------------------------------

const unit = (n: number): number => {
	let h = Math.imul(n ^ 0x9e3779b9, 0x85ebca6b);
	h ^= h >>> 15;
	h = Math.imul(h, 0x2c1b3c6d);
	h ^= h >>> 12;
	return (h >>> 0) / 4294967296;
};
const FLASH_MS = 80;

// ---- the room's people ----------------------------------------------------------

// Sat in a chair: his hips a little behind its middle.
const HIPS_BACK = 0.1;
// ---- all of it ------------------------------------------------------------------

export type PressMade = {
	eid: number;
	season: number;
	team: PressTeam;
	// Whether he picked the place, or was sent to it.
	kind?: "signing" | "trade";
	// (Their heights, inches: for the cameras in close on him.)
	players: { pid: number; race?: Race; hgt?: number }[];
};

// Where everybody's hands are, as the picture last had them: for the jerseys
// and the balls in them (see pressVenue.ts).
export type Hands = { r: Pt3; l: Pt3 };
export type PressSeen = {
	// The players holding up their jerseys at t, and their hands.
	// (and how each swings from them: feet at its foot, out from him and
	// across).
	jerseys: (
		t: number,
	) => { pid: number; hands: Hands; swing: [number, number] }[];
	// The execs with a ball in their hands at t, and where it is.
	balls: (t: number) => Pt3[];
	// The table, the chairs at it, at t - or the podium.
	table: (t: number) => boolean;
	podium: (t: number) => boolean;
	// What of the room is left out at t (see hideOf).
	hide: (t: number) => number;
};

const MAX_ON_STAGE = 4;
// (How a jersey swings - see swingOf: worked out every so many ms; how hard it is drawn back under his hands (a pendulum its
// length), how soon it is still; how much of it its foot shows, the most.)
const SWING = {
	step: 32,
	k: 19,
	damp: 3.4,
	of: 0.75,
	most: 0.55,
} as const;

export const stagePress = (
	made: PressMade,
	take: PressTake = takeOf(made.eid, made.team.tid),
): Pick<
	Authored,
	| "show"
	| "ms"
	| "moment"
	| "aim"
	| "crew"
	| "flashes"
	| "cast"
	| "castAt"
	| "mood"
	| "seats"
	| "house"
> & {
	take: PressTake;
	plan: PressPlan;
	lineup: Lineup;
	// Who is at the table, left to right, and where.
	chairs: Seats;
	seen: PressSeen;
} => {
	const pids = made.players.slice(0, MAX_ON_STAGE).map((p) => p.pid);
	const P = planOf(take);
	const row = lineupOf(take, pids);
	const chairs = seatsOf(take, pids);
	const execs = [...take.left, ...take.right];
	const execCast = execs.map((k) => execOf(k, made.team, made.season));
	const star: Placed = row.find((r) => r.pid === pids[0])!;
	const starSeat: Placed = chairs.find((r) => r.pid === pids[0])!;
	const gmSeat: Placed | undefined =
		chairs.find((r) => r.exec === "gm") ?? chairs.find((r) => r.exec);
	const talker = gmSeat?.pid;

	// Through the pictures: all of them looking at the photographers in
	// front, then off to one side, and the other.
	const lookTimes = (() => {
		const from = P.held + 600;
		const n = take.looks.length;
		const each = Math.max(900, (P.photo.t1 - from) / n);
		return take.looks.map((d, i) => ({
			t: i === 0 ? P.photo.t0 : from + i * each,
			d,
		}));
	})();
	const photoBeats = (
		at: Pt,
		pid: number,
		anims: { t0: number; anim: AnimName }[],
	): Beat[] => {
		// Every change of anim or of look a beat of its own.
		const marks = [
			...anims.map((a) => a.t0),
			...lookTimes.map((l) => l.t + ((pid * 37) % 5) * 40),
		]
			.filter((t) => t >= P.photo.t0 && t < P.photo.t1)
			.sort((a, b) => a - b);
		const uniq = [...new Set([P.photo.t0, ...marks])];
		return uniq.map((t0, i) => {
			const anim = [...anims].reverse().find((a) => a.t0 <= t0)!.anim;
			const look = [...lookTimes].reverse().find((l) => l.t <= t0)?.d ?? 0;
			return {
				t0,
				t1: uniq[i + 1] ?? P.photo.t1,
				at,
				yaw: toRoom(at) - look * LOOK_TURN,
				anim,
			};
		});
	};
	const heldAnim: AnimName = take.hold;
	const playerPhoto = (r: Placed): Beat[] =>
		photoBeats(
			r,
			r.pid,
			take.heldFirst && P.up < P.photo.t0
				? [{ t0: P.photo.t0, anim: heldAnim }]
				: [
						{ t0: P.photo.t0, anim: "jerseyLow" },
						{ t0: P.up, anim: "jerseyUp" },
						{ t0: P.held, anim: heldAnim },
					],
		);
	const execPhoto = (r: Placed, kind: ExecKind): Beat[] => {
		// (An arm round behind one of the players, if he is beside one.)
		const i = row.findIndex((q) => q.pid === r.pid);
		const beside = [row[i - 1], row[i + 1]].some((q) => q && !q.exec);
		const free =
			take.stood[kind] === "photoArm" && !beside
				? "photoFolded"
				: take.stood[kind];
		const anim: AnimName = take.balls && kind !== "owner" ? "execBall" : free;
		// (Their hands free: clapping him as his jersey comes up.)
		const claps = !take.balls && P.up >= P.photo.t0;
		return photoBeats(r, r.pid, [
			{ t0: P.photo.t0, anim },
			...(claps
				? [
						{ t0: P.up + 150, anim: "photoClap" as const },
						{ t0: P.up + 1450, anim },
					]
				: []),
		]);
	};
	// (Sat: a little behind the chair's middle.)
	const sitAt = (r: Placed): Pt => ({ x: r.x, y: r.y - HIPS_BACK });
	const talkBeats = (r: Placed): Beat[] => {
		const { t0, t1 } = P.talk;
		const talks =
			r.pid === talker ? P.gmTalk : r.pid === star.pid ? P.himTalk : undefined;
		const at = sitAt(r);
		// (Turned a little in toward the middle of the room.)
		const yaw = FACING + r.x * -0.018;
		const kind = chairs.find((q) => q.pid === r.pid)?.exec;
		const listens: AnimName =
			kind || r.pid === star.pid
				? take.back[kind ?? "him"]
					? "sitMicBack"
					: "sitMicListen"
				: r.pid % 2 === 0
					? "sitMicBack"
					: "sitMicListen";
		// (Listening, he looks at whoever is talking.)
		const toward = (pid: number | undefined) => {
			const o = chairs.find((q) => q.pid === pid);
			return o && o.pid !== r.pid ? lookFrom(at, yaw, sitAt(o)) : 0;
		};
		if (!talks) {
			return [
				{
					t0,
					t1: P.gmTalk[1],
					at,
					yaw,
					anim: listens,
					look: toward(talker),
				},
				{
					t0: P.gmTalk[1],
					t1,
					at,
					yaw,
					anim: listens,
					look: toward(star.pid),
				},
			];
		}
		const other = r.pid === talker ? star.pid : talker;
		const out: Beat[] = [];
		if (talks[0] > t0) {
			out.push({
				t0,
				t1: talks[0],
				at,
				yaw,
				anim: listens,
				look: toward(other),
			});
		}
		out.push({ t0: talks[0], t1: talks[1], at, yaw, anim: "sitMicTalk" });
		if (talks[1] < t1) {
			out.push({
				t0: talks[1],
				t1,
				at,
				yaw,
				anim: listens,
				look: toward(other),
			});
		}
		return out;
	};
	// The owner, not at the table: stood off the end of the stage.
	const ownerAside: Pt = {
		x: (take.left.includes("owner") ? -1 : 1) * (RISER.x1 - 1.4),
		y: SEAT_Y + 0.6,
	};
	const ownerTalk = (): Beat[] => [
		{
			t0: P.talk.t0,
			t1: P.talk.t1,
			at: ownerAside,
			yaw: yawTo(ownerAside, starSeat) + 0.6 * Math.sign(ownerAside.x),
			anim: "execFolded",
		},
	];
	// Or stood at the lectern and either side of it: the general manager at
	// it first, then him in his place - swapped on the cut to him (see
	// talkCuts).
	const podium = take.talkAt === "podium";
	const beside = besideOf(take, pids);
	const swap = P.gmTalk[1] - 500;
	// (Turned a little in toward it.)
	const besideYaw = (at: Pt) => FACING - 0.42 * Math.sign(AT_PODIUM.x - at.x);
	const standTalk = (pid: number): Beat[] => {
		const { t0, t1 } = P.talk;
		const mine =
			beside.players.find((p) => p.pid === pid) ??
			beside.rest.find((p) => p.pid === pid);
		const at = mine?.at ?? AWAY;
		if (pid === beside.gm) {
			const after = beside.players[0]!.at;
			return [
				{ t0, t1: swap, at: AT_PODIUM, yaw: FACING, anim: "podiumTalk" },
				{
					t0: swap,
					t1,
					at: after,
					yaw: besideYaw(after),
					anim: "execFolded",
					look: lookFrom(after, besideYaw(after), AT_PODIUM),
				},
			];
		}
		if (pid === star.pid) {
			return [
				{
					t0,
					t1: swap,
					at,
					yaw: besideYaw(at),
					anim: "easyGrin",
					look: lookFrom(at, besideYaw(at), AT_PODIUM),
				},
				{ t0: swap, t1, at: AT_PODIUM, yaw: FACING, anim: "podiumTalk" },
			];
		}
		const exec = beside.rest.find((p) => p.pid === pid)?.exec;
		const anim: AnimName = exec === "coach" ? "execFolded" : "easyGrin";
		const yaw = besideYaw(at);
		return [{ t0, t1, at, yaw, anim, look: lookFrom(at, yaw, AT_PODIUM) }];
	};
	// Each one's two parts, kept apart: across the cut between them nobody
	// is eased from sitting to standing.
	type Parts = { photo: Beat[]; talk: Beat[] };
	const whole = (photo: Beat[], talk: Beat[]): Parts => ({ photo, talk });
	const beats = new Map<number, Parts>();
	// Who is sat in a chair at the table through the talk.
	const sitting = new Set<number>();
	for (const r of row) {
		const seat = chairs.find((s) => s.pid === r.pid);
		const photo = r.exec ? execPhoto(r, r.exec) : playerPhoto(r);
		let talk: Beat[];
		if (podium) {
			talk = standTalk(r.pid);
		} else if (seat) {
			talk = talkBeats(seat);
			sitting.add(r.pid);
		} else {
			talk = ownerTalk();
		}
		beats.set(r.pid, whole(photo, talk));
	}

	// THE PHOTOGRAPHERS' cameras (see flashes): on their knees and on their
	// feet in front of the stage for the pictures; a few off to the sides as
	// they talk.
	const pit = pitOf(take).map((p, i) => ({
		photo: { ...p.at, z: p.kneel ? 3.4 : 5.45 },
		talk: SIDE_SPOTS[i] ? { ...SIDE_SPOTS[i], z: 5.45 } : undefined,
	}));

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
		end: P.ms,
	};

	// What the picture last had of them, for their hands (see PressSeen).
	const bodies = new Map<number, Body>();
	const castBody = new Map<number, Body>(
		execCast.map((m) => [m.pid, crewBody(m)]),
	);
	const photoLast = P.photo.t1 >= P.talk.t1;
	const inPhoto = (t: number) => t >= P.photo.t0 && t < P.photo.t1;
	const partOf = (parts: Parts, t: number) => {
		if (inPhoto(t)) {
			return parts.photo;
		}
		if (t >= P.talk.t0 && t < P.talk.t1) {
			return parts.talk;
		}
		// (Before it starts, the first; held at its end, the last.)
		return t >= P.ms === photoLast ? parts.photo : parts.talk;
	};
	const stateOf = (pid: number, t: number) =>
		castState(pid, partOf(beats.get(pid)!, t), t, groundAt);
	// The chairs, and the table they are up to (see seated.ts).
	const sat: Sat = {
		up: SEAT_UP,
		table: { ...tableOf(chairs), z: ROOM.tz },
	};
	const seats = (x: number, y: number) =>
		!podium &&
		chairs.some((c) => Math.hypot(sitAt(c).x - x, sitAt(c).y - y) < 0.05)
			? sat
			: undefined;
	// (Where his head is, up on it.)
	const headOf = (pid: number, t: number, body: Body) => {
		const st = withBody(stateOf(pid, t), body);
		const on = seats(st.x, st.y);
		return seenOf(on ? { ...st, z: st.z + upOnSeat(st, body, on) } : st, body);
	};
	const handsOf = (st: PlayerState, body: Body): Hands => {
		const placed = withBody(st, body);
		const c = hungCorners(skeleton(body, poseOf(placed)), body.H);
		return { r: bodyPoint(placed, c.r), l: bodyPoint(placed, c.l) };
	};
	// HOW A JERSEY SWINGS from his hands: hung from them, its foot left
	// behind as they move and swinging on as they stop - a pendulum's way,
	// driven by where they are. Worked out once for him, all through the
	// pictures, the first time it is asked for.
	const swings = new Map<number, [number, number][]>();
	const swingOf = (pid: number, t: number, body: Body): [number, number] => {
		let of = swings.get(pid);
		if (!of) {
			of = [];
			swings.set(pid, of);
			const dt = SWING.step / 1000;
			const at = (k: number) => {
				const st = stateOf(pid, P.photo.t0 + k * SWING.step);
				const h = handsOf(st, body);
				return {
					x: (h.r.x + h.l.x) / 2,
					y: (h.r.y + h.l.y) / 2,
					yaw: st.yaw,
				};
			};
			// (Its foot against his hands, and how fast it goes, in the room.)
			const s = { x: 0, y: 0 };
			const v = { x: 0, y: 0 };
			let p0 = at(0);
			let p = p0;
			const n = Math.ceil((P.photo.t1 - P.photo.t0) / SWING.step);
			for (let k = 0; k <= n; k++) {
				const q = at(Math.min(k, n - 1));
				for (const a of ["x", "y"] as const) {
					const push = -(q[a] - 2 * p[a] + p0[a]) / (dt * dt);
					v[a] += (push - SWING.k * s[a] - SWING.damp * v[a]) * dt;
					s[a] += v[a] * dt;
				}
				p0 = p;
				p = q;
				const c = Math.cos(p.yaw);
				const sn = Math.sin(p.yaw);
				const keep = (d: number) =>
					SWING.most * Math.tanh((d * SWING.of) / SWING.most);
				of.push([keep(s.x * c + s.y * sn), keep(s.x * sn - s.y * c)]);
			}
		}
		const k = Math.min(
			of.length - 1.001,
			Math.max(0, (t - P.photo.t0) / SWING.step),
		);
		const a = of[Math.floor(k)]!;
		const b = of[Math.floor(k) + 1]!;
		const u = k - Math.floor(k);
		return [a[0] + (b[0] - a[0]) * u, a[1] + (b[1] - a[1]) * u];
	};
	const talking = (t: number) =>
		!inPhoto(t) && !(t >= P.ms && take.order === "talkFirst");
	const holding = (t: number) =>
		inPhoto(t) || (t >= P.ms && take.order === "talkFirst");
	const setAt = (t: number) =>
		!talking(t) ? "photo" : podium ? "podium" : chairs.length;
	const seen: PressSeen = {
		jerseys: (t) =>
			holding(t)
				? pids.flatMap((pid) => {
						const body = bodies.get(pid);
						return body
							? [
									{
										pid,
										hands: handsOf(stateOf(pid, t), body),
										swing: swingOf(pid, t, body),
									},
								]
							: [];
					})
				: [],
		balls: (t) =>
			take.balls && holding(t)
				? execs
						.filter((k) => k !== "owner")
						.map((k) => {
							const pid = EXEC_PID[k];
							const body = castBody.get(pid)!;
							const st = withBody(stateOf(pid, t), body);
							const sk = skeleton(body, poseOf(st));
							const h = sk.armR.end;
							return bodyPoint(st, { f: h.f + 0.12, s: h.s, u: h.u + 0.42 });
						})
				: [],
		table: (t) => !podium && talking(t),
		podium: (t) => podium && talking(t),
		hide: (t) => hideOf(setAt(t)),
	};

	const k0 = (narrow: boolean) => (narrow ? 0.82 : 1);
	const photoCuts = (() => {
		const n = take.shots.length;
		const len = P.photo.t1 - P.photo.t0;
		// (The first and last held a little longer.)
		const w = take.shots.map((_, i) => (i === 0 || i === n - 1 ? 1.25 : 1));
		const sum = w.reduce((a, b) => a + b, 0);
		let t = P.photo.t0;
		return take.shots.map((shot, i) => {
			const t0 = t;
			t += (len * w[i]!) / sum;
			return { shot, t0, t1: i === n - 1 ? P.photo.t1 : t };
		});
	})();
	type TalkCut = { shot: TalkShot; t0: number; t1: number };
	const talkCuts = ((): TalkCut[] => {
		const { t0, t1 } = P.talk;
		const first = swap;
		const mid = P.himTalk[0] + 1400;
		// (All of them; in on the general manager as he speaks; and him.)
		const gmIn = t0 + Math.round((first - t0) * 0.5);
		const gmFirst: TalkCut[] = [
			{ shot: "table", t0, t1: gmIn },
			{ shot: "him", t0: gmIn, t1: first },
		];
		if (podium) {
			return [
				...gmFirst,
				take.twoShot
					? { shot: "two", t0: first, t1: mid }
					: { shot: "table", t0: first, t1: first + 1700 },
				{ shot: "him", t0: take.twoShot ? mid : first + 1700, t1 },
			];
		}
		return take.twoShot && gmSeat
			? [
					...gmFirst,
					{ shot: "two", t0: first, t1: mid },
					{ shot: "him", t0: mid, t1 },
				]
			: [...gmFirst, { shot: "him", t0: first, t1 }];
	})();
	const gmTall = execOf(beside.gmKind, made.team, made.season).hgt / 12;
	const starTall = (made.players[0]?.hgt ?? 78) / 12;
	const tallest = Math.max(
		starTall,
		...made.players.slice(0, MAX_ON_STAGE).map((p) => (p.hgt ?? 78) / 12),
		...execCast.map((m) => m.hgt / 12),
	);
	const standXs = [
		AT_PODIUM.x,
		...beside.players.map((p) => p.at.x),
		...beside.rest.map((p) => p.at.x),
	];
	// Where the head of whoever has the floor is: the general manager's, and
	// then his.
	const first = podium ? EXEC_PID[beside.gmKind] : talker;
	const speaking = (t: number): Pt3 => {
		const pid = t < swap ? (first ?? star.pid) : star.pid;
		const body = bodies.get(pid) ?? castBody.get(pid) ?? bodyOf();
		return headOf(pid, t, body).head;
	};
	// The pictures of them, each framed off where all of their heads are:
	// nobody cut in half by the side of one.
	const photos = filmed(
		photoCuts.map((c) => ({
			ms: c.t1 - c.t0,
			cam: (u: number) =>
				photoCam(c.shot, take, row, star, u, 1, tallest, starTall),
			stay: true as const,
		})),
		P.photo.t1 - P.photo.t0,
		(t) =>
			[...pids, ...execs.map((k) => EXEC_PID[k])].map((pid) => {
				const body = bodies.get(pid) ?? castBody.get(pid) ?? bodyOf();
				return headOf(pid, P.photo.t0 + t, body);
			}),
		undefined,
		TRIPOD,
	);
	const cameraAt = (t: number, narrow: boolean): Cam => {
		const k = k0(narrow);
		const tt = Math.min(t, P.ms - 1);
		if (inPhoto(tt)) {
			return photos(tt - P.photo.t0, narrow);
		}
		const c = talkCuts.find((c) => tt < c.t1) ?? talkCuts.at(-1)!;
		// (Nobody steadied across the cut from one of them to the other.)
		const on = steady(
			(t) => speaking(Math.min(c.t1 - 1, Math.max(c.t0, t))),
			tt,
			900,
		);
		const u = settling((tt - c.t0) / (c.t1 - c.t0));
		const cam = podium
			? podiumCam(
					c.shot,
					take,
					standXs,
					beside.players[0]!.at,
					on,
					tt < swap ? gmTall : starTall,
					u,
					k,
				)
			: talkCam(c.shot, take, chairs, starSeat, gmSeat, on, u, k);
		return held(cam, t, 0, TRIPOD);
	};

	// The flashes: going off all through the pictures, more once they are
	// held up - from the cameras of the photographers in front; at the table,
	// now and then from the sides.
	const flashes = (t: number): Pt3[] => {
		const slot = Math.floor(t / FLASH_MS);
		const out: Pt3[] = [];
		const photo = inPhoto(t);
		const share = photo ? (t >= P.held ? 0.42 : 0.2) : 0.05;
		for (let i = 0; i < 3; i++) {
			if (unit(slot * 3 + i) >= share) {
				continue;
			}
			const p = pit[Math.floor(unit(slot * 7 + i + 1000) * pit.length)]!;
			const at = photo ? p.photo : p.talk;
			if (at) {
				out.push(at);
			}
		}
		return out;
	};

	return {
		show: { tl, parts: [tl] },
		ms: P.ms,
		moment: (t, bodyFor) => ({
			t,
			players: pids.map((pid) => {
				const body = bodyFor(pid);
				bodies.set(pid, body);
				return withBody(stateOf(pid, t), body);
			}),
			ball: NO_BALL,
		}),
		aim: (t, narrow) => shotOf(cameraAt(t, narrow)),
		crew: () => false,
		flashes,
		cast: execCast,
		castAt: (t) =>
			execs.map((k) => {
				const pid = EXEC_PID[k];
				return withBody(stateOf(pid, t), castBody.get(pid)!);
			}),
		// (Him, pleased to have picked the place or getting used to it; those
		// who got him.)
		mood: (pid) =>
			pid < 0 ? GOT_HIM : made.kind === "trade" ? TRADED : SIGNED,
		take,
		plan: P,
		lineup: row,
		chairs,
		seats,
		house: {
			lens: (t) =>
				lensOf(take, [...lookTimes].reverse().find((l) => l.t <= t)?.d ?? 0),
			crowd: REPORTERS,
			asks: (t) =>
				talking(t)
					? Math.floor(take.asked[t < swap ? 0 : 1] * REPORTERS.length)
					: undefined,
		},
		seen,
	};
};
