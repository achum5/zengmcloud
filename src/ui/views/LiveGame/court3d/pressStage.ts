import type { Race } from "../../../../common/types.ts";
import { makeCourtRng } from "../courtRng.ts";
import type { Authored } from "./authored.ts";
import { coachDress, crewBody, faceFor, type CrewMember } from "./crew.ts";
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
import { poseAt, skeleton, type AnimName, type Body } from "./poses.ts";
import {
	cameraman,
	mediaMan,
	photographer,
	PRESS_CORPS,
	reporter,
	REPORTER_PID,
} from "./teamDay/podiumScene.ts";
import type { Room, RoomSpot } from "./teamDay/room.ts";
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
// too sometimes, a ball in their hands now and then; the photographers
// crowded in on the floor in front of the stage. And at the table, the
// microphones in front of them (or stood at the lectern), the general
// manager saying a few words and him answering - the reporters in their rows
// listening, the TV cameras at the back of the room.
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
	lh: 3.75,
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
// Where they stand for the pictures (where the table is, taken away).
const ROW_Y = -11.5;
// The chairs at the table: how far from the wall, how high their seats.
export const SEAT_Y = ROOM.tgy - ROOM.td / 2 - 1.0;
const SEAT_Z = ROOM.rz + 1.6;
// The table's front.
export const TABLE_FRONT = ROOM.tgy + ROOM.td / 2;
// The lectern, for whoever is speaking at it, the others stood either side
// of it: its middle, how wide, deep and high (over the stage); where the
// one speaking at it stands, and how far apart the rest stand beside it.
export const PODIUM = { x: 0, y: ROOM.lgy, w: 2.2, d: 1.5, h: ROOM.lh };
export const AT_PODIUM: Pt = { x: 0, y: ROOM.lgy - PODIUM.d / 2 - 1.0 };
const BESIDE_GAP = 2.8;
const BESIDE_FROM = 3.0;

export const groundAt = (x: number, y: number): number =>
	x >= RISER.x0 && x <= RISER.x1 && y >= RISER.y0 && y <= RISER.y1
		? RISER.h
		: 0;

// Which of the tables for so many at it.
export const tableFor = (n: number) => (n <= 3 ? 0 : n === 4 ? 1 : 2);
// Where so many chairs are, left to right.
export const seatXs = (n: number) =>
	Array.from({ length: n }, (_, i) => (i - (n - 1) / 2) * SEAT_GAP);
const chairIndex = (x: number) =>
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

export type PressTeam = {
	tid: number;
	region?: string;
	name?: string;
	abbrev?: string;
	colors: [string, string, string];
};
const keyOf = (team: PressTeam) =>
	`${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;

// A suit made as cloth (see meshBody.ts STAFF_WEAR): what a man has on, its
// jacket and trousers made as a suit's.
const suited = (worn: CrewMember["dress"]): CrewMember["dress"] =>
	worn.outfit?.shirt
		? { ...worn, outfit: { ...worn.outfit, cloth: "suit" } }
		: worn;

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
		return { ...gm, pid: EXEC_PID.gm, dress: suited(gm.dress) };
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
		dress: suited({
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
		return a.exec && b.exec ? 2.7 : a.exec || b.exec ? 3.0 : 3.4;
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
const KNEEL_ROW = [-6.6, 3.2, 7.8];
const STAND_ROW = [-10.4, -4.4, 3.6, 9.8];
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
				y: -6.5 + rng() * 0.7,
			},
			kneel: true,
		})),
		...STAND_ROW.map((dx) => ({
			at: { x: dx + (rng() - 0.5) * 1.2, y: -4.4 + rng() * 0.9 },
			kneel: false,
		})),
	];
};

// ---- the timeline -------------------------------------------------------------

const yawTo = (from: Pt, to: Pt) => Math.atan2(to.y - from.y, to.x - from.x);
const FACING = Math.PI / 2;
// (Toward the cameras, a little in toward the middle of the room.)
const toRoom = (at: Pt) => yawTo(at, { x: 0, y: 26 });
// Looking off at the photographers to one side or the other.
const LOOK_TURN = 0.26;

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
const photoCam = (
	shot: PhotoShot,
	take: PressTake,
	row: Lineup,
	star: Placed,
	u: number,
	k: number,
): Cam => {
	const s = take.side;
	const x0 = row[0]!.x;
	const x1 = row.at(-1)!.x;
	const span = x1 - x0;
	const midX = (x0 + x1) / 2;
	const z = RISER.h;
	// (A slow push in, all through it.)
	const push = 1 - 0.07 * u;
	switch (shot) {
		case "wide":
			return {
				at: { x: midX + 3.2 * s, y: 14.6, z: 8.8 },
				look: { x: midX + 0.3 * s, y: ROW_Y, z: z + 4.0 },
				width: Math.max(18, span + 9) * push * k,
			};
		case "medium":
			return {
				at: { x: midX + 1.4 * s, y: 1.4, z: 7.3 },
				look: { x: midX, y: ROW_Y, z: z + 4.4 },
				width: Math.max(11, span + 3.4) * push * k,
			};
		case "close":
			return {
				// (His head and his number both in it.)
				at: { x: star.x + 0.8 * s, y: -1.8, z: 6.7 },
				look: { x: star.x + 0.1 * s, y: ROW_Y + 0.8, z: z + 4.75 },
				width: 7.8 * push * k,
			};
		case "angle":
			return {
				// (Some 45 degrees off: a steeper one has them all in each
				// other's way. Over the photographers stood at the front.)
				at: { x: midX + 8.5 * s, y: -1.0, z: 7.4 },
				look: { x: midX - 0.5 * s, y: ROW_Y, z: z + 4.4 },
				width: Math.max(12, span * 0.85 + 4) * push * k,
			};
		case "pit":
			return {
				at: { x: midX - 1.2 * s, y: -2.6, z: 4.7 },
				look: { x: midX + 0.3 * s, y: ROW_Y, z: z + 4.3 },
				width: Math.max(13, span + 5) * push * k,
			};
	}
};

// At the table: from the back of the room on all of it; across from off to
// the side on him and the general manager; tight on him at his microphone.
const talkCam = (
	shot: "table" | "two" | "him",
	take: PressTake,
	seats: Seats,
	him: Placed,
	gm: Placed | undefined,
	u: number,
	k: number,
): Cam => {
	const s = take.side;
	const x0 = seats[0]!.x;
	const x1 = seats.at(-1)!.x;
	const midX = (x0 + x1) / 2;
	const push = 1 - 0.06 * u;
	// (Their faces, sat.)
	const sz = SEAT_Z + 2.55;
	if (shot === "table") {
		return {
			at: { x: midX + 2.2 * s, y: 14.2, z: 8.2 },
			look: { x: midX + 0.2 * s, y: SEAT_Y + 1.4, z: ROOM.rz + 3.5 },
			width: Math.max(14, x1 - x0 + 8) * push * k,
		};
	}
	if (shot === "two" && gm) {
		const mx = (him.x + gm.x) / 2;
		const toward = Math.sign(gm.x - him.x) || 1;
		return {
			at: { x: mx - 7.5 * toward, y: -1.2, z: 6.2 },
			look: { x: mx + 0.4 * toward, y: SEAT_Y + 0.6, z: sz },
			width: 8.6 * push * k,
		};
	}
	return {
		at: { x: him.x + 1.4 * s, y: -2.6, z: 5.9 },
		look: { x: him.x + 0.15 * s, y: SEAT_Y + 0.5, z: sz - 0.15 },
		width: 6.8 * push * k,
	};
};

// Or at the lectern: from the back of the room on all of them; across from
// off to the side on him at it and the general manager stood beside it;
// tight on whoever is at it.
const podiumCam = (
	shot: "table" | "two" | "him",
	take: PressTake,
	xs: number[],
	gm: Pt,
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
			at: { x: midX + 2.2 * s, y: 14.2, z: 8.4 },
			look: { x: midX + 0.2 * s, y: AT_PODIUM.y + 1, z: RISER.h + 4.2 },
			width: Math.max(14, x1 - x0 + 7) * push * k,
		};
	}
	if (shot === "two") {
		const mx = (AT_PODIUM.x + gm.x) / 2;
		const toward = Math.sign(gm.x - AT_PODIUM.x) || 1;
		return {
			at: { x: mx - 7.5 * toward, y: -1.2, z: sz + 0.7 },
			look: { x: mx + 0.4 * toward, y: AT_PODIUM.y + 0.6, z: sz },
			width: 9.2 * push * k,
		};
	}
	return {
		at: { x: AT_PODIUM.x + 1.4 * s, y: -2.6, z: sz + 0.6 },
		look: { x: AT_PODIUM.x + 0.15 * s, y: AT_PODIUM.y + 0.5, z: sz - 0.1 },
		width: 6.6 * push * k,
	};
};

const smooth = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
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

// Sat in a chair: his hips this high over its seat, a little behind its
// middle.
const HIPS_OVER = 0.22;
const HIPS_BACK = 0.1;
// The reporters' rows and the TV cameras (see press.py), if the room's own
// spots aren't to hand.
const ROWS_Y = [-0.8, 2.4, 5.6, 8.8];
const COLS_X = [
	-12.4, -10.4, -8.4, -6.4, -4.4, -2.4, 2.4, 4.4, 6.4, 8.4, 10.4, 12.4,
];
const CAMS_X = [-6.8, -2.3, 2.3, 6.8];
const roomSpots = (room: Room | undefined) => {
	const kinds = ["seat", "row", "cam", "pr", "lectern", "door"] as const;
	const of = (k: (typeof kinds)[number]) =>
		room?.spots.filter((s) => kinds[s.kind] === k) ?? [];
	const rows: RoomSpot[] =
		of("row").length > 0
			? of("row")
			: ROWS_Y.flatMap((y) =>
					COLS_X.map((x) => ({ x, y, z: 1.5, angle: FACING, kind: 1 })),
				);
	const cams: RoomSpot[] =
		of("cam").length > 0
			? of("cam")
			: CAMS_X.map((x) => {
					const aim = { x: x * 0.2, y: SEAT_Y + 0.1 };
					const a = yawTo({ x, y: 11.9 }, aim);
					return {
						x: x - Math.cos(a) * 2.4,
						y: 11.9 - Math.sin(a) * 2.4,
						z: 0,
						angle: a,
						kind: 2,
					};
				});
	return {
		rows,
		cams,
		pr: of("pr")[0] ?? {
			x: -13.3,
			y: -6.4,
			z: 0,
			angle: yawTo({ x: -13.3, y: -6.4 }, { x: -2, y: -2 }),
			kind: 3,
		},
	};
};

// What a reporter does through it: watching, filming it on his phone,
// taking it down - turned to whoever has the floor.
const WATCH: [AnimName, AnimName][] = [
	["sitListen", "planePhone"],
	["planePhone", "sitListen"],
	["sitListen", "sitListen"],
	["planePhone", "planePhone"],
];

// ---- all of it ------------------------------------------------------------------

export type PressMade = {
	eid: number;
	season: number;
	team: PressTeam;
	// (Their heights, inches: for the cameras in close on him.)
	players: { pid: number; race?: Race; hgt?: number }[];
};

// Where everybody's hands are, as the picture last had them: for the jerseys
// and the balls in them (see pressVenue.ts).
export type Hands = { r: Pt3; l: Pt3 };
export type PressSeen = {
	// The players holding up their jerseys at t, and their hands.
	jerseys: (t: number) => { pid: number; hands: Hands }[];
	// The execs with a ball in their hands at t, and where it is.
	balls: (t: number) => Pt3[];
	// The table, the chairs at it, at t - or the podium.
	table: (t: number) => boolean;
	podium: (t: number) => boolean;
	// What of the room is left out at t (see hideOf).
	hide: (t: number) => number;
};

const MAX_ON_STAGE = 4;

export const stagePress = (
	made: PressMade,
	take: PressTake = takeOf(made.eid, made.team.tid),
	room?: Room,
): Pick<
	Authored,
	"show" | "ms" | "moment" | "aim" | "crew" | "flashes" | "cast" | "castAt"
> & {
	take: PressTake;
	plan: PressPlan;
	lineup: Lineup;
	seats: Seats;
	seen: PressSeen;
} => {
	const pids = made.players.slice(0, MAX_ON_STAGE).map((p) => p.pid);
	const P = planOf(take);
	const row = lineupOf(take, pids);
	const seats = seatsOf(take, pids);
	const execs = [...take.left, ...take.right];
	const execCast = execs.map((k) => execOf(k, made.team, made.season));
	const star: Placed = row.find((r) => r.pid === pids[0])!;
	const starSeat: Placed = seats.find((r) => r.pid === pids[0])!;
	const gmSeat: Placed | undefined =
		seats.find((r) => r.exec === "gm") ?? seats.find((r) => r.exec);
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
		const anim: AnimName = take.balls
			? kind === "owner"
				? "execFolded"
				: "execBall"
			: kind === "coach"
				? "execFolded"
				: "easyGrin";
		// (Their hands free: clapping him as his jersey comes up.)
		const claps = !take.balls && P.up >= P.photo.t0;
		return photoBeats(r, r.pid, [
			{ t0: P.photo.t0, anim },
			...(claps
				? [
						{ t0: P.up + 150, anim: "clap" as const },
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
		if (!talks) {
			return [{ t0, t1, at, yaw, anim: "sitListen" }];
		}
		const out: Beat[] = [];
		if (talks[0] > t0) {
			out.push({ t0, t1: talks[0], at, yaw, anim: "sitListen" });
		}
		out.push({ t0: talks[0], t1: talks[1], at, yaw, anim: "sitTalk" });
		if (talks[1] < t1) {
			out.push({ t0: talks[1], t1, at, yaw, anim: "sitListen" });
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
				{ t0: swap, t1, at: after, yaw: besideYaw(after), anim: "execFolded" },
			];
		}
		if (pid === star.pid) {
			return [
				{ t0, t1: swap, at, yaw: besideYaw(at), anim: "easyGrin" },
				{ t0: swap, t1, at: AT_PODIUM, yaw: FACING, anim: "podiumTalk" },
			];
		}
		const exec = beside.rest.find((p) => p.pid === pid)?.exec;
		const anim: AnimName = exec === "coach" ? "execFolded" : "easyGrin";
		return [{ t0, t1, at, yaw: besideYaw(at), anim }];
	};
	// Each one's two parts, kept apart: across the cut between them nobody
	// is eased from sitting to standing.
	type Parts = { photo: Beat[]; talk: Beat[] };
	const whole = (photo: Beat[], talk: Beat[]): Parts => ({ photo, talk });
	const beats = new Map<number, Parts>();
	// Who is sat in a chair at the table through the talk.
	const sitting = new Set<number>();
	for (const r of row) {
		const seat = seats.find((s) => s.pid === r.pid);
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

	// THE PHOTOGRAPHERS: on their knees and on their feet in front of the
	// stage for the pictures; a few off to the sides at the table.
	const key = keyOf(made.team);
	const pit = pitOf(take);
	const press = pit.map((p, i) => {
		const m = photographer(i, `${key}|${made.eid}`);
		const aim = row[Math.floor(unit(i * 13 + made.eid) * row.length)]!;
		const side = SIDE_SPOTS[i];
		const sideAim = podium
			? AT_PODIUM
			: seats[i % 2 === 0 ? 0 : seats.length - 1]!;
		const photo: Beat[] = [
			{
				t0: P.photo.t0,
				t1: P.photo.t1,
				at: p.at,
				yaw: yawTo(p.at, aim),
				anim: p.kneel ? "kneelShoot" : "shootStand",
			},
		];
		const talk: Beat[] = [
			{
				t0: P.talk.t0,
				t1: P.talk.t1,
				at: side ?? AWAY,
				yaw: side ? yawTo(side, sideAim) : 0,
				anim: i % 2 === 0 ? "shootStand" : "easy",
			},
		];
		return { m, beats: whole(photo, talk), kneel: p.kneel };
	});

	// THE REPORTERS in their rows - the front ones fuller, nearer the aisle -
	// watching, filming on their phones; THE TV CAMERAS' men behind them;
	// THE TEAM'S MEDIA MAN by the end of the stage.
	const sp = roomSpots(room);
	const rng = makeCourtRng(`press|room|${made.eid}|${made.team.tid}`);
	const want = 14 + Math.floor(rng() * 6);
	const perRow = COLS_X.length;
	const order = sp.rows
		.map((s, i) => {
			const r = Math.floor(i / perRow);
			const inner = Math.abs(s.x) < 7 ? 0.15 : 0;
			return { i, r: rng() * (1 - r * 0.2 + inner) };
		})
		.toSorted((a, b) => b.r - a.r)
		.slice(0, Math.min(want, sp.rows.length))
		.map(({ i }) => i)
		.toSorted((a, b) => a - b);
	const corps = Array.from({ length: PRESS_CORPS }, (_, k) => ({
		k,
		r: rng(),
	}))
		.toSorted((a, b) => a.r - b.r)
		.map(({ k }) => k);
	type Still = { m: CrewMember; beats: Beat[]; hips?: number };
	const still: Still[] = [];
	order.forEach((i, n) => {
		const s = sp.rows[i]!;
		const m = {
			...reporter(key, corps[n % PRESS_CORPS]!),
			pid: REPORTER_PID - n,
		};
		const [a, b] = WATCH[Math.floor(rng() * WATCH.length)]!;
		const at = {
			x: s.x - Math.cos(s.angle) * HIPS_BACK,
			y: s.y - Math.sin(s.angle) * HIPS_BACK,
		};
		// (The photo part and the talk each their own thing.)
		const first = P.photo.t0 < P.talk.t0 ? P.photo : P.talk;
		const second = first === P.photo ? P.talk : P.photo;
		const [aFirst, aSecond] = first === P.photo ? [a, b] : [b, a];
		still.push({
			m,
			beats: [
				{ t0: first.t0, t1: first.t1, at, yaw: s.angle, anim: aFirst },
				{ t0: second.t0, t1: second.t1, at, yaw: s.angle, anim: aSecond },
			],
			hips: s.z + HIPS_OVER,
		});
	});
	sp.cams.forEach((c, n) => {
		const m = cameraman(n, key);
		still.push({
			m,
			beats: [
				{
					t0: 0,
					t1: P.ms,
					at: c,
					yaw: c.angle,
					anim: n % 2 === 0 ? "easy" : "crossed",
				},
			],
		});
	});
	{
		const m = mediaMan(made.team);
		still.push({
			m,
			beats: [
				{ t0: 0, t1: P.ms, at: sp.pr, yaw: sp.pr.angle, anim: "crossed" },
			],
		});
	}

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
		[...execCast, ...press.map((p) => p.m), ...still.map((s) => s.m)].map(
			(m) => [m.pid, crewBody(m)],
		),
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
	// Sat in a chair (on the stage or in the rows): his hips at the seat's,
	// his feet on the floor under it - the same whatever he does in it.
	const lifts = new Map<number, number>();
	const sitLift = (pid: number, body: Body, hips: number, floor: number) => {
		let z = lifts.get(pid);
		if (z === undefined) {
			const pelvis = skeleton(body, poseAt("sitListen", 0)).pelvis.u;
			z = Math.min(floor + 0.45, Math.max(floor - 0.15, hips - pelvis));
			lifts.set(pid, z);
		}
		return z;
	};
	const stateOf = (pid: number, t: number, body: Body | undefined) => {
		const parts = beats.get(pid)!;
		const part = partOf(parts, t);
		if (part === parts.talk && sitting.has(pid) && body) {
			const z = sitLift(pid, body, SEAT_Z + HIPS_OVER, RISER.h);
			return castState(pid, part, t, () => z);
		}
		return castState(pid, part, t, groundAt);
	};
	const handsOf = (st: PlayerState, body: Body): Hands => {
		const placed = withBody(st, body);
		const sk = skeleton(body, poseOf(placed));
		return {
			r: bodyPoint(placed, sk.armR.end),
			l: bodyPoint(placed, sk.armL.end),
		};
	};
	const talking = (t: number) =>
		!inPhoto(t) && !(t >= P.ms && take.order === "talkFirst");
	const holding = (t: number) =>
		inPhoto(t) || (t >= P.ms && take.order === "talkFirst");
	const setAt = (t: number) =>
		!talking(t) ? "photo" : podium ? "podium" : seats.length;
	const seen: PressSeen = {
		jerseys: (t) =>
			holding(t)
				? pids.flatMap((pid) => {
						const body = bodies.get(pid);
						return body
							? [{ pid, hands: handsOf(stateOf(pid, t, body), body) }]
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
							const st = withBody(stateOf(pid, t, body), body);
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
	type TalkCut = { shot: "table" | "two" | "him"; t0: number; t1: number };
	const talkCuts = ((): TalkCut[] => {
		const { t0, t1 } = P.talk;
		const first = swap;
		const mid = P.himTalk[0] + 1400;
		if (podium) {
			// (All of them; in on the general manager at it; and him.)
			const gmIn = t0 + Math.round((first - t0) * 0.5);
			return [
				{ shot: "table", t0, t1: gmIn },
				{ shot: "him", t0: gmIn, t1: first },
				take.twoShot
					? { shot: "two", t0: first, t1: mid }
					: { shot: "table", t0: first, t1: first + 1700 },
				{ shot: "him", t0: take.twoShot ? mid : first + 1700, t1 },
			];
		}
		return take.twoShot && gmSeat
			? [
					{ shot: "table", t0, t1: first },
					{ shot: "two", t0: first, t1: mid },
					{ shot: "him", t0: mid, t1 },
				]
			: [
					{ shot: "table", t0, t1: first },
					{ shot: "him", t0: first, t1 },
				];
	})();
	const gmTall = execOf(beside.gmKind, made.team, made.season).hgt / 12;
	const starTall = (made.players[0]?.hgt ?? 78) / 12;
	const standXs = [
		AT_PODIUM.x,
		...beside.players.map((p) => p.at.x),
		...beside.rest.map((p) => p.at.x),
	];
	const cameraAt = (t: number, narrow: boolean): Cam => {
		const k = k0(narrow);
		const tt = Math.min(t, P.ms - 1);
		if (inPhoto(tt)) {
			const c = photoCuts.find((c) => tt < c.t1) ?? photoCuts.at(-1)!;
			return photoCam(
				c.shot,
				take,
				row,
				star,
				smooth((tt - c.t0) / (c.t1 - c.t0)),
				k,
			);
		}
		const c = talkCuts.find((c) => tt < c.t1) ?? talkCuts.at(-1)!;
		if (podium) {
			return podiumCam(
				c.shot,
				take,
				standXs,
				beside.players[0]!.at,
				tt < swap ? gmTall : starTall,
				smooth((tt - c.t0) / (c.t1 - c.t0)),
				k,
			);
		}
		return talkCam(
			c.shot,
			take,
			seats,
			starSeat,
			gmSeat,
			smooth((tt - c.t0) / (c.t1 - c.t0)),
			k,
		);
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
			const n = Math.floor(unit(slot * 7 + i + 1000) * press.length);
			const p = press[n]!;
			const st = castState(p.m.pid, partOf(p.beats, t), t, groundAt);
			if (st.y < -ROOM.hy) {
				continue;
			}
			out.push(
				bodyPoint(st, {
					f: 0.9,
					s: 0,
					u: p.kneel && photo ? 3.4 : 5.45,
				}),
			);
		}
		return out;
	};

	// The rest of the room, sat or stood where they are all through it.
	const stillState = (s: Still, t: number) => {
		const body = castBody.get(s.m.pid)!;
		if (s.hips === undefined) {
			return castState(s.m.pid, s.beats, t, () => 0);
		}
		const z = sitLift(s.m.pid, body, s.hips, 0);
		return castState(s.m.pid, s.beats, t, () => z);
	};
	const tt = (t: number) => Math.min(t, P.ms);

	return {
		show: { tl, parts: [tl] },
		ms: P.ms,
		moment: (t, bodyFor) => ({
			t,
			players: pids.map((pid) => {
				const body = bodyFor(pid);
				bodies.set(pid, body);
				return withBody(stateOf(pid, t, body), body);
			}),
			ball: NO_BALL,
		}),
		aim: (t, narrow) => shotOf(cameraAt(t, narrow)),
		crew: () => false,
		flashes,
		cast: [...execCast, ...press.map((p) => p.m), ...still.map((s) => s.m)],
		castAt: (t) => [
			...execs.map((k) => stateOf(EXEC_PID[k], t, castBody.get(EXEC_PID[k]))),
			...press.map((p) => castState(p.m.pid, partOf(p.beats, t), t, groundAt)),
			...still.map((s) => stillState(s, tt(t))),
		],
		take,
		plan: P,
		lineup: row,
		seats,
		seen,
	};
};
