import type { Authored } from "./authored.ts";
import {
	filmed,
	type People,
	type Seen,
	seenOf,
	type Take,
	type Walls,
} from "./camerawork.ts";
import { crewBody } from "./crew.ts";
import type { CrewMember } from "./crewWho.ts";
import type { CourtTimeline } from "./director.ts";
import { lookOf } from "./draftGuests.ts";
import type { Kid } from "./draftKin.ts";
import { withBody, type PlayerState } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import {
	boardCam,
	castState,
	centerpiece,
	familyOf,
	groundAt,
	kinAt,
	kinOf,
	mix3,
	NO_BALL,
	OPENING,
	OPENING_LOOK,
	OPENING_WIDTH,
	placesOf,
	satAt,
	podiumCam,
	seatAt,
	seatsOf,
	shotOf,
	TABLES,
	takeOf,
	turnedFor,
	type Beat,
	type Cam,
	type DraftPlaces,
	type DraftRoom,
	type DraftTable,
	type DraftTake,
} from "./draftStage.ts";
import { KIN_WAITING, WAITING } from "./mood.ts";
import { bodyOf, type AnimName, type Body } from "./poses.ts";
import { seatOn } from "./seated.ts";

// THE ROOM BETWEEN PICKS (see draftStage.ts for the room, ClockStage.tsx for
// the page): a team on the clock, its colors on the LED wall and under the
// board, the podium empty - and the cameras where a broadcast has them while
// it waits: over the room's heads at the wall, on the best still on the board
// sat with their families, in close on each of them, up at the board, round
// the room. The same tables, the same families, as when each one's name is
// read (see takeOf). Round and round till the pick is in, and something else
// going on at each table every time round (see WAITS).

// The room (or a pick's scene) asked of the worker at once, and again after
// so long each time it can't be had - the worker can be in the middle of a
// pick, or of a league mate's coming in - before it is given up on.
export const ASK_AGAIN_MS = [0, 800, 2500, 6000];
// How long it runs: as long as anybody will be on the clock.
const CLOCK_MS = 6 * 60 * 60 * 1000;

export type ClockShot =
	| { kind: "board"; side: -1 | 0 | 1 }
	| { kind: "room"; side: -1 | 0 | 1 }
	| { kind: "wall" }
	| { kind: "podium" }
	// (`close`: him alone, after his table.)
	| { kind: "prospect"; i: number; close?: true };

// Once round: what the cameras are on, and how long (ms).
const SHOTS = [
	["wall", 4500],
	["table0", 9000],
	["close0", 5000],
	["board", 5500],
	["table1", 9000],
	["close1", 5000],
	["room", 5000],
] as const;
type ShotName = (typeof SHOTS)[number][0];
const startOf = (name: ShotName) => {
	let t = 0;
	for (const [n, ms] of SHOTS) {
		if (n === name) {
			break;
		}
		t += ms;
	}
	return t;
};
export const CLOCK_LOOP = SHOTS.reduce((a, [, ms]) => a + ms, 0);
// It is all the same again after so many times round.
export const CLOCK_ROUNDS = 4;

const shotAs = (
	name: ShotName,
	round: number,
	prospects: number,
): ClockShot => {
	const side = round % 2 === 0 ? 1 : -1;
	switch (name) {
		case "wall":
			return { kind: "wall" };
		case "board":
			return { kind: "board", side: ([1, -1, 0] as const)[round % 3]! };
		case "room":
			return { kind: "room", side };
		default: {
			const i = name.endsWith("0") ? 0 : 1;
			return i >= prospects
				? { kind: "podium" }
				: {
						kind: "prospect",
						i,
						...(name.startsWith("close") ? { close: true as const } : {}),
					};
		}
	}
};

// What the cameras are on at t (and from when to when, in the loop), with
// so many prospects to go to.
export const clockShotAt = (
	t: number,
	prospects: number,
): { shot: ClockShot; t0: number; t1: number } => {
	const round = Math.floor(t / CLOCK_LOOP);
	const u = t - round * CLOCK_LOOP;
	let t0 = 0;
	for (const [name, ms] of SHOTS) {
		if (u < t0 + ms) {
			return { shot: shotAs(name, round, prospects), t0, t1: t0 + ms };
		}
		t0 += ms;
	}
	throw new Error("off the end of the loop");
};

// (And what his family takes after: see draftKin.ts.)
export type ClockProspect = { pid: number } & Kid;
type Seated = {
	pid: number;
	kid: Kid;
	table: DraftTable;
	take: DraftTake;
	g: DraftPlaces;
	k: number;
};

// (His family's own pids: see stageOnTheClock.)
const KIN_PID = -210;

// ---- what goes on at a table ------------------------------------------------

// WAITING ON HIS NAME, as they wait for it in the green room: his hands
// locked in front of his face, and whoever is beside him with a hand on his
// shoulder; on the phone, the table watching him; all of them talking, and a
// laugh out of it; his head down over his phone while they talk. What each
// of them does, from when to when (ms from when the cameras come to the
// table: they are on it, and then on him alone, for ONCE) - the rest of the
// time sat talking, or not.
type Doing = [t0: number, t1: number, anim: AnimName, at?: "him" | "kin"];
type Wait = { him: Doing[]; kin: Doing[]; other: Doing[] };
const WAITS: Wait[] = [
	{
		him: [
			[-6000, 5600, "tableClasp"],
			[5600, 6900, "sitSmile", "kin"],
			[6900, 9200, "tableSit", "kin"],
			[9200, 16_000, "tableClasp"],
		],
		kin: [
			[-6000, 1300, "sitTalk", "him"],
			[1300, 7600, "sitComfort", "him"],
			[7600, 12_000, "sitTalk", "him"],
		],
		other: [[-6000, 14_000, "sitListen", "him"]],
	},
	{
		him: [[-1500, 13_400, "sitCall"]],
		kin: [
			[-3000, 4200, "sitListen", "him"],
			[4200, 9500, "tableSit", "him"],
			[9500, 16_000, "sitTalk", "him"],
		],
		other: [
			[-4000, 3000, "planePhone"],
			[3000, 14_000, "tableSit", "him"],
		],
	},
	{
		him: [
			[-3000, 3800, "sitTalk", "kin"],
			[3800, 5600, "sitLaugh", "kin"],
			[5600, 9000, "tableSit", "kin"],
			[9000, 10_800, "sitSmile"],
			[10_800, 16_000, "sitListen"],
		],
		kin: [
			[-3000, 3500, "sitListen", "him"],
			[3500, 5200, "sitLaugh", "him"],
			[5200, 12_000, "sitTalk", "him"],
		],
		other: [
			[-3000, 4100, "sitListen", "him"],
			[4100, 5900, "sitLaugh"],
			[5900, 12_000, "sitTalk"],
		],
	},
	{
		him: [
			[-5000, 5200, "planePhone"],
			[5200, 9300, "tableSit", "kin"],
			[9300, 11_100, "sitStunned"],
			[11_100, 16_000, "tableClasp"],
		],
		kin: [
			[-5000, 4300, "sitTalk"],
			[4300, 9800, "sitComfort", "him"],
			[9800, 15_000, "sitListen", "him"],
		],
		other: [[-5000, 15_000, "sitTalk", "kin"]],
	},
];
// (Each acted out once, sat; the rest till they are done.)
const PERIOD = CLOCK_LOOP * CLOCK_ROUNDS;
const wrap = (a: number) => Math.atan2(Math.sin(a), Math.cos(a));
// Turned in his chair toward whoever he is with, so far at most (radians).
const TURN_MOST = 0.36;
// (He himself only so much of it, and of his head: his face to the room, the
// stage and the cameras all night.)
const OPEN = 0.4;

const beatsFor = (
	seat: DraftPlaces["seat"],
	doings: (round: number) => Doing[],
	from: number,
	toward: (who: "him" | "kin") => Pt,
	turns: number,
	left = false,
): Beat[] => {
	const beats: Beat[] = [];
	const add = (
		t0: number,
		t1: number,
		anim: AnimName,
		with_?: "him" | "kin",
	) => {
		const to = with_ && toward(with_);
		const off = to
			? wrap(Math.atan2(to.y - seat.y, to.x - seat.x) - seat.yaw)
			: 0;
		const yaw =
			seat.yaw + Math.max(-TURN_MOST, Math.min(TURN_MOST, off * 0.35 * turns));
		beats.push({
			t0,
			t1,
			at: seat,
			yaw,
			anim,
			turn: 700,
			// (His phone at the ear on the aisle's side: his arm not across his
			// face from there.)
			...(anim === "sitCall" && left ? { mirror: true as const } : {}),
			...(to ? { look: lookOf(seat, yaw, to) * turns } : {}),
		});
	};
	let t = 0;
	for (let round = 0; round < CLOCK_ROUNDS; round++) {
		for (const [t0, t1, anim, at] of doings(round)) {
			const a = Math.max(0, round * CLOCK_LOOP + from + t0);
			const b = Math.min(PERIOD, round * CLOCK_LOOP + from + t1);
			if (b <= a) {
				continue;
			}
			if (a > t) {
				add(t, a, "tableSit");
			}
			add(a, b, anim, at);
			t = b;
		}
	}
	if (t < PERIOD) {
		add(t, PERIOD, "tableSit");
	}
	return beats;
};

// ---- the cameras -------------------------------------------------------------

// ON HIS TABLE: from in among the next table's chairs, across it from his
// family - from the one side of it, and the next time round from the other -
// or from the aisle, whichever has their faces clear (degrees round his
// table, as the seats are: see draftStage.ts placesOf; how far out, how high
// up: feet). Then in on him alone: from there, or on a long lens.
type Spot = readonly [deg: number, r: number, z: number];
const TABLE_CAMS: readonly [Spot[], Spot[]] = [
	[
		[62, 7.4, 4.9],
		[70, 7, 5],
		[109, 5.8, 5.1],
	],
	[
		[40, 7.2, 4.8],
		[50, 7.4, 4.9],
		[109, 5.8, 5.1],
	],
];
const CLOSE_CAMS: readonly Spot[] = [
	[109, 5.8, 5.1],
	[80, 5.4, 5],
	[66, 15, 5.4],
	[88, 16, 7],
	[62, 9, 4.9],
	[40, 9, 4.8],
];
// (Going so far round it over the shot, degrees.)
const ROUND = 5;
const TABLE_WIDE = 8;
const CLOSE_WIDE = 4.5;
// Heads at a table, sat: about so high up.
const SAT_HEAD = 4.25;
const HEAD_R = 0.62;
// Whose heads could be in a lens at one of theirs: at tables this near it
// (ft, middle to middle).
const NEXT_TO = 12.5;

const DEG = Math.PI / 180;
const tableCams = (
	g: DraftPlaces,
	on: { x: number; y: number; z: number },
	cams: readonly Spot[],
	wide: number,
	way: 1 | -1,
) =>
	cams.map(([deg, r, z]) => (u: number): Cam => {
		const a = turnedFor(g.side, (deg + way * ROUND * (u - 0.5)) * DEG);
		return {
			at: {
				x: g.table.x + r * Math.cos(a),
				y: g.table.y + r * Math.sin(a),
				z,
			},
			look: on,
			width: wide * (1.03 - 0.08 * u),
		};
	});
// Up at the wall from over the room's heads: the team's logo the size of a
// house.
const wallCam = (u: number): Cam => ({
	at: mix3({ x: 45, y: 38, z: 8.6 }, { x: 47.5, y: 34, z: 8.2 }, u),
	look: { x: 47, y: -10, z: 11.5 },
	width: 50 - 5 * u,
});
// From high in the stands at the back: down the middle, or a corner of it.
const roomCam =
	(side: -1 | 0 | 1) =>
	(u: number): Cam => {
		const [from, to] = OPENING[side];
		return {
			at: mix3(from, to, u),
			look: OPENING_LOOK,
			width: OPENING_WIDTH + 4 - 8 * u,
		};
	};

export const stageOnTheClock = (
	prospects: ClockProspect[],
): Pick<
	Authored,
	| "show"
	| "ms"
	| "moment"
	| "aim"
	| "crew"
	| "cast"
	| "castAt"
	| "leads"
	| "seats"
	| "mood"
> & {
	room: DraftRoom;
	seated: number[];
} => {
	// Each at his own table - two of them at most, and not two at one.
	const seated: Seated[] = [];
	// (Those of their families who are in the game themselves, sat already.)
	const there = new Set<number>();
	for (const p of prospects) {
		const { pid, ...like } = p;
		// (A brother of his still on the board himself is at a table of his
		// own, not at his; and nobody at two tables - their father at the
		// first of his sons', nobody in his place at the other's.)
		const mine = like.real?.filter(
			(r) => !prospects.some((q) => q.pid === r.pid),
		);
		const kid: Kid = mine
			? {
					...like,
					real: mine.filter((r) => !there.has(r.pid)),
					...(mine.some((r) => r.who === "dad" && there.has(r.pid))
						? { noDad: true as const }
						: {}),
				}
			: like;
		const table = kinAt(takeOf(pid), kid);
		const { take } = table;
		const g = placesOf(take);
		if (
			seated.some((s) => s.g.table.x === g.table.x && s.g.table.y === g.table.y)
		) {
			continue;
		}
		seated.push({ pid, kid, table, take, g, k: seated.length });
		for (const r of [table.hugger, table.other, ...table.guests]) {
			if (r) {
				there.add(r.pid);
			}
		}
		if (seated.length === 2) {
			break;
		}
	}
	// His family round him (see kinOf): their own pids, a family apart.
	const kinPid = (k: number, j: number) => KIN_PID - 10 * k - j;
	const cast: CrewMember[] = seated.flatMap((s) => [
		kinOf(s.take.hugger, s.pid, s.kid, kinPid(s.k, 0), s.table.hugger),
		...(s.take.other === "none"
			? []
			: [kinOf(s.take.other, s.pid, s.kid, kinPid(s.k, 1), s.table.other)]),
	]);

	// What each of them is up to, all the way round: a table's own order of
	// WAITS, no two of the tables at the same one.
	const people = seated.map((s) => {
		const from = startOf(s.k === 0 ? "table0" : "table1");
		const first = seated[0]!.pid % WAITS.length;
		const wait = (round: number) =>
			WAITS[
				(((first + round + s.k) % WAITS.length) + WAITS.length) % WAITS.length
			]!;
		const { seat, kinSeat, otherSeat } = s.g;
		const toward = (who: "him" | "kin") => (who === "him" ? seat : kinSeat);
		return {
			...s,
			him: beatsFor(
				seat,
				(r) => wait(r).him,
				from,
				toward,
				OPEN,
				s.g.side === -1,
			),
			kin: beatsFor(kinSeat, (r) => wait(r).kin, from, toward, 1),
			other: beatsFor(otherSeat, (r) => wait(r).other, from, toward, 1),
		};
	});
	const at = (pid: number, beats: Beat[], t: number) =>
		castState(pid, beats, t % PERIOD, groundAt);
	const kinStates = (s: (typeof people)[number], t: number): PlayerState[] => [
		at(kinPid(s.k, 0), s.kin, t),
		...(s.take.other === "none" ? [] : [at(kinPid(s.k, 1), s.other, t)]),
	];

	// (Their own bodies, as the picture asks for them with them.)
	const bodies = new Map<number, Body>(cast.map((m) => [m.pid, crewBody(m)]));
	const usual = bodyOf();
	// Their own guests, and whoever is sat round the tables next to theirs, as
	// far as a camera is concerned: heads not to have in its lens, nor cut in half.
	const satHead = (table: Pt, a: number): Seen => {
		const seat = seatAt(table, a);
		return {
			pid: -1000,
			head: {
				x: seat.x + 0.3 * Math.cos(seat.yaw),
				y: seat.y + 0.3 * Math.sin(seat.yaw),
				z: SAT_HEAD,
			},
			r: HEAD_R,
			fx: Math.cos(seat.yaw),
			fy: Math.sin(seat.yaw),
			worth: 0,
		};
	};
	const others: Seen[] = [
		...seated.flatMap(({ g }) => g.guests.map((a) => satHead(g.table, a))),
		...TABLES.filter(
			(c) =>
				seated.some(
					({ g }) => Math.hypot(c.x - g.table.x, c.y - g.table.y) < NEXT_TO,
				) && !seated.some(({ g }) => c.x === g.table.x && c.y === g.table.y),
		).flatMap((c) => seatsOf(c).map((a) => satHead(c, a))),
	];
	const everybody: People = (t) => [
		...people.flatMap((s) =>
			seatOn(
				[at(s.pid, s.him, t), ...kinStates(s, t)],
				(pid) => bodies.get(pid) ?? usual,
				satAt,
			).map((st) =>
				seenOf(
					st,
					bodies.get(st.pid) ?? usual,
					...(st.pid === s.pid ? [] : [0.45]),
				),
			),
		),
		...others,
	];
	const walls: Walls = {
		unit: 1,
		pos: new Int16Array(),
		index: new Uint16Array(),
		boxes: TABLES.map(centerpiece),
	};
	const cameraAt = filmed(
		Array.from({ length: CLOCK_ROUNDS }).flatMap((_, round) =>
			SHOTS.map(([name, ms]): Take => {
				const shot = shotAs(name, round, seated.length);
				const stay = true;
				switch (shot.kind) {
					case "board":
						return { ms, stay, cam: (u) => boardCam(shot.side, u, 1) };
					case "podium":
						return { ms, stay, cam: (u) => podiumCam(1, u, 1) };
					case "wall":
						return { ms, stay, cam: wallCam };
					case "room":
						return { ms, stay, cam: roomCam(shot.side) };
					case "prospect": {
						const { g } = seated[shot.i]!;
						const way = round % 2 === 0 ? 1 : -1;
						// (Him alone; or between him and his family.)
						const on = shot.close
							? { ...g.seat, z: SAT_HEAD - 0.2 }
							: {
									x: g.seat.x * 0.5 + g.kinSeat.x * 0.4 + g.table.x * 0.1,
									y: g.seat.y * 0.5 + g.kinSeat.y * 0.4 + g.table.y * 0.1,
									z: SAT_HEAD - 0.5,
								};
						return {
							ms,
							stay,
							on: seated[shot.i]!.pid,
							cam: shot.close
								? tableCams(g, on, CLOSE_CAMS, CLOSE_WIDE, way)
								: tableCams(g, on, TABLE_CAMS[round % 2]!, TABLE_WIDE, way),
						};
					}
				}
			}),
		),
		PERIOD,
		everybody,
		walls,
	);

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
		end: CLOCK_MS,
	};

	return {
		show: { tl, parts: [tl] },
		ms: CLOCK_MS,
		seats: satAt,
		moment: (t, bodyFor) => ({
			t,
			players: people.map((s) => {
				const body = bodyFor(s.pid);
				bodies.set(s.pid, body);
				return withBody(at(s.pid, s.him, t), body);
			}),
			ball: NO_BALL,
		}),
		aim: (t, narrow) => shotOf(cameraAt(t, narrow)),
		crew: () => false,
		cast,
		castAt: (t) => people.flatMap((s) => kinStates(s, t)),
		leads: (pid) => pid <= KIN_PID && pid > KIN_PID - 10 * people.length,
		mood: (pid) => (pid < 0 ? KIN_WAITING : WAITING),
		room: {
			families: seated.map((s) => familyOf(s.g, s.pid, s.kid, s.table.guests)),
			upAt: () => false,
			clapAt: () => false,
			jetFrom: Infinity,
			calledAt: Infinity,
		},
		seated: seated.map((s) => s.pid),
	};
};
