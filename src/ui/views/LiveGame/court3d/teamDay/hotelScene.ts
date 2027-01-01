import { makeCourtRng } from "../../courtRng.ts";
import { dress, faceFor, type CrewMember } from "../crewWho.ts";
import type { Beat } from "../draftStage.ts";
import { lightness } from "../colors.ts";
import type { Look } from "../dress.ts";
import type { AnimName } from "../poses.ts";
import { travelDress } from "./busScene.ts";
import type { Room, RoomLook, RoomSpot, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	coachesOf,
	DAY_LOOP,
	hex,
	holds,
	type Leg,
	legsOf,
	loopBeats,
	type Placed,
	type Take,
	type Staged,
	walkBeats,
} from "./stageKit.ts";

// THE TEAM GETTING IN TO ITS HOTEL ON THE ROAD, LATE (see hotel.py for the
// lobby, TeamDayStage.tsx for the page), as the road-trip film has it (the
// project's team-day/refs/road-trip/): the night it flies in - its keys laid
// out for it in envelopes on a table by the elevators, one of its staff
// handing them out; the rest of them waiting on the elevators in their
// hoodies, on their phones, a word to each other; a couple sunk in the sofas
// by the doors; the head coach on his phone; the clerks behind the desk. The
// cameras across the lobby to the elevators, at them waiting, out of the
// elevators' hall to the lobby, the table, the sofas.

// THE LOBBY'S OWN (see hotel.py MATS).
export const HOTEL_STYLE: RoomStyle = {
	albedo: {
		marbleDark: "#1e1918",
		marbleLight: "#e6dccb",
		veneer: "#dbb486",
		joint: "#7d5a36",
		hall: "#d6cba6",
		hallLine: "#a8996c",
		molding: "#efe6cc",
		ceiling: "#f3ede0",
		tray: "#fbf6ea",
		brass: "#a9803f",
		brassDark: "#6b4f28",
		bronze: "#43362a",
		glass: "#1e2a33",
		night: "#000000",
		nightWindow: "#000000",
		lamp: "#ffffff",
		shade: "#ffffff",
		deskWood: "#4a2c1a",
		deskLine: "#7a5236",
		deskTop: "#ddd3c2",
		screen: "#15171a",
		sofa: "#8c7a63",
		cushion: "#9b8970",
		pillow: "#7b2f2c",
		rug: "#4c2f2b",
		rugBorder: "#b99a68",
		curtain: "#6f6a3c",
		tableWood: "#3f281a",
		chest: "#191513",
		cloth: "#f2efe8",
		envelope: "#f5f2ea",
		bottle: "#cfe3ef",
		bottleCap: "#2c5fa8",
		fruitA: "#d9812c",
		fruitB: "#a92a2a",
		fruitC: "#8fae3c",
		bowl: "#e8e6e0",
		cup: "#f1ede4",
		bag: "#1f2a52",
		bagTrim: "#141517",
		zip: "#8a8d92",
		pot: "#e2ddd2",
		soil: "#2c211a",
		leaf: "#35522c",
		stem: "#5a6b3a",
		flower: "#f3ecef",
		mirror: "#a9a48f",
		frameWhite: "#f1ede4",
		artA: "#d58b36",
		artB: "#efe4c8",
		artC: "#33606b",
		artD: "#8f3a2c",
	},
	emit: {
		night: ["#10141f", 0.4],
		nightWindow: ["#d9a55c", 0.5],
		lamp: ["#ffd7a0", 2.4],
		shade: ["#ffe2b8", 0.9],
		// (Too small to have the light on them baked.)
		flower: ["#f3ecef", 0.3],
	},
	lamps: ["lamp", "shade"],
	surface: {
		veneer: "veneer",
		hall: "paint",
		tray: "plaster",
		chest: "gloss",
		curtain: "cloth",
	},
	exposure: 1.2,
};

// Its spots (see hotel.py SPOT_KINDS), and where its elevators' hall is.
const SPOT_KINDS = [
	"sofa",
	"lift",
	"table",
	"desk",
	"stand",
	"cart",
	"staff",
] as const;
const spotsOf = (room: Room) => {
	const of = (kind: (typeof SPOT_KINDS)[number]) =>
		room.spots.filter((s) => SPOT_KINDS[s.kind] === kind);
	return {
		sofas: of("sofa"),
		lifts: of("lift"),
		table: of("table"),
		desk: of("desk"),
		stands: of("stand"),
		carts: of("cart"),
		staff: of("staff")[0],
	};
};
export type HotelTeam = {
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
};
export type HotelPlayer = { pid: number; hurt?: boolean };

// The team's bags on the carts in its colors.
export const hotelLook = (colors: [string, string, string] | undefined) => {
	const bag = hex(colors?.[0] ?? "#1f2a52");
	const look: RoomLook = {
		colors: { bag: lightness(bag) > 0.6 ? "#2a2b30" : bag },
		cove: "#000000",
	};
	return look;
};

// In at night: the team's hoodie and sweats, or his own clothes - never
// shorts, never a suit.
export const hotelDress = (
	pid: number,
	seed: string,
	colors: [string, string, string] | undefined,
	hurt: boolean,
	look: Look,
): Look => travelDress(pid, `hotel|dress|${seed}`, colors, hurt, look, 0);

// THE CLERKS: in the hotel's dark jacket, a white shirt, its tie.
const CLERK_PID = -91;
const clerks = (seed: string, n: number): CrewMember[] =>
	Array.from({ length: n }, (_, k) => {
		const r = makeCourtRng(`clerk|${seed}|${k}`);
		const female = r() < 0.5;
		return {
			pid: CLERK_PID - k,
			role: "staff",
			team: 1,
			hgt: female ? 63 + r() * 6 : 68 + r() * 7,
			weight: female ? 125 + r() * 35 : 160 + r() * 50,
			face: faceFor(`clerk|${seed}|${k}`, female),
			extra: true,
			dress: dress(
				"#1b1d24",
				"#1b1d24",
				{
					sleeves: "long",
					shirt: "#f2f2ee",
					tie: "#6b1f2a",
					trousers: true,
				},
				"#141416",
			),
		};
	});

// Sat on a sofa: his hips this high over its cushion.
const HIPS_OVER = 0.3;
const dirOf = (s: RoomSpot) => ({ x: Math.cos(s.angle), y: Math.sin(s.angle) });
// Stood a little back from a spot, toward where he looks from (the table's
// edge, an elevator's doors).
const back = (s: RoomSpot, d: number) => ({
	x: s.x - dirOf(s).x * d,
	y: s.y - dirOf(s).y * d,
});

// THREE OF THEM ON THE MOVE: in from the doors, his key off the table, and
// down to the elevators - one coming in as the scene starts, one with his key
// already, one in after them. Each starts over on the cut from the last shot
// to the first, in neither where he was nor where he is.
type Pt = { x: number; y: number };
// (Seconds: at the table for the first in, before the one there already goes,
// and before the last one is in.)
const AT_TABLE = 16;
const LEAVES = 15;
const LATER = 37;
const LOOP_S = DAY_LOOP / 1000;
// Not in yet: well out past the doors.
const OUTSIDE: Pt = { x: -30, y: 0 };
// (Clear of the table's end.)
const ROUND_TABLE = 4.6;
const secondsOf = (legs: Leg[]) => legs.reduce((a, l) => a + l.s, 0);
// A man at an elevator's doors (which face across the hall), turned this far
// from them to the lobby, at the hall's near end (+y).
const toLobby = (yaw: number, by: number) =>
	yaw + (Math.cos(yaw) < 0 ? -by : by);

// Waiting: on his phone, a word, back to his phone; a man stood still.
// (His hands loose at his sides or his arms folded: never held in front of
// him like a doorman's.)
const WAITS: [AnimName, number][][] = [
	[
		["standPhone", 16_000],
		["talk", 5000],
		["standPhone", 12_000],
	],
	[
		["easy", 12_000],
		["talk", 4000],
		["crossed", 9000],
	],
	[
		["talk", 6000],
		["easy", 10_000],
		["standPhone", 12_000],
	],
	[
		["standPhone", 26_000],
		["easy", 6000],
	],
];
const SOFA: [AnimName, number][][] = [
	[
		["planePhone", 18_000],
		["planeRest", 8000],
		["planePhone", 10_000],
	],
	[
		["sitLeanBack", 14_000],
		["sitTalk", 5000],
		["sitLaugh", 2500],
		["sitListen", 10_000],
	],
	[
		["planeRest", 12_000],
		["planePhone", 16_000],
	],
];

// The lobby's measures (as hotel.py's ANCHORS, its y turned round - the
// room comes out that way, see roomkit's export_room): its far wall, its
// sides, its height; the elevators' hall's sides and its end (the game's y
// under the lobby's).
const lobbyOf = (a: number[]) => ({
	x1: a[0]!,
	y0: -a[2]!,
	y1: -a[1]!,
	h: a[3]!,
	lx0: a[4]!,
	lx1: a[5]!,
	ly: -a[6]!,
});

export const stageHotel = ({
	room,
	players,
	team,
	seed,
}: {
	room: Room;
	players: HotelPlayer[];
	team: HotelTeam;
	seed: string;
}): Staged => {
	const rng = makeCourtRng(`hotel|${seed}`);
	const spots = spotsOf(room);
	const L = lobbyOf(room.anchors);
	const placed: Placed[] = [];
	const at = (pid: number, beats: Beat[], anim: AnimName, hips?: number) => {
		placed.push({ pid, beats, anim, ...(hips === undefined ? {} : { hips }) });
	};

	// THE STAFF: the head coach by the elevators' hall on his phone, an
	// assistant behind the table handing the keys out, the other by the
	// carts; the clerks at the desk.
	const cast = [...coachesOf(team, 2), ...clerks(seed, 2)];
	const coachSpot = spots.stands.at(-1);
	if (coachSpot) {
		at(
			-11,
			loopBeats(coachSpot, coachSpot.angle, [
				["standPhone", 22_000],
				["talk", 6000],
				["standPhone", 14_000],
			]),
			"standPhone",
		);
	}
	if (spots.staff) {
		at(
			-61,
			loopBeats(spots.staff, spots.staff.angle, [
				["talk", 5000],
				["execFolded", 7000],
				["talk", 4000],
				["execFolded", 9000],
			]),
			"talk",
		);
	}
	const cart = spots.carts[0];
	if (cart) {
		at(
			-62,
			loopBeats(back(cart, 0.4), cart.angle, [
				["execFolded", 14_000],
				["standPhone", 12_000],
			]),
			"execFolded",
		);
	}
	spots.desk.forEach((s, k) => {
		at(
			CLERK_PID - k,
			loopBeats(s, s.angle, [
				["execFolded", 9000 + k * 4000],
				["talk", 5000],
				["execFolded", 12_000],
			]),
			"execFolded",
		);
	});

	// THE PLAYERS, in no order but the day's: three in from the doors for their
	// keys and on to the elevators, one before each of the rest, some about its hall, two or three in
	// the sofas.
	const men = players
		.map((p) => ({ p, r: rng() }))
		.toSorted((a, b) => a.r - b.r);
	const sofas = spots.sofas;
	const nSofa = Math.min(sofas.length, 2 + Math.floor(rng() * 2));
	// (The first three on the move, each to an elevator of his own.)
	const [keyA, keyB = keyA] = spots.table;
	const movers = keyA && keyB ? spots.lifts.slice(0, 3) : [];
	const places: {
		s: RoomSpot;
		kind: "mover" | "lift" | "stand" | "sofa";
	}[] = [
		...movers.map((s) => ({ s, kind: "mover" as const })),
		...spots.lifts
			.slice(movers.length)
			.map((s) => ({ s, kind: "lift" as const })),
		...sofas.slice(0, nSofa).map((s) => ({ s, kind: "sofa" as const })),
		...spots.stands.slice(0, -1).map((s) => ({ s, kind: "stand" as const })),
		...sofas.slice(nSofa).map((s) => ({ s, kind: "sofa" as const })),
	];
	men.forEach(({ p }, k) => {
		const place = places[k];
		if (!place) {
			return;
		}
		const { s, kind } = place;
		if (kind === "sofa") {
			at(
				p.pid,
				loopBeats(s, s.angle, SOFA[k % SOFA.length]!),
				"planePhone",
				s.z + HIPS_OVER,
			);
			return;
		}
		if (kind === "mover") {
			const key = k === 1 ? keyB! : keyA!;
			const stood = back(key, 0.2);
			// (Round the end of the table he is by, its far side from the
			// rest of them, and down the hall to his elevator.)
			const side = k === 1 ? 1 : -1;
			const end = { x: key.x + side * ROUND_TABLE, y: key.y - 1 };
			const lift = back(s, 0.8);
			const on = [
				stood,
				end,
				{ x: end.x, y: L.y0 - 1 },
				{ x: lift.x + (s.x < end.x ? 2 : -2), y: lift.y + 3 },
				lift,
			];
			const legs: Leg[] = [];
			if (k !== 1) {
				const door = { x: 2.5, y: k === 0 ? 3 : 6 };
				if (k === 2) {
					legs.push(...holds(OUTSIDE, 0, LATER, [["easy", 1]]));
				}
				legs.push(...legsOf([door, { x: 18, y: -5 }, stood], "easy"));
			}
			legs.push(
				...holds(stood, key.angle, k === 1 ? LEAVES : AT_TABLE, [
					["talk", 5],
					["easy", 4],
				]),
			);
			if (k === 2) {
				// (Still at it as the loop ends.)
				legs.push(
					...holds(stood, key.angle, LOOP_S - secondsOf(legs), [
						["talk", 1],
						["standPhone", 2],
					]),
				);
			} else {
				const go = legsOf(on, "easy");
				legs.push(
					...go,
					...holds(
						lift,
						toLobby(s.angle, 0.7),
						LOOP_S - secondsOf(legs) - secondsOf(go),
						WAITS[k === 0 ? 0 : 2]!,
					),
				);
			}
			at(p.pid, walkBeats(legs), "easy");
			return;
		}
		// (At an elevator he waits half side on to its doors, turned to the
		// lobby the rest are coming from.)
		const yaw =
			kind === "lift"
				? toLobby(s.angle, 0.4 + 0.7 * rng())
				: s.angle + (rng() - 0.5) * 0.9;
		const steps = WAITS[Math.floor(rng() * WAITS.length)]!;
		at(
			p.pid,
			loopBeats(back(s, kind === "lift" ? 0.8 : 0), yaw, steps),
			steps[0]![0],
		);
	});

	// THE CAMERAS, round the loop: each shot from the first of its places
	// nobody is in the way of.
	const shots: Take[] = [];
	const add = (ms: number, cam: Take["cam"]) => {
		shots.push({ ms, cam });
	};
	const mid = (L.lx0 + L.lx1) / 2;
	// Across the lobby from by the doors, over the sofas, to the elevators.
	add(
		12_000,
		across(
			{ x: 4, y: L.y1 - 6, z: 9 },
			{ x: 7, y: L.y1 - 7, z: 8.5 },
			{ x: mid, y: L.y0 + 6, z: 4 },
			34,
			30,
		),
	);
	// The table, from the hall's mouth: them at it, facing this way.
	const t0 = spots.table[0];
	if (t0) {
		add(
			11_000,
			[
				[t0.x - 5, t0.x - 3.5],
				[t0.x + 9, t0.x + 7.5],
			].map(([x0, x1]) =>
				across(
					{ x: x0!, y: L.y0 + 1.5, z: 6.8 },
					{ x: x1!, y: L.y0 + 1.5, z: 6.6 },
					{ x: t0.x + 1.5, y: t0.y + 0.5, z: 3.6 },
					10,
					8.5,
				),
			),
		);
	}
	// Into the elevators' hall at them waiting: from over the table, under
	// the arch.
	add(
		12_000,
		[0, -2.5, 2.5].map((dx) =>
			across(
				{ x: mid + dx - 1.2, y: L.y0 + 6, z: 9.8 },
				{ x: mid + dx + 1.2, y: L.y0 + 5.5, z: 9.7 },
				{ x: mid, y: L.y0 - 8, z: 3.8 },
				15,
				13,
			),
		),
	);
	// Out from the elevators' hall to the lobby: the last one in, coming up
	// from the doors past the sofas to the table.
	// (With him all the way.)
	const come = across(
		{ x: 7, y: 2, z: 3.4 },
		{ x: (t0?.x ?? mid) - 1, y: (t0?.y ?? L.y0) + 2, z: 3.6 },
		{ x: 0, y: 0, z: 0 },
		13,
		10,
	);
	add(
		9000,
		[-1, -4, 2].map((dx) => (u: number) => {
			const { at: look, width } = come(u);
			return {
				at: { x: mid + dx + 1.5 * u, y: L.y0 + 3, z: 6.4 - 0.2 * u },
				look,
				width,
			};
		}),
	);
	// The sofas, from out in the lobby - and still them as it goes round: the
	// last one in starts over out of sight.
	const s0 = sofas[0];
	if (s0) {
		shots.push({
			ms: 11_000,
			stay: true,
			cam: across(
				{ x: s0.x + 11, y: s0.y + 9, z: 6 },
				{ x: s0.x + 10, y: s0.y + 7, z: 5.6 },
				{ x: s0.x, y: s0.y, z: 2.8 },
				13,
				11,
			),
		});
	}
	return {
		...assemble({ placed, cast, shots, walls: room }),
		strangers: (pid) => pid <= CLERK_PID,
	};
};

// (Its lobby, for the tests: the elevators' hall.)
export const hotelHall = (room: Room) => lobbyOf(room.anchors);
