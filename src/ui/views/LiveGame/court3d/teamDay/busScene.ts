import { makeCourtRng } from "../../courtRng.ts";
import {
	canvasHere,
	makeCanvas,
	pen2d,
	type PicCanvas,
	type PicPen,
} from "../canvases.ts";
import { lightness, shade } from "../colors.ts";
import type { Look } from "../dress.ts";
import type { AnimName } from "../poses.ts";
import { pressFitOf, pressLook } from "../pressDress.ts";
import type { PicSlot, Room, RoomLook, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	byDark,
	coachesOf,
	hex,
	loopBeats,
	type Staged,
	type Take,
} from "./stageKit.ts";

// THE TEAM ON ITS BUS, IN THE DAY (see bus.py for the coach, TeamDayStage.tsx
// for the page), as the road-trip film has it (the project's
// team-day/refs/road-trip/): on its way to the building on a game day on the
// road - the coaches in the front rows, the rest of them a man to a pair of
// seats at the windows: on their phones, a word across the aisle, a laugh,
// back in the seat looking out, one with his eyes shut. The cameras down the
// aisle from the front at their faces, in on a man at his window, across the
// aisle at two of them talking, from the back up to the front. The same team
// on the same day is sat the same way every time it is looked at.

// The coach's own measures (as bus.py's ANCHORS): its windshield, its back,
// its side walls, its first row, how far apart the rows are.
const FRONT = 0;
const FIRST_ROW = 6.2;
const PITCH = 2.8;
// Where his hips go on a seat: so far behind the middle of its pan (toward
// its back), and how high over the floor sat in it.
const HIPS_ON = -0.15;
const HIPS_UP = 1.85;

// THE COACH'S OWN (see bus.py MATS): what each of it is made of, what gives
// off light of its own - the day through its glass, the strips under the
// racks, a reading light here and there.
export const BUS_STYLE: RoomStyle = {
	albedo: {
		aisle: "#75685a",
		aisleGap: "#2b2722",
		floor: "#2a2c31",
		lowerWall: "#3b4048",
		wall: "#c6c6c3",
		pillar: "#17191c",
		window: "#dbe5ec",
		rack: "#4b4f54",
		rackGrille: "#4b4f54",
		rackLip: "#2a2d32",
		led: "#ffffff",
		ceiling: "#d9d8d4",
		vent: "#8d9095",
		psu: "#cdcecb",
		readingLight: "#ffffff",
		shell: "#a2a7ac",
		shellDark: "#5e6369",
		fabric: "#2b2d36",
		fabricBack: "#24262d",
		gray: "#757b81",
		seatFrame: "#26282c",
		buckle: "#c3262c",
		metal: "#a6a9ad",
		black: "#0c0d0f",
		dash: "#1c1e21",
		screen: "#090b0e",
		door: "#bdbbb6",
		step: "#3a3c40",
		rubber: "#151618",
		sign: "#f2f2ee",
		signGreen: "#1f9a4b",
		curtain: "#2f3440",
		paper: "#ece9e1",
		takeout: "#f1efea",
		bag: "#1d2a3a",
		strap: "#3a4450",
		zip: "#9a9da2",
	},
	emit: {
		led: ["#3f7dff", 2.4],
		readingLight: ["#fff4e0", 2.5],
	},
	outside: { of: ["window"], what: "road" },
	fleck: ["floor"],
	pic: ["fabric", "rackGrille"],
	surface: { aisle: "woodFloor" },
};

// A seat: where, the way it faces, the top of its pan, what is in it (see
// bus.py SEAT_KINDS).
const SEAT_KINDS = ["row", "bag", "takeout", "paper"] as const;
export type BusSeat = {
	x: number;
	y: number;
	z: number;
	angle: number;
	kind: (typeof SEAT_KINDS)[number];
};
export const busSeatsOf = (room: Room): BusSeat[] =>
	room.spots.map((s) => ({ ...s, kind: SEAT_KINDS[s.kind] ?? "row" }));

export type BusPlayer = {
	pid: number;
	age: number;
	ovr: number;
	hurt?: boolean;
};
export type BusTeam = {
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
};

// The cloth its seats are done in - charcoal, a scatter of small strokes and
// triangles in greys and a dull blue - and the grille of its racks: rows of
// six-sided holes.
const CLOTH = { ground: "#2b2d36", inks: ["#6d7284", "#4a5168", "#9096a3"] };
const paintCloth = (g: PicPen, s: PicSlot) => {
	g.fillStyle = CLOTH.ground;
	g.fillRect(s.x, s.y, s.w, s.h);
	const rng = makeCourtRng("bus|cloth");
	g.lineWidth = 1;
	const step = 10;
	for (let y = 0; y < s.h; y += step) {
		for (let x = 0; x < s.w; x += step) {
			// (Thick in some places, hardly any in others.)
			const much =
				0.5 + 0.5 * Math.sin(x / 17 + Math.sin(y / 23) * 2) * Math.cos(y / 19);
			const ink = CLOTH.inks[Math.floor(rng() * CLOTH.inks.length)]!;
			const px = s.x + x;
			const py = s.y + y;
			if (rng() > much * 0.9) {
				continue;
			}
			g.globalAlpha = 0.35 + 0.5 * rng();
			if (rng() < 0.45) {
				g.fillStyle = ink;
				g.beginPath();
				const up = rng() < 0.5;
				g.moveTo(px + 1, py + (up ? step - 1 : 1));
				g.lineTo(px + step - 1, py + (up ? step - 1 : 1));
				g.lineTo(px + step / 2, py + (up ? 2 : step - 2));
				g.fill();
			} else {
				g.strokeStyle = ink;
				g.beginPath();
				for (let k = 0; k < 3; k++) {
					g.moveTo(px + 1 + k * 3, py + 1);
					g.lineTo(px + 1 + k * 3 + (rng() - 0.5) * 4, py + step - 1);
				}
				g.stroke();
			}
		}
	}
	g.globalAlpha = 1;
};
const paintGrille = (g: PicPen, s: PicSlot) => {
	g.fillStyle = "#4b4f54";
	g.fillRect(s.x, s.y, s.w, s.h);
	g.fillStyle = "#0e1013";
	const across = 26;
	const step = s.w / across;
	const rise = step * 0.87 * (s.h / s.w) * 4.2;
	for (let j = 0; (j + 0.5) * rise < s.h; j++) {
		for (let i = 0; i < across; i++) {
			g.beginPath();
			g.ellipse(
				s.x + (i + (j % 2 ? 0.75 : 0.25)) * step,
				s.y + (j + 0.5) * rise,
				step * 0.37,
				rise * 0.37,
				0,
				0,
				Math.PI * 2,
			);
			g.fill();
		}
	}
};
// (Gone with the room: see room.ts loadRoom.)
const painted = new WeakMap<Room, PicCanvas>();
const picturesOf = (room: Room): PicCanvas | undefined => {
	const had = painted.get(room);
	if (had) {
		return had;
	}
	if (!canvasHere()) {
		return undefined;
	}
	const pic = makeCanvas();
	[pic.width, pic.height] = room.atlas;
	const g = pen2d(pic);
	if (!g) {
		return undefined;
	}
	for (const s of room.slots) {
		(s.index === 0 ? paintCloth : paintGrille)(g, s);
	}
	painted.set(room, pic);
	return pic;
};

// A charter coach is nobody's colors: its bags are the team's.
export const busLook = (
	room: Room,
	colors: [string, string, string] | undefined,
) => {
	const look: RoomLook = {
		colors: {
			bag: hex(shade(byDark(colors)[0]!, -0.1)),
		},
		cove: "#000000",
	};
	const pic = picturesOf(room);
	if (pic) {
		look.pic = pic;
	}
	return look;
};

// WHAT HE WEARS ON IT: to the building in the day, as on the film - the
// team's hoodie or its long-sleeved shooting shirt most of them, the rest
// their own clothes (never a suit: that's for the walk in at night); hurt,
// his own.
const SUITED = new Set(["suitTie", "suitOpen"]);
export const busDress = (
	pid: number,
	seed: string,
	colors: [string, string, string] | undefined,
	hurt: boolean,
	look: Look,
): Look => travelDress(pid, `bus|dress|${seed}`, colors, hurt, look, 0.5);

// (On the road: the team's or his own, shorts as often as `shortsOf` - none
// at night.)
export const travelDress = (
	pid: number,
	seed: string,
	colors: [string, string, string] | undefined,
	hurt: boolean,
	look: Look,
	shortsOf: number,
): Look => {
	const rng = makeCourtRng(`${seed}|${pid}`);
	const teamGear = !hurt && rng() < 0.7;
	let eid = Math.floor(rng() * 100_000);
	for (
		let k = 0;
		k < 8 && SUITED.has(pressFitOf(pid, eid, look.skin).kind);
		k++
	) {
		eid += 1;
	}
	const own = pressLook(pid, eid, look);
	if (!teamGear) {
		return own;
	}
	const dark = byDark(colors)[0]!;
	const top =
		lightness(dark) > 0.45
			? "#1e2026"
			: rng() < 0.3
				? "#5a5d63"
				: rng() < 0.75
					? dark
					: hex(shade(dark, -0.3));
	// (Shorts as often as not by day, the film's, or sweats.)
	const shorts = rng() < shortsOf;
	const pants = shorts ? (rng() < 0.6 ? dark : "#151518") : "#1b1c20";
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
			sock: shorts ? "#f2f2f2" : pants,
		},
		gear: {
			...own.gear!,
			...(shorts ? {} : { tights: { legs: "RL", color: pants } }),
			sock: shorts ? "#f2f2f2" : pants,
		},
		outfit: { sleeves: "long", plain: true, trousers: !shorts },
		...(look.crest ? { crest: look.crest } : {}),
		wordmark: look.wordmark,
	};
};

const hipsIn = (s: BusSeat) => ({
	x: s.x + Math.cos(s.angle) * HIPS_ON,
	y: s.y + Math.sin(s.angle) * HIPS_ON,
});

// What a man at a window does on the way: his phone most of all, back in
// his seat looking out, his eyes shut a while.
const ROW_ANIMS: [AnimName, number][] = [
	["planePhone", 0.5],
	["planeRest", 0.32],
	["planeSleep", 0.18],
];

// Turned from his seat to the aisle (radians), a word across it; and a man
// up in it stood so far behind a row (feet).
const TO_AISLE = 0.62;
const UP_BEHIND = 1.7;

type Sat = {
	pid: number;
	seat: BusSeat;
	beats: ReturnType<typeof loopBeats>;
	anim: AnimName;
	coach?: boolean;
	talk?: boolean;
	// Up out of it, in the aisle.
	stood?: boolean;
};

export const stageBus = ({
	seats,
	players,
	team,
	seed,
	walls,
}: {
	seats: BusSeat[];
	players: BusPlayer[];
	team: BusTeam;
	seed: string;
	// The coach itself (see stageKit.ts assemble).
	walls?: Room;
}): Staged => {
	const rng = makeCourtRng(`bus|${seed}`);
	const rowOf = (s: BusSeat) => Math.round((s.x - FIRST_ROW) / PITCH);
	const atWindow = (s: BusSeat) => Math.abs(s.y) > 2.2;

	// THE COACHES up front: the head coach in the first row by the window on
	// the door's side (bus.py's right, its y over 0 - the game's y under:
	// the room comes out turned round, see roomkit's export_room), his
	// assistants across the aisle and behind him.
	const door = (s: BusSeat) => s.y < 0;
	const cast = coachesOf(team, 2);
	const coachSeats = [
		seats.find((s) => rowOf(s) === 0 && door(s) && atWindow(s)),
		seats.find((s) => rowOf(s) === 0 && !door(s) && atWindow(s)),
		seats.find((s) => rowOf(s) === 1 && door(s) && atWindow(s)),
	];
	const sat: Sat[] = [];
	cast.forEach((m, k) => {
		const seat = coachSeats[k];
		if (!seat) {
			return;
		}
		const steps: [AnimName, number][] =
			k === 0
				? [
						["planePhone", 16_000],
						["planeRest", 9000],
						["planePhone", 12_000],
					]
				: [
						["planeRest", 8000],
						["planePhone", 14_000],
						["planeRest", 6000],
					];
		sat.push({
			pid: m.pid,
			seat,
			beats: loopBeats(hipsIn(seat), seat.angle, steps),
			anim: "planeRest",
			coach: true,
		});
	});

	// THE PLAYERS: a man to a pair of seats, at the window - the rows behind
	// the coaches' first, in no order but the day's - then the aisle seats.
	const taken = new Set(sat.map((s) => s.seat));
	const pairs = new Map<string, BusSeat[]>();
	for (const s of seats) {
		if (taken.has(s) || rowOf(s) < 1) {
			continue;
		}
		const k = `${rowOf(s)}|${Math.sign(s.y)}`;
		pairs.set(k, [...(pairs.get(k) ?? []), s]);
	}
	const order = [...pairs.values()]
		.filter((ss) => ss.every((s) => !taken.has(s)))
		.map((ss) => ({ ss, r: rng() + rowOf(ss[0]!) * 0.12 }))
		.toSorted((a, b) => a.r - b.r)
		.map(({ ss }) =>
			ss
				.filter((s) => s.kind === "row")
				.toSorted((a, b) => Math.abs(b.y) - Math.abs(a.y)),
		)
		.filter((ss) => ss.length > 0);
	const free = [
		...order.map((ss) => ss[0]!),
		...order.flatMap((ss) => ss.slice(1)),
	];
	const placed = players.flatMap((p, k) => {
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

	// Two of them across the aisle from each other, talking: the first row
	// with a man either side.
	const byRow = new Map<number, typeof placed>();
	for (const m of placed) {
		const r = rowOf(m.seat);
		byRow.set(r, [...(byRow.get(r) ?? []), m]);
	}
	const talkRow = [...byRow.entries()]
		.filter(
			([r, ms]) =>
				r >= 2 && ms.some((m) => m.seat.y > 0) && ms.some((m) => m.seat.y < 0),
		)
		.map(([r]) => r)
		.toSorted((a, b) => a - b)[0];
	const talkers: typeof placed =
		talkRow === undefined
			? []
			: [
					byRow.get(talkRow)!.find((m) => m.seat.y > 0)!,
					byRow.get(talkRow)!.find((m) => m.seat.y < 0)!,
				];

	// (Over in their aisle seats for it, unless somebody's things are on one:
	// their knees out in the aisle, not up against the seat in front.)
	const sitting = new Set([
		...sat.map((s) => s.seat),
		...placed.map((m) => m.seat),
	]);
	for (const m of talkers) {
		const over = seats.find(
			(s) =>
				rowOf(s) === talkRow &&
				s.y * m.seat.y > 0 &&
				!atWindow(s) &&
				s.kind === "row" &&
				!sitting.has(s),
		);
		if (over) {
			m.seat = over;
		}
	}
	// One of the assistants up out of his seat with them, stood in the aisle
	// by the row behind, over the two of them.
	const up = talkers.length === 2 ? sat.find((s) => s.pid === -62) : undefined;
	if (up) {
		const x = talkers[0]!.seat.x + UP_BEHIND;
		up.stood = true;
		up.anim = "talk";
		up.beats = loopBeats({ x, y: 0 }, talkers[0]!.seat.angle, [
			["easy", 7000],
			["talk", 5000],
			["easy", 6000],
			["crossed", 9000],
			["talk", 4000],
		]);
	}

	for (const m of placed) {
		const { p, seat, anim } = m;
		const talking = talkers.indexOf(m);
		let steps: [AnimName, number][];
		let yaw = seat.angle;
		if (talking >= 0) {
			// (Turned a little to the aisle, the one talking while the other
			// listens, then the other way round, a laugh.)
			yaw += Math.sign(seat.y) * TO_AISLE;
			steps =
				talking === 0
					? [
							["sitTalk", 5000],
							["sitListen", 5000],
							["sitLaugh", 3000],
							["sitTalk", 4000],
							["sitListen", 4000],
						]
					: [
							["sitListen", 5000],
							["sitTalk", 5000],
							["sitLaugh", 3000],
							["sitListen", 4000],
							["sitTalk", 4000],
						];
		} else if (anim === "planeSleep") {
			steps = [[anim, 1]];
		} else if (anim === "planePhone") {
			steps = [
				[anim, 15_000 + rng() * 8000],
				["planeRest", 6000],
				[anim, 9000],
			];
		} else {
			steps = [
				[anim, 12_000],
				["planePhone", 9000 + rng() * 5000],
				[anim, 6000],
			];
		}
		sat.push({
			pid: p.pid,
			seat,
			beats: loopBeats(hipsIn(seat), yaw, steps),
			anim: talking >= 0 ? "sitTalk" : anim,
			talk: talking >= 0,
		});
	}

	// THE CAMERAS, round the loop.
	const shots: Take[] = [];
	const add = (ms: number, cam: Take["cam"]) => {
		shots.push({ ms, cam });
	};
	const players0 = sat.filter((s) => !s.coach);
	// Across the aisle at the two talking, from the row in front.
	if (talkers.length === 2) {
		const x = talkers[0]!.seat.x;
		add(
			12_000,
			across(
				{ x: x - 6.8, y: 0.3, z: 5.4 },
				{ x: x - 6.3, y: -0.3, z: 5.3 },
				{ x: x + 0.3, y: 0, z: 4.6 },
				8.2,
				7.4,
			),
		);
	}
	// Down the aisle over the seats, from close up under the roof: a face is
	// seen over the seat ahead of it only from a couple of rows off, so from
	// whichever row the most of them can be.
	add(
		8500,
		[0, 1, 2, 3, 4, 5].flatMap((r) =>
			[-0.35, 0.35].map((y) =>
				across(
					{ x: FIRST_ROW + PITCH * (r - 0.5), y, z: 6.45 },
					{ x: FIRST_ROW + PITCH * (r - 0.2), y: -y * 0.4, z: 6.4 },
					{ x: FIRST_ROW + PITCH * (r + 1.7), y: 0, z: 4.7 },
					6.4,
					5.8,
				),
			),
		),
	);
	// In on a man at his window, then on one across the aisle from him, from
	// across each one's pair of seats.
	const atGlass = (side?: number) => {
		const men = players0.filter(
			(s) =>
				!s.talk &&
				atWindow(s.seat) &&
				(side === undefined || Math.sign(s.seat.y) === side),
		);
		return (
			men.find(
				(s) =>
					rowOf(s.seat) >= 2 && rowOf(s.seat) <= 6 && s.anim !== "planeSleep",
			) ?? men[0]
		);
	};
	const near = atGlass();
	const other = near && atGlass(-Math.sign(near.seat.y));
	for (const [man, ms] of [
		[near, 11_000],
		[other, 8500],
	] as const) {
		if (!man) {
			continue;
		}
		const s = man.seat;
		const side = Math.sign(s.y);
		// (From the aisle between his row and the one ahead: over his own
		// row's aisle seat, clear of the back of the one ahead.)
		add(
			ms,
			across(
				{ x: s.x - 1.7, y: side * 0.05, z: 5.0 },
				{ x: s.x - 1.5, y: side * 0.2, z: 4.9 },
				{ x: s.x + 0.1, y: s.y, z: 3.9 },
				4.6,
				4.0,
			),
		);
	}
	// The coaches up front, from in front of their row across the aisle
	// (behind the screen, back from the partition): their faces.
	const coach0 = sat.find((s) => s.coach);
	if (coach0) {
		const s = coach0.seat;
		const away = -Math.sign(s.y);
		add(
			10_000,
			across(
				{ x: FRONT + 5.3, y: away * 1.0, z: 5.3 },
				{ x: FRONT + 5.5, y: away * 0.6, z: 5.25 },
				{ x: s.x + 0.4, y: s.y * 0.55, z: 3.8 },
				6.4,
				5.8,
			),
		);
	}
	return assemble({
		placed: sat.map((m) => ({
			pid: m.pid,
			beats: m.beats,
			anim: m.anim,
			...(m.stood ? {} : { hips: HIPS_UP }),
		})),
		cast,
		shots,
		walls,
	});
};
