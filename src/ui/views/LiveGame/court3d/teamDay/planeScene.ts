import type { Race } from "../../../../../common/types.ts";
import { makeCourtRng } from "../../courtRng.ts";
import type { Beat, Cam } from "../draftStage.ts";
import { lightness, shade, type Look } from "../figure.ts";
import type { AnimName } from "../poses.ts";
import { pressFitOf, pressLook } from "../pressDress.ts";
import type { Room, RoomLook, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	byDark,
	coachesOf,
	leatherOf,
	glowOf,
	hex,
	logoSquare,
	loopBeats,
	type Shot,
	type Staged,
} from "./stageKit.ts";

// THE TEAM ON ITS PLANE, AT NIGHT (see room.ts for the cabin, plane.py for
// how it was built, TeamDayStage.tsx for the page): the coaches round one
// club table up front, a card game at the other, the rest of them spread
// out down the rows a man to a pair of seats - at the window, asleep, on
// their phones, back in their seats. The cameras down the aisle and round
// the cabin, round and round. The same team on the same day is sat the same
// way every time it is looked at.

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

// THE CABIN'S OWN (see plane.py MATS): what each of it is made of, and
// what gives off light of its own - its seats' leather, its stitching, its
// logo and its bags the team's (see planeLook).
export const PLANE_STYLE: RoomStyle = {
	albedo: {
		carpet: "#1c2230",
		wall: "#d9d6cf",
		bin: "#e3e0d9",
		seam: "#8f8c86",
		psu: "#c9c6bf",
		ceiling: "#ecebe6",
		cove: "#ffffff",
		downlight: "#ffffff",
		window: "#05070c",
		reveal: "#cfccc5",
		shade: "#e8e5de",
		seat: "#1d2a3a",
		seatDark: "#141b26",
		stitch: "#c4ced4",
		logo: "#c4ced4",
		console: "#d7d4cd",
		tableTop: "#202a36",
		metal: "#9a9da2",
		pillow: "#f2f1ee",
		partition: "#232831",
		wood: "#a8763f",
		exitSign: "#000000",
		galley: "#77746e",
		galleyLight: "#ffffff",
		black: "#0b0c0e",
		bag: "#1d2a3a",
		cards: "#f4f2ec",
		domino: "#111214",
		readingLight: "#ffffff",
		strap: "#b3262b",
		pathLight: "#ffffff",
		screen: "#0a0d12",
		cash: "#a3ad93",
		cashBand: "#e6dfc4",
		speaker: "#1d3a4b",
		speakerEnd: "#121416",
		takeout: "#151618",
		rice: "#e6dbbf",
		greens: "#6d973c",
		meat: "#7a4a2a",
		deli: "#dfe5e6",
		bottle: "#c9dde8",
		bottleCap: "#2b6fcf",
		sports: "#ef7a1d",
		sportsCap: "#f2f2ef",
		tablet: "#0d0f12",
		tabletCase: "#2b2e33",
		cup: "#f1efe9",
		cupLid: "#ffffff",
	},
	emit: {
		downlight: ["#ffd9a8", 3.5],
		exitSign: ["#ff3b2f", 2.2],
		galleyLight: ["#fff1dc", 3],
		readingLight: ["#fff4e0", 5],
		pathLight: ["#ffcf8a", 1.6],
		// (A little of the night on the glass.)
		window: ["#1a2233", 0.06],
	},
	logo: ["logo"],
	fleck: ["carpet"],
	strip: ["cove"],
};

// A seat: where, the way it faces (radians: 0 along x), the top of its pan,
// and what is in it (see plane.py SEAT_KINDS).
const SEAT_KINDS = ["row", "club", "pillow", "bag"] as const;
export type RoomSeat = {
	x: number;
	y: number;
	z: number;
	angle: number;
	kind: (typeof SEAT_KINDS)[number];
};
export const seatsOf = (room: Room): RoomSeat[] =>
	room.spots.map((s) => ({ ...s, kind: SEAT_KINDS[s.kind] ?? "row" }));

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

// THE CABIN IN A TEAM'S COLORS: its seats' leather the darkest of its
// colors that is a color at all (navy, not white), stitched in its
// lightest; the cove's light its most colorful, brightened; its logo on the
// headrests (on a square, its middle the logo's).
export const planeLook = (
	colors: [string, string, string] | undefined,
	logo: HTMLCanvasElement | undefined,
	// What is left off the club tables (see tablesHidden).
	hide = 0,
): RoomLook => {
	const seat = leatherOf(colors);
	const stitch = byDark(colors).at(-1)!;
	const look: RoomLook = {
		colors: {
			seat,
			seatDark: hex(shade(seat, -0.35)),
			stitch: lightness(stitch) - lightness(seat) < 0.25 ? "#d8dadc" : stitch,
			logo: seat,
			bag: hex(shade(seat, -0.2)),
			pillow: "#f0efeb",
		},
		cove: glowOf(colors),
		hide,
	};
	const square = logoSquare(logo);
	if (square) {
		look.logo = square;
	}
	return look;
};

// THE CARD GAME'S TABLE: the right side's (+y) or the left's - the first
// draw of the seating's own (see stagePlane), so the room's look puts the
// cards where the men playing them sit.
export const cardSideOf = (seed: string): 1 | -1 =>
	makeCourtRng(`plane|${seed}`)() < 0.5 ? -1 : 1;

// WHAT IS ON THE CLUB TABLES (see plane.py's groups): the cards at the card
// game's, the coaches' tablets and coffee at the other - and after a win, as
// on the road-trip film, money in the game, a speaker going, the takeout
// brought on. The rest left off. (Each a pair, the first on plane.py's
// right - its y over 0 - which is the game's left: the room comes out with
// its y turned round, as roomkit's export_room has it.)
const CARDS = 11;
const COACHES = 13;
const AFTER_A_WIN = 15;
export const tablesHidden = (cardSide: 1 | -1, won: boolean) => {
	const card = cardSide > 0 ? 1 : 0;
	const shown = [CARDS + card, COACHES + 1 - card];
	if (won) {
		shown.push(AFTER_A_WIN + card);
	}
	let hide = 0;
	for (let n = CARDS; n <= AFTER_A_WIN + 1; n++) {
		if (!shown.includes(n)) {
			hide |= 1 << (n - 1);
		}
	}
	return hide;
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
	const dark = byDark(colors)[0]!;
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
}): Staged => {
	const rng = makeCourtRng(`plane|${seed}`);
	const club = seats.filter((s) => s.kind === "club");
	// The card game's table, and the coaches' (on its other side): the first
	// draw (see cardSideOf).
	const cardSide = rng() < 0.5 ? -1 : 1;
	const cardSeats = club.filter((s) => Math.sign(s.y) === cardSide);
	const coachSeats = club
		.filter((s) => Math.sign(s.y) !== cardSide)
		// (The head coach facing back down the cabin, by the window.)
		.toSorted(
			(a, b) =>
				Math.cos(a.angle) - Math.cos(b.angle) || Math.abs(b.y) - Math.abs(a.y),
		);

	// THE COACHES: the head coach and two of his assistants.
	const cast = coachesOf(team, 2);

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
	const shots: Shot[] = [];
	const add = (ms: number, cam: (u: number) => Cam) => {
		shots.push({ ms, cam });
	};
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
	// From up front, back down the aisle: their faces, the front row's in
	// the bottom of it, the rows behind over them (from high over the aisle
	// between the club tables, the men at them under it).
	add(
		13_000,
		across(
			{ x: 6.2, y: 0.1, z: 6.7 },
			{ x: 7.0, y: -0.1, z: 6.6 },
			{ x: 20, y: 0, z: 3.0 },
			15,
			14,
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
	return assemble({
		placed: sat.map((m) => ({
			pid: m.pid,
			beats: m.beats,
			anim: m.anim,
			hips: HIPS_UP,
		})),
		cast,
		shots,
	});
};
