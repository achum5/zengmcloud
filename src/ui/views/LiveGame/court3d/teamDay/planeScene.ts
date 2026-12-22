import { type PicCanvas } from "../canvases.ts";
import type { TeamDayMood } from "../../../../../common/teamDay.ts";
import type { Race } from "../../../../../common/types.ts";
import { makeCourtRng } from "../../courtRng.ts";
import { dress as crewDress, faceFor, type CrewMember } from "../crew.ts";
import type { Beat } from "../draftStage.ts";
import { casualClothes, lightness, shade, type Look } from "../figure.ts";
import type { AnimName } from "../poses.ts";
import type { Room, RoomLook, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	byDark,
	coachesOf,
	hex,
	logoSquare,
	loopBeats,
	type Placed,
	type Staged,
	type Take,
} from "./stageKit.ts";

// THE TEAM ON ITS PLANE (see room.ts for the cabin, plane.py for how it was
// built - as the road-trip vlog has it - TeamDayStage.tsx for the page): the
// coaches round one club table up front, a card game at the other, the rest
// of them spread out down the rows a man to a pair of seats - at the window,
// asleep, on their phones, back in their seats - in their hoodies and sweats;
// the captain and a flight attendant at the door up front. The
// cabin's lights all on, the tarmac's lights orange in the windows at night,
// the sky in them by day. How they are by how the last game went (see
// common/teamDay.ts moodOf): a quiet card game after a loss, the money and
// the speaker out after a win, louder after a playoff win and louder still
// after a series won. The cameras down the aisle and round the cabin, round
// and round. The same team on the same day is sat the same way every time it
// is looked at.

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
// what gives off light of its own - its windows' glass the tarmac's lights at
// night (see planeStyleOf for the day's); its bags the team's (see
// planeLook).
const PLANE_ALBEDO: Record<string, string> = {
	carpet: "#2a3040",
	wall: "#e6e4df",
	bezel: "#e9e7e2",
	bin: "#eeece7",
	seam: "#a3a19b",
	latch: "#8d8f93",
	psu: "#d6d4ce",
	ceiling: "#efeee9",
	cove: "#ffffff",
	lens: "#ffffff",
	downlight: "#ffffff",
	winHi: "#05070c",
	winMid: "#05070c",
	winLo: "#05070c",
	shade: "#ecebe6",
	grille: "#8b8d91",
	club: "#45201e",
	clubDark: "#1f1412",
	row: "#22324c",
	rowPanel: "#4d5d78",
	shell: "#2a2c31",
	rowBack: "#1d2a40",
	console: "#c9c5bd",
	strap: "#55585e",
	cloth: "#1c1d21",
	metal: "#a2a5aa",
	pillow: "#f2f1ee",
	blanket: "#3b4352",
	bulkhead: "#cfcdc7",
	curtain: "#25304a",
	exitSign: "#000000",
	galley: "#b8bbbf",
	galleyDark: "#5c6066",
	galleyLight: "#ffffff",
	black: "#0b0c0e",
	bag: "#1d2a3a",
	logo: "#c4ced4",
	cards: "#f4f2ec",
	cardBack: "#2f4f9a",
	deck: "#2f4f9a",
	readingLight: "#ffffff",
	pathLight: "#ffffff",
	cash: "#a3ad93",
	cashBand: "#e6dfc4",
	speaker: "#1d3a4b",
	speakerEnd: "#121416",
	takeout: "#151618",
	rice: "#e6dbbf",
	greens: "#86a94a",
	meat: "#7a4a2a",
	deli: "#dfe5e6",
	bottle: "#cfe0ea",
	bottleCap: "#f2f3f4",
	sports: "#f07d18",
	sportsLime: "#c8d63a",
	sportsCap: "#f2f2ef",
	tablet: "#0d0f12",
	tabletCase: "#2b2e33",
	phone: "#0d0f12",
	cup: "#f1efe9",
	cupLid: "#ffffff",
	box: "#141517",
};
const PLANE_EMIT: Record<string, readonly [string, number]> = {
	downlight: ["#fff0dc", 3.5],
	lens: ["#fff4e6", 3.2],
	exitSign: ["#ff3b2f", 2.2],
	galleyLight: ["#fff6ea", 3],
	readingLight: ["#fff4e0", 5],
	pathLight: ["#ffcf8a", 1.6],
};
export const PLANE_STYLE: RoomStyle = {
	albedo: PLANE_ALBEDO,
	emit: {
		...PLANE_EMIT,
		// (At night: dark, the tarmac's lights orange low in them.)
		winHi: ["#121722", 0.5],
		winMid: ["#3d2612", 0.65],
		winLo: ["#c46a24", 0.8],
	},
	logo: ["logo"],
	fleck: ["carpet"],
	strip: ["cove"],
	// (The bins over the seats, not a rubber tub.)
	surface: { bin: "paint" },
};
// By day: the sky in them, the wing and the ground low in them.
export const PLANE_DAY_STYLE: RoomStyle = {
	...PLANE_STYLE,
	emit: {
		...PLANE_EMIT,
		winHi: ["#9fc4e8", 1.0],
		winMid: ["#d7e6f2", 1.15],
		winLo: ["#b8bcc0", 0.9],
	},
};
// Flying by day or by night (a third of them by day), the same for the
// same day.
export const planeByDay = (gid: number | undefined) =>
	gid !== undefined && gid % 3 === 2;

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

// THE CABIN AS THE VLOG HAS IT - its own colors, not the team's: only the
// team's bags on the seats (their logo on them, a dark of its colors), the
// cove's light the cabin's own white.
export const planeLook = (
	colors: [string, string, string] | undefined,
	logo: PicCanvas | undefined,
	// What is left off the club tables (see tablesHidden).
	hide = 0,
): RoomLook => {
	const dark = byDark(colors)[0] ?? "#1d2a3a";
	const look: RoomLook = {
		colors: {
			bag: lightness(dark) > 0.5 ? "#1e2026" : dark,
		},
		cove: "#fff3e4",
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

// WHAT HE WEARS ON IT, as on the vlog: his own clothes (a hoodie the most
// of them, sweats, jeans, a jacket - see figure.ts casualClothes) or the
// team's hoodie and joggers; never a suit (that's for the walk in, not the
// flight). Made as cloth, as his street clothes on the bench are.
export const planeDress = (
	pid: number,
	seed: string,
	colors: [string, string, string] | undefined,
	hurt: boolean,
	look: Look,
): Look => {
	const rng = makeCourtRng(`plane|dress|${seed}|${pid}`);
	const own = casualClothes(pid);
	const out: Look = {
		...look,
		...own,
		jerseyNumber: "",
		lastName: "",
		wordmark: "",
		street: true,
	};
	delete out.kitArt;
	delete out.crest;
	if (hurt || rng() >= 0.35) {
		return out;
	}
	// The team's hoodie: the darkest of its colors, or its black or heather
	// gray (a black team's as often its gray), joggers the same or black.
	const dark = byDark(colors)[0]!;
	const plain = rng();
	const top =
		lightness(dark) > 0.45 || plain < 0.25
			? "#1e2026"
			: lightness(dark) < 0.05 || plain < 0.4
				? rng() < 0.5
					? "#4b4d53"
					: "#141417"
				: rng() < 0.7
					? dark
					: hex(shade(dark, -0.3));
	const pants = rng() < 0.5 ? top : "#1b1c20";
	return {
		...out,
		kit: {
			...out.kit,
			jersey: top,
			trim: top,
			number: top,
			numberEdge: top,
			shorts: pants,
			stripe: pants,
		},
		gear: { ...out.gear!, tights: { legs: "RL", color: pants } },
		outfit: {
			sleeves: "long",
			plain: true,
			trousers: true,
			street: { top: "hoodie", bottom: "joggers" },
			strings: lightness(top) < 0.4 ? "#e8e6e0" : "#26272a",
		},
	};
};

// THE CREW: a flight attendant in the airline's navy, a scarf at her neck;
// the captain in his, white shirt and tie.
const CREW_PID = -71;
const crewOf = (seed: string): CrewMember[] => {
	const r = makeCourtRng(`plane|crew|${seed}`);
	const female = r() < 0.75;
	return [
		{
			pid: CREW_PID,
			role: "staff",
			team: 1,
			hgt: female ? 64 + r() * 5 : 69 + r() * 5,
			weight: female ? 125 + r() * 30 : 165 + r() * 40,
			face: faceFor(`plane|attendant|${seed}`, female),
			dress: crewDress(
				"#1a2236",
				"#1a2236",
				{
					sleeves: "long",
					shirt: "#f2f2ee",
					tie: "#9a2a36",
					trousers: true,
				},
				"#141416",
			),
		},
		{
			pid: CREW_PID - 1,
			role: "staff",
			team: 1,
			hgt: 69 + r() * 6,
			weight: 170 + r() * 45,
			face: faceFor(`plane|captain|${seed}`, false),
			dress: crewDress(
				"#121828",
				"#121828",
				{
					sleeves: "long",
					shirt: "#f4f4f2",
					tie: "#121828",
					trousers: true,
				},
				"#141416",
			),
		},
	];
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
	mood = "happy",
	walls,
}: {
	seats: RoomSeat[];
	players: PlanePlayer[];
	team: PlaneTeam;
	// (The team and the day: the same seats for both, every time.)
	seed: string;
	// How they are by how the last game went.
	mood?: TeamDayMood;
	// The cabin itself (see stageKit.ts assemble).
	walls?: Room;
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
	// (After a loss, quiet: a word now and then, no laughing. After a
	// playoff win, more of it; after a series won, a clap and a fist too.)
	const cardAnims: AnimName[][] =
		mood === "calm"
			? [
					["planeCards", "sitTalk", "planeCards", "planeCards"],
					["planeCards", "planeCards", "sitListen", "planeCards"],
					["planeCards", "planeCards", "sitTalk", "planeCards"],
					["planeCards", "sitListen", "planeCards", "planeCards"],
				]
			: mood === "happy"
				? [
						["planeCards", "sitLaugh", "planeCards", "sitTalk", "planeCards"],
						["planeCards", "planeCards", "sitSmile", "planeCards"],
						["planeCards", "sitTalk", "planeCards", "sitLaugh", "planeCards"],
						["planeCards", "sitSmile", "planeCards", "planeCards"],
					]
				: mood === "happier"
					? [
							["planeCards", "sitLaugh", "sitTalk", "planeCards", "sitLaugh"],
							["planeCards", "sitSmile", "planeCards", "sitLaugh"],
							["sitTalk", "planeCards", "sitLaugh", "planeCards", "sitClap"],
							["planeCards", "sitLaugh", "planeCards", "sitSmile"],
						]
					: [
							["sitLaugh", "planeCards", "sitClap", "sitTalk", "sitLaugh"],
							["planeCards", "sitFist", "sitLaugh", "planeCards", "sitSmile"],
							["sitTalk", "sitLaugh", "planeCards", "sitClap", "sitLaugh"],
							["planeCards", "sitLaugh", "sitFist", "planeCards", "sitLaugh"],
						];
	dealt.forEach((p, k) => {
		const seat = cardSeats[k];
		if (!seat) {
			return;
		}
		const anims = cardAnims[k]!;
		const steps: [AnimName, number][] = anims.map((a) => [
			a,
			a === "planeCards"
				? 5000 + rng() * 4000
				: a === "sitClap" || a === "sitFist"
					? 1800
					: 3000,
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

	// THE CREW, up front: the captain stood in the galley's door looking
	// down the cabin, the flight attendant by the door on the coaches' side
	// (off the side the camera looks at their table from), a word between
	// them.
	const crew = crewOf(seed);
	const crewSide = -cardSide;
	const crewPlaced: Placed[] = [
		{
			pid: crew[0]!.pid,
			beats: loopBeats(
				{ x: 0.85, y: crewSide * 1.25 },
				Math.atan2(-crewSide, -0.6),
				[
					["talk", 7000],
					["easy", 5000],
					["talk", 5000],
					["hips", 5000],
				],
			),
			anim: "talk",
		},
		{
			pid: crew[1]!.pid,
			beats: loopBeats({ x: -0.9, y: 0.1 }, crewSide * 0.3, [
				["crossed", 9000],
				["talk", 6000],
				["hips", 5000],
				["talk", 4000],
			]),
			anim: "crossed",
		},
	];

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
	const shots: Take[] = [];
	const add = (ms: number, cam: Take["cam"]) => {
		shots.push({ ms, cam });
	};
	// Over the seats from the back of the front cabin, stood in the aisle
	// (under the bins, the lights along them: from whichever side of the
	// aisle has nobody's head in the way).
	add(
		13_000,
		[0, 0.45, -0.45].map((y) =>
			across(
				{ x: 33.4, y, z: 5.75 },
				{ x: 32.3, y: y * 0.6, z: 5.65 },
				{ x: 8, y: -y * 0.5, z: 3.7 },
				14.5,
				13,
			),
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
				{ x: s.x + f * 3.6, y: -side * 0.7, z: 5.0 },
				{ x: s.x + f * 3.2, y: -side * 0.5, z: 4.9 },
				{ x: s.x - f * 0.2, y: s.y, z: 4.35 },
				5.6,
				5.0,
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
	return {
		...assemble({
			placed: [
				...sat.map((m) => ({
					pid: m.pid,
					beats: m.beats,
					anim: m.anim,
					hips: HIPS_UP,
				})),
				...crewPlaced,
			],
			cast: [...cast, ...crew],
			shots,
			walls,
		}),
		strangers: (pid) => pid <= CREW_PID && pid > CREW_PID - 2,
	};
};
