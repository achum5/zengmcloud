import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import { cutPaint } from "../cut.ts";
import { makeCourtRng } from "../../courtRng.ts";
import { dress, faceFor, inCloth, type CrewMember } from "../crewWho.ts";
import type { Beat } from "../draftStage.ts";
import { lightness, shade } from "../colors.ts";
import type { Look } from "../dress.ts";
import { mood, type Mood } from "../mood.ts";
import type { AnimName } from "../poses.ts";
import type { Sat } from "../seated.ts";
import { accentOf, drawLogo, fitText, mainOf } from "../pressVenue.ts";
import { planeDress } from "./planeScene.ts";
import type { PicSlot, Room, RoomLook, RoomSpot, RoomStyle } from "./room.ts";
import {
	across,
	assemble,
	byDark,
	coachesOf,
	colorsOf,
	DAY_LOOP,
	glowOf,
	hex,
	logoSquare,
	loopBeats,
	muted,
	type Placed,
	type Staged,
	type Take,
} from "./stageKit.ts";
import { frontOffice, type WarTeam } from "./warRoomScene.ts";

// THE TEAM'S EXIT INTERVIEWS, the morning after its season is over (see
// podium.py for the room, TeamDayStage.tsx for the page), as the reference
// has them (team-day/refs/podium/): in the press room at its practice
// building, one at a time at a table on a low stage, the team's
// step-and-repeat behind them, a microphone on a stand in front of each
// chair; the reporters in rows of chairs, asking, typing on their phones;
// the TV cameras on tripods at the back, a man behind each; a photographer
// down on a knee in front of the stage, another by the wall; the team's
// media man by the end of the stage. Round the minute: its best player,
// then another, then the general manager and the head coach together - each
// come on at a cut. The same team on the same day is the same every time
// it is looked at.

// THE ROOM'S OWN (see podium.py MATS): what each of it is made of, what
// gives off light of its own; the wall behind the backdrop, the backdrop
// and the skirt under their pictures, the lectern and the microphones'
// flags the team's (see podiumLook).
const ALBEDO: Record<string, string> = {
	carpet: "#3a3d43",
	wall: "#d9d6cf",
	accent: "#1d2a3d",
	base: "#2a2b2e",
	ceilTile: "#e6e5e0",
	grid: "#c9c9c4",
	lightPanel: "#ffffff",
	trim: "#e9e9e6",
	grille: "#b9b9b5",
	riser: "#1a1b1f",
	riserFace: "#141518",
	backdrop: "#1d2a3d",
	backdropEdge: "#18191d",
	cloth: "#141518",
	skirt: "#1d2a3d",
	chair: "#17181b",
	chairFrame: "#9da0a5",
	caster: "#101113",
	stackSeat: "#2a2c31",
	stackFrame: "#1c1d21",
	mic: "#101114",
	grilleMic: "#3a3c41",
	micFlag: "#1d2a3d",
	bottle: "#a9bbc5",
	bottleCap: "#f1f1ee",
	label: "#1d2a3d",
	phone: "#141518",
	phoneGlass: "#0b0c0f",
	recorder: "#9da0a5",
	lectern: "#1d2a3d",
	lecternLogo: "#1d2a3d",
	panel: "#2c2e34",
	door: "#7d6248",
	doorFrame: "#c9c9c4",
	steel: "#b4b7bc",
	tripod: "#1c1d21",
	camBody: "#2a2b30",
	camLens: "#111215",
	softbox: "#ffffff",
	softboxBack: "#151619",
	track: "#1b1c20",
	can: "#1b1c20",
	lens: "#ffffff",
	case: "#16171a",
	bin: "#8f8a7c",
	plate: "#e9e8e3",
	wallLogo: "#d9d6cf",
};
export const PODIUM_STYLE: RoomStyle = {
	albedo: ALBEDO,
	emit: {
		lightPanel: ["#fff4e4", 3],
		softbox: ["#fffaf2", 3.4],
		lens: ["#fff1dc", 4],
	},
	logo: ["micFlag", "lecternLogo", "wallLogo"],
	fleck: ["carpet", "riser"],
	pic: ["backdrop", "skirt"],
	soft: true,
	lamps: ["lightPanel", "softbox", "lens"],
	exposure: 1.2,
};

// Its spots (see podium.py SPOT_KINDS): the two chairs at the table (left,
// right, as the cameras see them), the reporters' chairs (row by row from
// the front, each left to right), behind each TV camera, by the end of the
// stage, down on a knee in front of it, stood by the wall, behind the
// lectern, in at the side door.
const SPOT_KINDS = [
	"seat",
	"row",
	"cam",
	"pr",
	"kneel",
	"photo",
	"lectern",
	"door",
] as const;
type SpotKind = (typeof SPOT_KINDS)[number];
const spotsOf = (room: Room) => {
	const of = (k: SpotKind) =>
		room.spots.filter((s) => SPOT_KINDS[s.kind] === k);
	return {
		seats: of("seat"),
		rows: of("row"),
		cams: of("cam"),
		pr: of("pr")[0],
		kneel: of("kneel")[0],
		photo: of("photo")[0],
	};
};
// (Its anchors: half its width and depth, how high; the riser's top; where
// the table's middle is, how high its top.)
const measuresOf = (room: Room) => {
	const [hx = 13, hy = 15, h = 10.5, rz = 0.67, tgy = -9.6, tz = 3.12] =
		room.anchors;
	return { hx, hy, h, rz, tgy, tz };
};

// ---- its pictures -----------------------------------------------------------

type PodiumTeam = WarTeam;
const teamWord = (team: PodiumTeam) =>
	(team.name ?? team.abbrev ?? "").toUpperCase();

// THE STEP-AND-REPEAT: the team's logo and its name in turn, row on row,
// each row along half a tile - on its own deep color, black, its color or
// white (whichever is the team's, the same every time).
const TILE_W = 2.8;
const TILE_H = 1.75;
const paintBackdrop = (
	g: PicPen,
	s: PicSlot,
	team: PodiumTeam,
	logo: PicCanvas | undefined,
	ground: string,
	ink: string,
) => {
	cutPaint(g, s, (g) => {
		g.fillStyle = ground;
		g.fillRect(s.x, s.y, s.w, s.h);
		// (Feet to px: the slot is the backdrop, 16 by 8.2 feet.)
		const px = s.w / 16;
		const tw = TILE_W * px;
		const th = TILE_H * px;
		const rows = Math.ceil(s.h / th) + 1;
		const cols = Math.ceil(s.w / tw) + 2;
		const word = teamWord(team);
		g.textAlign = "center";
		g.textBaseline = "middle";
		for (let r = 0; r < rows; r++) {
			for (let c = -1; c < cols; c++) {
				const x = s.x + (c + (r % 2 === 0 ? 0.5 : 0)) * tw;
				const y = s.y + (r + 0.5) * th - th * 0.15;
				if ((c + r) % 2 === 0) {
					drawLogo(g, logo, x, y, th * 0.74, team.abbrev ?? "", ink);
				} else {
					g.fillStyle = ink;
					fitText(g, word, x, y, tw * 0.8, Math.round(th * 0.3));
				}
			}
		}
	});
};

// THE TABLE'S SKIRT: its color, a band of its other along the top, the
// logo in the middle, its name either side.
const paintSkirt = (
	g: PicPen,
	s: PicSlot,
	team: PodiumTeam,
	logo: PicCanvas | undefined,
	ground: string,
	accent: string,
) => {
	cutPaint(g, s, (g) => {
		g.fillStyle = ground;
		g.fillRect(s.x, s.y, s.w, s.h);
		// (Folds down it.)
		for (let x = 0; x < s.w; x += 12) {
			g.fillStyle = "rgba(0, 0, 0, 0.07)";
			g.fillRect(s.x + x, s.y, 5, s.h);
		}
		g.fillStyle = accent;
		g.fillRect(s.x, s.y, s.w, Math.max(2, Math.round(s.h * 0.06)));
		const ink = lightness(ground) > 0.6 ? "#14161b" : "#ffffff";
		drawLogo(
			g,
			logo,
			s.x + s.w / 2,
			s.y + s.h * 0.5,
			s.h * 0.62,
			team.abbrev ?? "",
			ink,
		);
		g.fillStyle = ink;
		g.textAlign = "center";
		g.textBaseline = "middle";
		const word = teamWord(team);
		for (const k of [0.2, 0.8]) {
			fitText(
				g,
				word,
				s.x + s.w * k,
				s.y + s.h * 0.52,
				s.w * 0.26,
				Math.round(s.h * 0.2),
			);
		}
	});
};

export const podiumLook = ({
	room,
	team,
	logo,
}: {
	room: Room;
	team: PodiumTeam;
	logo: PicCanvas | undefined;
}): RoomLook => {
	const colors = colorsOf(team.colors) as [string, string, string];
	const main = mainOf(colors);
	const accent = accentOf(colors, main);
	const key = `${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;
	const rng = makeCourtRng(`podium|look|${key}`);
	// The backdrop: deep in its color most of all; black; its color; white.
	const roll = rng();
	const ground =
		roll < 0.45
			? hex(shade(main, lightness(main) > 0.4 ? -0.62 : -0.38))
			: roll < 0.7
				? "#0d0e11"
				: roll < 0.88
					? lightness(main) > 0.8
						? hex(shade(main, -0.25))
						: main
					: "#eceef1";
	const ink =
		ground === "#eceef1"
			? lightness(main) > 0.75
				? "#14161b"
				: main
			: lightness(ground) > 0.6
				? "#14161b"
				: "#ffffff";
	// The wall behind it its darkest, deep (charcoal for black or a light
	// team); the lectern the same; the flags on the microphones its color.
	const dark = byDark(team.colors)[0]!;
	const wall =
		lightness(dark) < 0.05 || lightness(dark) > 0.4
			? "#2c2f36"
			: hex(shade(muted(dark, 0.25), -0.2));
	const skirtGround =
		lightness(main) > 0.7 ? hex(shade(main, -0.3)) : hex(shade(main, -0.12));
	const look: RoomLook = {
		colors: {
			accent: wall,
			backdrop: ground,
			skirt: skirtGround,
			micFlag: lightness(main) > 0.85 ? "#e9e9e6" : main,
			label: main,
			lectern: wall,
			lecternLogo: wall,
		},
		// (Its color washed up the wall either side of the backdrop.)
		cove: glowOf(team.colors),
	};
	const square = logoSquare(logo, 512, 0.84);
	if (square) {
		look.logo = square;
	}
	if (!canvasHere()) {
		return look;
	}
	const pic = makeCanvas();
	[pic.width, pic.height] = room.atlas;
	const g = pen2d(pic);
	if (!g) {
		return look;
	}
	for (const s of room.slots) {
		if (s.kind === "backdrop") {
			paintBackdrop(g, s, team, logo, ground, ink);
		} else if (s.kind === "skirt") {
			paintSkirt(g, s, team, logo, skirtGround, accent);
		}
	}
	look.pic = pic;
	return look;
};

// ---- its people -------------------------------------------------------------

// WHAT A PLAYER WEARS TO HIS: his own clothes or the team's sweats - a
// hoodie, a T-shirt, a sweater - never a suit (see planeDress).
export const podiumDress = (
	pid: number,
	seed: string,
	colors: [string, string, string] | undefined,
	look: Look,
): Look => planeDress(pid, `podium|${seed}`, colors, false, look);

// THE PRESS: reporters in shirts, polos, sweaters, a jacket here and
// there, a third of them women; the camera crews in black; the
// photographers with their cameras; the team's media man in its
// quarter-zip.
const SHIRTS = ["#f2f2ee", "#cfdcec", "#d9dadd", "#e8ddd2", "#9fb3c8"];
const POLOS = [
	"#1f2a44",
	"#17181b",
	"#4a4d55",
	"#f2f2ee",
	"#5e1a26",
	"#2f5d4a",
];
const KNITS = [
	"#3a3c42",
	"#1f2a44",
	"#9a9ca1",
	"#5e1a26",
	"#234235",
	"#b08a5a",
];
const JACKETS = ["#1d2538", "#2b2e35", "#4a4d55", "#5a4a3a", "#18181a"];
const PANTS = [
	"#b39f78",
	"#2f3137",
	"#1f2633",
	"#263750",
	"#3e5677",
	"#17181b",
];
const SHOES = ["#141416", "#3b2618", "#f2f2f0", "#141416"];
export const REPORTER_PID = -101;
export const CREW_PID = -131;
export const PHOTO_PID = -141;
export const MEDIA_PID = -150;

// (Its own reporters, the same faces season on season: those who cover
// the team.)
const PRESS_CORPS = 28;
const reporter = (key: string, n: number): CrewMember => {
	const seed = `reporter|${key}|${n}`;
	const r = makeCourtRng(seed);
	const pick = <T>(xs: readonly T[]) => xs[Math.floor(r() * xs.length)]!;
	const female = r() < 0.33;
	const roll = r();
	const pants = pick(PANTS);
	let worn: CrewMember["dress"];
	if (roll < 0.3) {
		worn = dress(
			pick(SHIRTS),
			pants,
			{ sleeves: "long", plain: true, trousers: true },
			pick(SHOES),
		);
	} else if (roll < 0.55) {
		worn = dress(
			pick(POLOS),
			pants,
			{ sleeves: "short", plain: true, trousers: true },
			pick(SHOES),
		);
	} else if (roll < 0.8) {
		worn = dress(
			pick(KNITS),
			pants,
			{ sleeves: "long", plain: true, trousers: true },
			pick(SHOES),
		);
	} else {
		worn = dress(
			pick(JACKETS),
			pants,
			{ sleeves: "long", shirt: pick(SHIRTS), trousers: true },
			pick(SHOES),
		);
	}
	return {
		pid: REPORTER_PID - n,
		role: "staff",
		team: 1,
		hgt: female ? 62 + r() * 7 : 67 + r() * 8,
		weight: female ? 120 + r() * 50 : 150 + r() * 80,
		face: faceFor(seed, female),
		dress: worn,
		extra: true,
	};
};
const cameraman = (n: number, key: string): CrewMember => {
	const seed = `crew|${key}|${n}`;
	const r = makeCourtRng(seed);
	return {
		pid: CREW_PID - n,
		role: "staff",
		team: 1,
		hgt: 67 + r() * 8,
		weight: 160 + r() * 80,
		face: faceFor(seed, r() < 0.15),
		dress: dress(
			["#16171a", "#1f2026", "#2a2c31", "#1f2a44"][Math.floor(r() * 4)]!,
			["#16171a", "#263750", "#3d3a33", "#4b4d38"][Math.floor(r() * 4)]!,
			{ sleeves: r() < 0.6 ? "short" : "long", plain: true, trousers: true },
			r() < 0.5 ? "#141416" : "#3b2618",
		),
	};
};
const photographer = (n: number, key: string): CrewMember => {
	const seed = `podiumPhoto|${key}|${n}`;
	const r = makeCourtRng(seed);
	return {
		pid: PHOTO_PID - n,
		role: "photo",
		team: 1,
		hgt: 66 + r() * 8,
		weight: 150 + r() * 70,
		face: faceFor(seed, r() < 0.3),
		dress: dress(
			["#18181c", "#262a33", "#3a3a3d"][Math.floor(r() * 3)]!,
			["#18181a", "#4b4334", "#2b2e35"][Math.floor(r() * 3)]!,
			{ sleeves: r() < 0.5 ? "short" : "long", camera: true },
			r() < 0.5 ? "#141416" : "#e6e6e2",
		),
	};
};
const mediaMan = (team: PodiumTeam): CrewMember => {
	const key = `${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;
	const seed = `media|${key}`;
	const r = makeCourtRng(seed);
	const dark = byDark(team.colors)[0]!;
	const top =
		lightness(dark) > 0.45 || lightness(dark) < 0.05 ? "#1d1f24" : dark;
	const female = r() < 0.4;
	return {
		pid: MEDIA_PID,
		role: "staff",
		team: 1,
		hgt: female ? 63 + r() * 6 : 68 + r() * 7,
		weight: female ? 125 + r() * 40 : 160 + r() * 60,
		face: faceFor(seed, female),
		dress: dress(
			top,
			["#2f3137", "#1f2633", "#b39f78"][Math.floor(r() * 3)]!,
			{ sleeves: "long", trousers: true },
			"#141416",
			colorsOf(team.colors)[1] ?? top,
		),
	};
};

// The table: half its length, how deep; the chairs at it, how high over the
// stage (see podium.py).
const TABLE = { x: 4, d: 2.5 } as const;
const SEAT_UP = 1.6;
// Sat in a chair: his hips this high over its seat, a little behind its
// middle.
const HIPS_OVER = 0.22;
const HIPS_BACK = 0.1;
const dirOf = (s: RoomSpot) => ({ x: Math.cos(s.angle), y: Math.sin(s.angle) });
type Pt = { x: number; y: number };
const off = (s: Pt, d: Pt, k: number): Pt => ({
	x: s.x + d.x * k,
	y: s.y + d.y * k,
});

// WHO IS AT THE TABLE, round the minute: each turn from when to when, who,
// in which chair (0 the left as the cameras see it). (The general manager
// and the head coach: pids of the crew's.)
type Turn = { t0: number; t1: number; who: { pid: number; chair: number }[] };
// The questions round the minute: when each is asked.
type Ask = { t0: number; t1: number };

// What a man at the table does over a time: listening while he is asked,
// talking after, a smile or a laugh in it - his own steps, from t0 to t1.
type Step = { t0: number; t1: number; anim: AnimName };
const answering = (
	t0: number,
	t1: number,
	asks: Ask[],
	talks: boolean,
	r: () => number,
	// How he feels (see mood.ts).
	feels: Mood,
	// How he sits as he hears a question out, or the other answer one.
	hears: AnimName,
): Step[] => {
	const out: Step[] = [];
	let t = t0;
	const inTurn = asks
		.filter((a) => a.t0 < t1 && a.t1 > t0)
		.toSorted((a, b) => a.t0 - b.t0);
	const say = (a: number, b: number) => {
		if (b - a < 1) {
			return;
		}
		if (!talks) {
			out.push({ t0: a, t1: b, anim: hears });
			return;
		}
		// (Something in the middle of a long answer: a laugh or a smile - or,
		// the season gone, he stops, and gathers himself.)
		if (b - a > 6000 && r() < 0.7) {
			const m = a + (b - a) * (0.35 + r() * 0.3);
			const light = 0.5 + 0.8 * feels.joy;
			const roll = r();
			const k: AnimName =
				roll >= light
					? feels.joy < 0
						? hears
						: "sitSmile"
					: roll < 0.5 * light
						? "sitLaugh"
						: "sitSmile";
			out.push(
				{ t0: a, t1: m, anim: "sitMicTalk" },
				{ t0: m, t1: m + 2200, anim: k },
				{ t0: m + 2200, t1: b, anim: "sitMicTalk" },
			);
			return;
		}
		out.push({ t0: a, t1: b, anim: "sitMicTalk" });
	};
	for (const a of inTurn) {
		say(t, Math.max(t, a.t0));
		out.push({
			t0: Math.max(t0, a.t0),
			t1: Math.min(t1, a.t1),
			anim: hears,
		});
		t = Math.min(t1, a.t1);
	}
	say(t, t1);
	return out.filter((s) => s.t1 - s.t0 >= 1);
};

// Steps to beats, all round the minute (sorted, end to end).
const beatsOf = (steps: (Step & { at: Pt; yaw: number })[]): Beat[] =>
	steps
		.toSorted((a, b) => a.t0 - b.t0)
		.map((s) => ({ t0: s.t0, t1: s.t1, at: s.at, yaw: s.yaw, anim: s.anim }));

// A loop of his own over the minute, cut for the times he asks his
// question.
const withAsks = (
	steps: [AnimName, number][],
	asks: Ask[],
): [number, number, AnimName][] => {
	const total = steps.reduce((a, [, ms]) => a + ms, 0);
	const k = DAY_LOOP / total;
	const out: [number, number, AnimName][] = [];
	let t = 0;
	const sorted = asks.toSorted((a, b) => a.t0 - b.t0);
	for (const [anim, ms0] of steps) {
		const t0 = t;
		const t1 = t + ms0 * k;
		t = t1;
		let from = t0;
		for (const a of sorted) {
			if (a.t1 <= from || a.t0 >= t1) {
				continue;
			}
			if (a.t0 > from) {
				out.push([from, a.t0, anim]);
			}
			from = Math.min(t1, a.t1);
		}
		if (t1 - from > 1) {
			out.push([from, t1, anim]);
		}
	}
	for (const a of sorted) {
		out.push([a.t0, a.t1, "sitTalk"]);
	}
	return out.toSorted((a, b) => a[0] - b[0]);
};

// What a reporter does with the minute: listening, on his phone (taking it
// down), back in his chair.
const ROW_LOOPS: [AnimName, number][][] = [
	[
		["sitListen", 14_000],
		["planePhone", 18_000],
		["sitListen", 12_000],
		["planePhone", 16_000],
	],
	[
		["planePhone", 22_000],
		["sitListen", 9000],
		["planePhone", 20_000],
		["sitListen", 9000],
	],
	[
		["sitListen", 20_000],
		["planeRest", 8000],
		["sitListen", 16_000],
		["planePhone", 16_000],
	],
	[
		["planePhone", 30_000],
		["sitListen", 6000],
		["planePhone", 24_000],
	],
];

// Where the men at the table are kept while it is not their turn: out of
// the room, behind the stage's wall.
const AWAY = 25;

export const stagePodium = ({
	room,
	players,
	team,
	season,
	seed,
	feels = mood(0, 0),
}: {
	room: Room;
	// How the team feels that day (see mood.ts dayMood).
	feels?: Mood;
	players: { pid: number; ovr?: number }[];
	team: PodiumTeam;
	season?: number;
	seed: string;
}): Staged => {
	const rng = makeCourtRng(`podium|${seed}|${season ?? ""}`);
	const sp = spotsOf(room);
	const { hx, hy, rz, tgy, tz } = measuresOf(room);
	const key = `${team.region ?? ""}|${team.name ?? team.abbrev ?? ""}`;
	const placed: Placed[] = [];
	const coach = coachesOf(team, 0)[0]!;
	const gm = frontOffice(team, 1)[0]!;
	// (What they have on made as cloth: they are who it is about.)
	const cast: CrewMember[] = [coach, gm].map((m) => ({
		...m,
		dress: inCloth(m.dress),
	}));

	// WHO TALKS: its best player first, then one of the next few; then the
	// general manager and the head coach together. (Fewer players, the
	// others longer.)
	const best = players.toSorted((a, b) => (b.ovr ?? 0) - (a.ovr ?? 0));
	const first = best[0];
	const next = best.slice(1, 5);
	const second = next[Math.floor(rng() * next.length)];
	const turns: Turn[] = [];
	const OFFICE = { t0: 40_000, t1: DAY_LOOP };
	if (first && second) {
		turns.push(
			{ t0: 0, t1: 22_000, who: [{ pid: first.pid, chair: 1 }] },
			{ t0: 22_000, t1: OFFICE.t0, who: [{ pid: second.pid, chair: 0 }] },
		);
	} else if (first) {
		turns.push({ t0: 0, t1: OFFICE.t0, who: [{ pid: first.pid, chair: 1 }] });
	}
	turns.push({
		t0: turns.length > 0 ? OFFICE.t0 : 0,
		t1: DAY_LOOP,
		who: [
			{ pid: gm.pid, chair: 0 },
			{ pid: coach.pid, chair: 1 },
		],
	});
	// THE QUESTIONS: two to each turn - the first as it begins (the second
	// player's, well into his: he is on from where the last left off).
	const asks: Ask[] = [];
	for (const [k, turn] of turns.entries()) {
		const len = turn.t1 - turn.t0;
		const firstAt = k === 1 ? turn.t0 + len * 0.45 : turn.t0;
		asks.push({ t0: firstAt, t1: firstAt + 3000 });
		if (k !== 1) {
			const at = turn.t0 + len * (turn.who.length > 1 ? 0.5 : 0.64);
			asks.push({ t0: at, t1: at + 2500 });
		}
	}

	// The men at the table: in their chairs on their turn, away the rest.
	const seatAt = (i: number) => {
		const c = sp.seats[i] ?? sp.seats[0]!;
		return { at: off(c, dirOf(c), -HIPS_BACK), yaw: c.angle };
	};
	// (Away: each a few feet from the next - turned as he will sit, so he
	// isn't seen turning round as he comes on.)
	const awayOf = (k: number) => ({
		at: { x: -6 + 4 * k, y: -hy - AWAY },
		yaw: sp.seats[0]?.angle ?? 0,
	});
	const byPid = new Map<number, (Step & { at: Pt; yaw: number })[]>();
	for (const turn of turns) {
		for (const [j, w] of turn.who.entries()) {
			const s = seatAt(w.chair);
			// (Of two, the first answers the first question, the other the
			// second.)
			const talksAt = (a: Ask) =>
				turn.who.length === 1 || (j === 0) === a.t0 < (turn.t0 + turn.t1) / 2;
			const own = asks.filter((a) => a.t0 >= turn.t0 && a.t0 < turn.t1);
			const pr = makeCourtRng(`podium|talk|${seed}|${w.pid}|${turn.t0}`);
			const hears: AnimName = pr() < 0.45 ? "sitMicBack" : "sitMicListen";
			let steps: Step[];
			if (turn.who.length === 1) {
				steps = answering(
					turn.t0,
					turn.t1,
					own,
					true,
					pr,
					feels,
					"sitMicListen",
				);
			} else {
				// Two of them: each talks after his question, listens to the
				// other.
				steps = [];
				const marks = [turn.t0, ...own.flatMap((a) => [a.t0, a.t1]), turn.t1];
				for (let m = 0; m + 1 < marks.length; m++) {
					const a = marks[m]!;
					const b = marks[m + 1]!;
					const asked = own.find((q) => q.t0 === a);
					if (asked) {
						steps.push({ t0: a, t1: b, anim: "sitMicListen" });
					} else {
						const prev = own.filter((q) => q.t1 <= a).at(-1);
						const mine = prev ? talksAt(prev) : j === 0;
						steps.push(...answering(a, b, [], mine, pr, feels, hears));
					}
				}
			}
			const list = byPid.get(w.pid) ?? [];
			list.push(...steps.map((st) => ({ ...st, at: s.at, yaw: s.yaw })));
			byPid.set(w.pid, list);
		}
	}
	for (const [k, [pid, list]] of [...byPid].entries()) {
		const away = awayOf(k);
		// (Away, the rest of the minute.)
		const sorted = list.toSorted((a, b) => a.t0 - b.t0);
		const filled: (Step & { at: Pt; yaw: number })[] = [];
		let t = 0;
		for (const s of sorted) {
			if (s.t0 > t + 1) {
				filled.push({ t0: t, t1: s.t0, anim: "sitListen", ...away });
			}
			filled.push(s);
			t = s.t1;
		}
		if (t < DAY_LOOP - 1) {
			filled.push({ t0: t, t1: DAY_LOOP, anim: "sitListen", ...away });
		}
		placed.push({
			pid,
			beats: beatsOf(filled),
			anim: "sitMicListen",
			floor: rz,
		});
	}

	// THE REPORTERS: more of them in the front rows and nearer the aisle,
	// some chairs empty; each question asked by one of them (the front
	// rows' first).
	const nRows = sp.rows.length;
	const want = 13 + Math.floor(rng() * 5);
	const order = sp.rows
		.map((s, i) => {
			const row = Math.floor(i / 10);
			const inner = Math.abs(s.x) < 6 ? 0.15 : 0;
			return { i, r: rng() * (1 - row * 0.2 + inner) };
		})
		.toSorted((a, b) => b.r - a.r)
		.slice(0, Math.min(want, nRows))
		.map(({ i }) => i)
		.toSorted((a, b) => a - b);
	const askers = new Map<number, Ask[]>();
	const front = order.filter((i) => i < 20);
	asks.forEach((a, k) => {
		const pool = front.length > 0 ? front : order;
		const i = pool[(k * 3 + Math.floor(rng() * pool.length)) % pool.length]!;
		askers.set(i, [...(askers.get(i) ?? []), a]);
	});
	const corps = Array.from({ length: PRESS_CORPS }, (_, k) => ({
		k,
		r: rng(),
	}))
		.toSorted((a, b) => a.r - b.r)
		.map(({ k }) => k);
	order.forEach((i, n) => {
		const s = sp.rows[i]!;
		const m = reporter(key, corps[n % PRESS_CORPS]!);
		cast.push({ ...m, pid: REPORTER_PID - n });
		const loop = ROW_LOOPS[Math.floor(rng() * ROW_LOOPS.length)]!;
		const steps = withAsks(loop, askers.get(i) ?? []);
		const at = off(s, dirOf(s), -HIPS_BACK);
		placed.push({
			pid: REPORTER_PID - n,
			beats: steps.map(([t0, t1, anim]) => ({
				t0,
				t1,
				at,
				yaw: s.angle,
				anim,
			})),
			anim: steps[0]![2],
			hips: s.z + HIPS_OVER,
		});
	});

	// BEHIND THE CAMERAS: a man to each, minding it.
	sp.cams.forEach((c, n) => {
		const m = cameraman(n, key);
		cast.push(m);
		const shift = (n * 7000) % 20_000;
		placed.push({
			pid: m.pid,
			beats: loopBeats(c, c.angle, [
				["easy", 14_000 + shift],
				["hips", 7000],
				["easy", 18_000],
				["crossed", 21_000 - shift],
			]),
			anim: "easy",
		});
	});
	// THE PHOTOGRAPHERS: one down on a knee in front of the stage, one
	// stood by the wall.
	if (sp.kneel) {
		const m = photographer(0, key);
		cast.push(m);
		placed.push({
			pid: m.pid,
			beats: loopBeats(sp.kneel, sp.kneel.angle, [["kneelShoot", 60_000]]),
			anim: "kneelShoot",
		});
	}
	if (sp.photo) {
		const m = photographer(1, key);
		cast.push(m);
		placed.push({
			pid: m.pid,
			beats: loopBeats(sp.photo, sp.photo.angle, [["shootStand", 60_000]]),
			anim: "shootStand",
		});
	}
	// THE TEAM'S MEDIA MAN, by the end of the stage.
	if (sp.pr) {
		const m = mediaMan(team);
		cast.push(m);
		placed.push({
			pid: m.pid,
			beats: loopBeats(sp.pr, sp.pr.angle, [
				["crossed", 24_000],
				["hips", 9000],
				["crossed", 15_000],
				["easy", 12_000],
			]),
			anim: "crossed",
		});
	}

	// THE CAMERAS: the first turn from the back of the room first, over the
	// rows; in on whoever talks, and from the side; a turn among the
	// reporters, from the stage; the two of them together, then each.
	const seat = (i: number) => sp.seats[i] ?? sp.seats[0]!;
	const faceOf = (i: number) => {
		const c = seat(i);
		// (His chest, his head over it in the top of the picture, as a
		// broadcast has him.)
		return { x: c.x, y: c.y + 0.35, z: tz + 0.95 };
	};
	// In on him from down the aisle, between the rows (from further back,
	// the front rows' heads would be in it): straight on, or from the
	// aisle's other side.
	// (One of two: in closer, a little off the other - not half of him in
	// the edge of it.)
	const medium = (i: number, two = false) => {
		const f0 = faceOf(i);
		const side = Math.sign(f0.x) || 1;
		const f = two ? { ...f0, x: f0.x + side * 0.35 } : f0;
		const w = two ? 5.2 : 6.2;
		// (Or from up past the front row, nobody's head under it.)
		return [3, -0.6].flatMap((y) =>
			[side, -side].map((s) =>
				across(
					{ x: s * 0.45, y, z: 5.3 },
					{ x: s * 0.4, y: y - 0.7, z: 5.25 },
					f,
					w,
					w * 0.9,
				),
			),
		);
	};
	// From in front of the stage, off to his side.
	const sideOn = (i: number) => {
		const f = faceOf(i);
		const side = Math.sign(f.x) || 1;
		return [side, -side].map((s) =>
			across(
				{ x: f.x + s * 6.2, y: tgy + 6.0, z: 5.0 },
				{ x: f.x + s * 5.8, y: tgy + 5.5, z: 4.95 },
				f,
				6.2,
				5.6,
			),
		);
	};
	const wide = [1, -1].map((s) =>
		across(
			{ x: s * (hx - 1.8), y: hy - 1.6, z: 7.6 },
			{ x: s * (hx - 3.0), y: hy - 2.0, z: 7.4 },
			{ x: -s * 1.0, y: tgy - 0.5, z: 3.2 },
			30,
			26,
		),
	);
	const reverse = [1, -1].map((s) =>
		across(
			{ x: s * 5.6, y: tgy + 1.4, z: 6.8 },
			{ x: s * 5.0, y: tgy + 1.9, z: 6.7 },
			{ x: -s * 1.5, y: 6.0, z: 3.4 },
			27,
			24,
		),
	);
	const both = [
		across(
			{ x: 0, y: 3.0, z: 5.2 },
			{ x: 0, y: 2.2, z: 5.15 },
			{ x: 0, y: faceOf(0).y - 0.1, z: tz + 0.75 },
			7.8,
			7.2,
		),
	];
	const shots: Take[] = [];
	for (const [k, turn] of turns.entries()) {
		const len = turn.t1 - turn.t0;
		if (turn.who.length > 1) {
			shots.push(
				{ ms: len * 0.25, cam: both, stay: true },
				{ ms: len * 0.3, cam: medium(turn.who[0]!.chair, true), stay: true },
				{ ms: len * 0.45, cam: medium(turn.who[1]!.chair, true), stay: true },
			);
		} else if (k === 0) {
			const c = turn.who[0]!.chair;
			shots.push(
				{ ms: len * 0.32, cam: wide },
				{ ms: len * 0.41, cam: medium(c), stay: true },
				{ ms: len * 0.27, cam: sideOn(c), stay: true },
			);
		} else {
			const c = turn.who[0]!.chair;
			shots.push(
				{ ms: len * 0.44, cam: medium(c), stay: true },
				{ ms: len * 0.28, cam: reverse },
				{ ms: len * 0.28, cam: sideOn(c), stay: true },
			);
		}
	}
	// Their chairs, up to the table.
	const sat: Sat = {
		up: SEAT_UP,
		table: {
			x0: -TABLE.x,
			x1: TABLE.x,
			y0: tgy - TABLE.d / 2,
			y1: tgy + TABLE.d / 2,
			z: tz,
		},
	};
	const seats = (x: number, y: number) =>
		sp.seats.some((_, i) => {
			const { at } = seatAt(i);
			return Math.hypot(at.x - x, at.y - y) < 0.05;
		})
			? sat
			: undefined;
	// The reporters, their faces: who of them asked last.
	const crowd = order.map((i) => {
		const s = sp.rows[i]!;
		return { x: s.x, y: s.y, z: s.z + 2.4 };
	});
	const askerOf = asks.map((a) =>
		order.findIndex((i) => askers.get(i)?.includes(a)),
	);
	return {
		...assemble({ placed, cast, shots, walls: room, seats }),
		house: {
			crowd,
			faces: (pid) => byPid.has(pid),
			asks: (t) => {
				const u = t % DAY_LOOP;
				let last: number | undefined;
				let from = -Infinity;
				for (const [k, a] of asks.entries()) {
					if (a.t0 <= u && a.t0 > from) {
						from = a.t0;
						last = askerOf[k];
					}
				}
				return last;
			},
		},
		strangers: (pid) => pid <= REPORTER_PID && pid > MEDIA_PID,
	};
};
