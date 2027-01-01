import { reporterChair, tableSeat } from "./courtsideLayout.ts";
import { generate, type FaceConfig } from "facesjs";
import type { Race } from "../../../../common/types.ts";
import { makeCourtRng } from "../courtRng.ts";
import { shade } from "./colors.ts";
import type { Look } from "./dress.ts";
import {
	COURT_W,
	BENCH_SEATS,
	CORNER_CAMERA_Y,
	MOP_Y,
	PHOTO_BACK,
	PHOTO_ROW,
	seatSpot,
	type Pt,
	type Side,
	benchEnd,
} from "./geometry.ts";
import type { AnimName } from "./poses.ts";
import { arenaSpecFor, type ArenaSpec } from "./arenaSpec.ts";
import { ASSISTANTS } from "./handshake.ts";

// WHO THE PEOPLE ON THE FLOOR WHO DON'T PLAY ARE, and what they wear: of a file
// of its own, with nothing of what they do there (crew.ts) - a page that has only
// their heads made, before a game is watched (see headsAhead.ts), moves nobody.

export type CrewRole =
	| "ref"
	| "coach"
	// A college bench's assistant coaches (see handshake.ts ASSISTANTS).
	| "assistant"
	| "photo"
	| "table"
	| "mop"
	| "staff"
	| "dance"
	| "trainer";
export type CrewMember = {
	// Never a player's: crew are numbered below zero.
	pid: number;
	role: CrewRole;
	// A coach's team; a photographer's end of the floor (0 the left).
	team: Side;
	// A photographer's place on the baseline; a chair at the scorer's table;
	// a dancer's in the routine.
	spot?: Pt & { z?: number };
	// A dancer: of the timeouts, how many the dance team comes out for.
	share?: number;
	hgt: number;
	weight: number;
	face: FaceConfig;
	// What he wears (the head comes from his face; see Court3D).
	dress: Pick<Look, "kit" | "gear" | "outfit">;
	// One of a scene's crowd of its own, not who it is about (the people at
	// the tables round a draft pick - see draftGuests.ts): on the graphics
	// card, his head drawn in its turn, and soft when it is big - and his
	// head with depth only as fine as somebody at the back's is (see
	// headGeo.ts HeadDeep `far`).
	extra?: true;
};

type TeamLike = {
	region?: string;
	name?: string;
	abbrev?: string;
	colors?: [string, string, string];
};

// faces.js draws on Math.random; seeded here, so the same people turn up
// every time the game is shown. Officials and coaches wear nothing on their
// heads - no caps, no headbands.
export const faceFor = (
	seed: string,
	female: boolean,
	race?: Race,
): FaceConfig => {
	const real = Math.random;
	Math.random = makeCourtRng(`face|${seed}`);
	try {
		const face = generate(undefined, {
			gender: female ? "female" : "male",
			...(race ? { race } : {}),
		});
		return {
			...face,
			accessories: { ...face.accessories, id: "none" },
			// (A broken nose's mask is a player's.)
			...(face.glasses.id === "facemask" && {
				glasses: { ...face.glasses, id: "none" },
			}),
		};
	} finally {
		Math.random = real;
	}
};

// WHO ONE OF THEM IS: a woman or a man (`women`: how many of them are), and
// the height (inches), weight and face that go together - one roll for all
// of it, not a man's face on a build picked apart from it.
const somebody = (
	seed: string,
	r: () => number,
	women: number,
): Pick<CrewMember, "hgt" | "weight" | "face"> => {
	const female = r() < women;
	return {
		hgt: (female ? 63 : 68) + r() * 7,
		weight: (female ? 122 : 162) + r() * 45,
		face: faceFor(seed, female),
	};
};

// Clothes, not a uniform: a top, trousers (tights under shorts of the same
// color), shoes.
export const dress = (
	top: string,
	pants: string,
	outfit: Look["outfit"],
	shoe = "#141416",
	trim = top,
): CrewMember["dress"] => ({
	kit: {
		jersey: top,
		trim,
		number: top,
		numberEdge: top,
		shorts: pants,
		stripe: pants,
		sock: pants,
		shoe,
		sole: shoe,
	},
	gear: {
		tights: { legs: "RL", color: pants },
		shoe,
		sole: shade(shoe, shoe === "#141416" ? 0.25 : -0.25),
		sock: pants,
	},
	outfit,
});

// WHAT HE HAS ON MADE AS CLOTH, NOT PAINTED ON HIM (see meshBody.ts
// wearOf): over a shirt, his jacket and trousers a suit's (see
// staffWear.ts), his tie down his shirt or its collar open; otherwise a top
// and trousers of their own (see streetWear.ts).
export const inCloth = (worn: CrewMember["dress"]): CrewMember["dress"] => {
	const { outfit } = worn;
	if (!outfit?.trousers || outfit.cloth || outfit.street) {
		return worn;
	}
	return {
		...worn,
		outfit: outfit.shirt
			? { ...outfit, cloth: "suit" }
			: {
					...outfit,
					plain: true,
					street: {
						...(outfit.sleeves === "short"
							? { top: "tee" }
							: outfit.plain
								? { top: "crew" }
								: { top: "track", topStyle: "quarterZip" }),
						bottom: "jeans",
						bottomStyle: "chinos",
					},
				},
	};
};

// AN OFFICIAL'S SHIRT, BY SEASON: the old black and white stripes until the
// gray came in (the early '70s); gray with a black V-neck since; and since
// 2009 the gray of today, faint stripes down it, black raglan sleeves - up
// over his shoulders to his collar - and a black panel down each side, a
// red, white and blue V-neck. Black trousers, always. (Or the stripes
// whatever the season: see ArenaSpec.officials.)
export const REF_GRAY_FROM = 1971;
export const REF_RAGLAN_FROM = 2009;
const REF_PANTS = "#16161a";
export const refDress = (
	season: number | undefined,
	stripes = false,
): CrewMember["dress"] => {
	const s = season ?? Infinity;
	if (stripes || s < REF_GRAY_FROM) {
		return dress("#f2f2ef", REF_PANTS, {
			sleeves: "short",
			stripes: "#16161a",
			trousers: true,
			cloth: "ref",
			neckTrim: ["#16161a"],
		});
	}
	if (s < REF_RAGLAN_FROM) {
		return dress("#a9adb4", REF_PANTS, {
			sleeves: "short",
			trousers: true,
			cloth: "ref",
			neckTrim: ["#16161a"],
		});
	}
	// (The third of its V-neck's colors its trim: see staffWear.ts staffOpt.)
	return dress(
		"#a9adb4",
		REF_PANTS,
		{
			sleeves: "short",
			stripes: "#b6bac1",
			sleeveColor: "#1b1c21",
			sides: "#1b1c21",
			trousers: true,
			cloth: "ref",
			neckTrim: ["#c8102e", "#f2f2ef", "#1d428a"],
		},
		undefined,
		"#1d428a",
	);
};
// A HEAD COACH'S CLOTHES, BY SEASON (his own every game - see crewFor): a
// suit and tie, in the colors of its day - dark and narrow-tied before the
// '70s; browns, tans and blues, some of them plaid, through the '70s; navy,
// charcoal, black and gray, some pinstriped, from the '80s - and since the
// league let them off suits (2020-21), most of them in a team quarter-zip.
export const QUARTER_ZIP_FROM = 2021;
const SUITS_BY = {
	old: ["#1d2333", "#24262c", "#151517", "#3a3f4a"],
	seventies: ["#5a4632", "#7a6446", "#3b3f52", "#6a6f78", "#4a3a2c", "#8a7a5c"],
	modern: ["#1d2333", "#24262c", "#151517", "#3a3f4a", "#2f2924"],
};
const CHECKS = ["#c9b48a", "#8b3a2e", "#d8cfb8", "#2e3b2a"];
const SHIRTS_70S = ["#f2f2ee", "#cfdcef", "#efe4c8", "#d9e4d0"];
export const coachDress = (
	r: () => number,
	team: TeamLike | undefined,
	season: number | undefined,
): CrewMember["dress"] => {
	const s = season ?? Infinity;
	const c0 = team?.colors?.[0] ?? "#2d3a55";
	const c1 = team?.colors?.[1] ?? "#c9b26b";
	const casual = r();
	const pick = <T>(a: T[]) => a[Math.floor(r() * a.length)]!;
	if (s >= QUARTER_ZIP_FROM && casual < 0.75) {
		// (The team's own: its color darkened, black, or a light gray - and
		// dark slacks.)
		const k = r();
		const top = k < 0.55 ? shade(c0, -0.12) : k < 0.85 ? "#17181c" : "#c9ccd1";
		return dress(
			top,
			r() < 0.6 ? "#1b1c21" : "#23252b",
			{ sleeves: "long", trousers: true, cloth: "quarterZip" },
			"#141416",
			k < 0.55 ? c1 : shade(c0, -0.12),
		);
	}
	const era = s < 1970 ? "old" : s < 1980 ? "seventies" : "modern";
	const suit = pick(SUITS_BY[era]);
	const plaid = era === "seventies" && r() < 0.4;
	const pin = era === "modern" && r() < 0.2;
	return dress(suit, suit, {
		sleeves: "long",
		shirt:
			era === "seventies"
				? pick(SHIRTS_70S)
				: r() < 0.7
					? "#f2f2ee"
					: "#cfdcef",
		tie: r() < 0.6 ? c0 : c1,
		trousers: true,
		cloth: "suit",
		...(plaid ? { check: pick(CHECKS) } : {}),
		...(pin ? { pin: shade(suit, 0.35) } : {}),
	});
};
const SUITS = ["#1d2333", "#24262c", "#151517", "#3a3f4a", "#2f2924"];
// Where along each baseline a photographer can be (feet across the floor),
// how many of those places are taken, and how many there are at most (their
// pids, -21 on down, stop short of the table's).
const PHOTO_FILL = 0.8;
const PHOTO_MOST = 20;
const PHOTO_TOPS = ["#18181c", "#262a33", "#3a3a3d", "#1f2a24", "#2d2230"];
const PHOTO_PANTS = ["#18181a", "#4b4334", "#2b2e35", "#3c3f46"];

const TABLE_TOPS = ["#16181d", "#22252c", "#1b2233", "#2a2a2e"];
// (Either side of the middle of the table - see scorersTable's front row.)
export const TABLE_SEATS = [42.6, 44.8, 49.2, 51.4];
export const TABLE_SEAT_Y = -8.1;
// The people behind the scorer's table are drawn before it, which hides
// them from the waist down.
export const atTable = (pid: number): boolean => pid <= -41 && pid > -50;
// (The officials: -1 on down, stopping short of the coaches'.)
export const isOfficial = (pid: number): boolean => pid <= -1 && pid > -11;

const teamKey = (t: TeamLike | undefined) =>
	`${t?.region ?? ""}|${t?.name ?? t?.abbrev ?? ""}`;

// Who works the game: the officials (three from the league's pool of them,
// so the same faces come round), each side's head coach (his own, every
// game), and the home building's photographers.
export const crewFor = (
	gid: number,
	away: TeamLike | undefined,
	home: TeamLike | undefined,
	spec: ArenaSpec = arenaSpecFor(home),
	// The season it is played in: what the officials and the coaches wear
	// (today's, if not said).
	season?: number,
	// A college game: each bench's assistant coaches too, sat at its end
	// nearest the table.
	college = false,
): CrewMember[] => {
	const out: CrewMember[] = [];
	const rng = makeCourtRng(`crew|${gid}`);
	const picked: number[] = [];
	while (picked.length < 3) {
		const n = Math.floor(rng() * 40);
		if (!picked.includes(n)) {
			picked.push(n);
		}
	}
	picked.forEach((n, i) => {
		const r = makeCourtRng(`ref|${n}`);
		out.push({
			pid: -1 - i,
			role: "ref",
			team: 0,
			hgt: 71 + r() * 6,
			weight: 185 + r() * 45,
			face: faceFor(`ref|${n}`, r() < 0.12),
			dress: refDress(season, spec.officials === "stripes"),
		});
	});
	([away, home] as const).forEach((team, t) => {
		const key = teamKey(team);
		const r = makeCourtRng(`coach|${key}`);
		// (Him, whatever the season; his clothes, the season's.)
		const clothes = coachDress(makeCourtRng(`coachDress|${key}`), team, season);
		out.push({
			pid: headCoach(t as Side),
			role: "coach",
			team: t as Side,
			hgt: 70 + r() * 8,
			weight: 180 + r() * 60,
			face: faceFor(`coach|${key}`, r() < 0.12),
			dress: clothes,
		});
		for (let j = 0; college && j < ASSISTANTS; j++) {
			const seed = `assistant|${key}|${j}`;
			const ra = makeCourtRng(seed);
			out.push({
				pid: assistantPid(t as Side, j),
				role: "assistant",
				team: t as Side,
				spot: seatSpot(t as Side, assistantChair(t as Side, j)),
				hgt: 69 + ra() * 9,
				weight: 170 + ra() * 60,
				face: faceFor(seed, ra() < 0.12),
				dress: coachDress(makeCourtRng(`${seed}|dress`), team, season),
			});
		}
	});
	// A row of them along each baseline either side of the basket, shoulder
	// to shoulder - a gap here and there - just off the floor. (The same
	// faces every night, as everyone's who works in a building: their heads
	// kept on the device from the last game there - see headStore.ts. The
	// night's own: which places are taken, who sits where in them.)
	const pr = makeCourtRng(`photo|${teamKey(home)}|${gid}`);
	let n = 0;
	for (const end of [0, 1] as const) {
		for (const y of PHOTO_ROW) {
			if (pr() > PHOTO_FILL || n >= PHOTO_MOST) {
				continue;
			}
			const seed = `photo|${teamKey(home)}|${n}`;
			const r = makeCourtRng(seed);
			out.push({
				pid: -21 - n,
				role: "photo",
				team: end,
				spot: {
					x:
						end === 0
							? -PHOTO_BACK - r() * 0.3
							: COURT_W + PHOTO_BACK + r() * 0.3,
					y: y + (r() - 0.5) * 0.5,
				},
				...somebody(seed, r, 0.3),
				dress: dress(
					PHOTO_TOPS[Math.floor(r() * PHOTO_TOPS.length)]!,
					PHOTO_PANTS[Math.floor(r() * PHOTO_PANTS.length)]!,
					{ sleeves: r() < 0.5 ? "short" : "long", camera: true },
					r() < 0.5 ? "#141416" : "#e6e6e2",
				),
			});
			n += 1;
		}
	}
	// At the scorer's table: the official scorer, the clock and the shot
	// clock, the announcer - in the league's dark polos and jackets.
	const tr = makeCourtRng(`table|${teamKey(home)}`);
	TABLE_SEATS.forEach((x, n) => {
		const seed = `table|${teamKey(home)}|${n}`;
		const r = makeCourtRng(seed);
		out.push({
			pid: -41 - n,
			role: "table",
			team: 0,
			// (Shoulder to shoulder: no nearer the next man than his elbows are
			// out on the table.)
			spot: tableSeat(spec.courtside, x + (tr() - 0.5) * 0.1, TABLE_SEAT_Y),
			...somebody(seed, r, 0.35),
			dress: dress(
				TABLE_TOPS[Math.floor(r() * TABLE_TOPS.length)]!,
				"#1c1c20",
				r() < 0.5
					? { sleeves: "short" }
					: { sleeves: "long", shirt: "#f2f2ee" },
			),
		});
	});
	// The moppers, one at each end, in the home team's colors (see
	// mopState).
	([0, 1] as const).forEach((end) => {
		const seed = `mop|${teamKey(home)}|${end}`;
		const r = makeCourtRng(seed);
		out.push({
			pid: -61 - end,
			role: "mop",
			team: end,
			spot: MOP_HOME[end],
			...somebody(seed, r, 0.4),
			dress: dress(
				home?.colors?.[0] ?? "#8c1d40",
				"#1c1c20",
				{ sleeves: "short", towel: true },
				"#f2f2f2",
			),
		});
	});
	// Each team's athletic trainer, in a polo in its color and khakis - out
	// to a man of his down hurt (see trainerState).
	for (const t of [0, 1] as const) {
		const tm = t === 0 ? away : home;
		const seed = `trainer|${teamKey(tm)}`;
		const r = makeCourtRng(seed);
		out.push({
			pid: -97 - t,
			role: "trainer",
			team: t,
			...somebody(seed, r, 0.3),
			dress: dress(
				tm?.colors?.[0] ?? "#2a2c31",
				r() < 0.6 ? "#b9a98a" : "#2b2e35",
				{ sleeves: "short" },
				"#f2f2ee",
			),
		});
	}
	// The dance team, in the home colors (see danceState).
	DANCE_SPOTS.slice(0, spec.entertainment.dancers).forEach((at, n) => {
		const seed = `dance|${teamKey(home)}|${n}`;
		const r = makeCourtRng(seed);
		out.push({
			pid: -81 - n,
			role: "dance",
			team: 0,
			spot: at,
			share: spec.entertainment.danceShare,
			hgt: 64 + r() * 5,
			weight: 118 + r() * 20,
			face: faceFor(seed, true),
			dress: dress(
				home?.colors?.[0] ?? "#8c1d40",
				"#141416",
				{},
				"#f4f4f2",
				home?.colors?.[1] ?? "#f2c14e",
			),
		});
	});
	// The broadcast's sideline reporter, in her seat next to the home bench,
	// microphone in hand (see reporterState).
	{
		const seed = `reporter|${teamKey(home)}`;
		const r = makeCourtRng(seed);
		const suit = SUITS[Math.floor(r() * SUITS.length)]!;
		out.push({
			pid: REPORTER_PID,
			role: "staff",
			team: 0,
			spot: reporterChair(spec.courtside),
			...somebody(seed, r, 0.75),
			dress: inCloth(
				dress(suit, suit, {
					sleeves: "long",
					shirt: r() < 0.6 ? "#f2f2ee" : "#e7d6c9",
					trousers: true,
					mic: true,
				}),
			),
		});
	}
	// Stood about the floor all game: security at the two far corners, arms
	// folded; and a camera at each near corner (see staffState).
	STAFF.forEach((st, n) => {
		const seed = `staff|${teamKey(home)}|${n + 1}`;
		const r = makeCourtRng(seed);
		const guard = st.anim === "crossed";
		out.push({
			pid: REPORTER_PID - 1 - n,
			role: "staff",
			team: 0,
			spot: st.at,
			...(guard
				? {
						hgt: 70 + r() * 6,
						weight: 200 + r() * 50,
						face: faceFor(seed, r() < 0.15),
					}
				: somebody(seed, r, 0.15)),
			dress: guard
				? dress("#141519", "#141519", { sleeves: "long", plain: true })
				: dress(
						PHOTO_TOPS[Math.floor(r() * PHOTO_TOPS.length)]!,
						PHOTO_PANTS[Math.floor(r() * PHOTO_PANTS.length)]!,
						{ sleeves: "short", camera: true },
					),
		});
	});
	return out;
};

// (The sideline reporter's number, the rest of the staff's on down from it.)
export const REPORTER_PID = -71;
// STAFF ABOUT THE FLOOR, stood where they stand all game, facing the play
// side of the floor.
export const STAFF: { at: Pt; anim: AnimName }[] = [
	{ at: { x: -6.8, y: -5.2 }, anim: "crossed" },
	{ at: { x: COURT_W + 6.8, y: -5.2 }, anim: "crossed" },
	// (The broadcast's own, a camera on his shoulder, at each near corner
	// of the floor.)
	{ at: { x: -3.6, y: CORNER_CAMERA_Y }, anim: "shootStand" },
	{ at: { x: COURT_W + 3.6, y: CORNER_CAMERA_Y }, anim: "shootStand" },
];
// THE MOPPERS: one at each end, down on a knee behind the photographers,
// in front of the seats - outside the clear lane round the stanchion, back
// from where the official works the baseline - in the home team's colors. At a timeout or a break - the floor
// clear, everybody at the benches - each jogs out with his towel to the
// paint at his end (beside where a man went down there, if one did since
// the last), wipes the floor down low, and jogs back.
export const MOP_HOME: [Pt, Pt] = [
	{ x: -5.6, y: MOP_Y },
	{ x: COURT_W + 5.6, y: MOP_Y },
];
// THE DANCE TEAM: at a timeout, the teams in their huddles, out they run
// from the seats on the near side to center court - two rows, facing that
// side - and the routine, all of them as one (see dance), till the teams
// come back out; then off at a run the way they came, straight off the
// floor, not across it through the teams. Not every
// timeout (ArenaSpec.entertainment) - and only one the picture looks out
// over the whole floor for.
const DANCE_SPOTS: Pt[] = [
	{ x: COURT_W / 2 - 7.5, y: 29.5 },
	{ x: COURT_W / 2 - 2.5, y: 29.5 },
	{ x: COURT_W / 2 + 2.5, y: 29.5 },
	{ x: COURT_W / 2 + 7.5, y: 29.5 },
	{ x: COURT_W / 2 - 5, y: 24 },
	{ x: COURT_W / 2, y: 24 },
	{ x: COURT_W / 2 + 5, y: 24 },
];
// (A team's head coach, by number.)
export const headCoach = (team: Side): number => -11 - team;
// The build each of them is drawn with (in trousers made as cloth, a hand
// on his knee on them - see poses.ts Body.over).
// ---- a college bench's assistant coaches ---------------------------------------

// Their numbers (below the rest of the crew's), and each one's chair: the
// first nearest the table (see benchChairs.ts chairRange).
const assistantPid = (team: Side, j: number): number =>
	-101 - team * ASSISTANTS - j;
export const assistantChair = (team: Side, j: number): number =>
	benchEnd(team) === 0 ? BENCH_SEATS - 1 - j : j;
