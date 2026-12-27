import { generate, type FaceConfig } from "facesjs";
import { clipFrom } from "./withinShot.ts";
import type { Race } from "../../../../common/types.ts";
import { makeCourtRng } from "../courtRng.ts";
import {
	ballSpot,
	clamp,
	dist,
	FACING_US,
	lerp,
	LOOK_MOST,
	over,
	smooth01,
	turnToward,
	unit,
	yawTo,
} from "./crewSense.ts";
import { type RefsBall, refStates } from "./officials.ts";
import { ASIDE_COACH, asidesOf, asksUntil, WORD_HIS } from "./reviews.ts";
import type { CourtTimeline, Huddle } from "./director.ts";
import {
	arenaShotAt,
	ballBearing,
	recentFx,
	tensionAt,
	type Blend,
	type PlayerState,
	whereIs,
	floorSpotOf,
} from "./evaluate.ts";
import { shade, type Look } from "./figure.ts";
import {
	attacks,
	benchX,
	CHECK_IN_FRONT,
	CHECK_IN_Y,
	pathAt as alongPath,
	reporterSeat,
	COURT_H,
	COURT_W,
	huddleCoach,
	other,
	BENCH_SEATS,
	CORNER_CAMERA_Y,
	MOP_Y,
	PHOTO_BACK,
	PHOTO_ROW,
	seatSpot,
	standSpot,
	type Pt,
	type Pt3,
	type Side,
	benchEnd,
} from "./geometry.ts";
import { loopPhase } from "./loopTime.ts";
import { callAt, coachSpot } from "./intro.ts";
import {
	bodyOf,
	HUG_APART,
	HUG_MS,
	HUG_SIDE,
	type AnimName,
	type Body,
} from "./poses.ts";
import { arenaSpecFor, type ArenaSpec } from "./arenaSpec.ts";
import {
	ANALYST_PID,
	HOST_PID,
	micsAt,
	onAirSpots,
	THEIR_CAMERA_PID,
} from "./broadcasters.ts";
import { STAFF_ON, STAFF_OVER } from "./staffWear.ts";
import { type BenchSeat, benchLife } from "./benchLife.ts";
import { atChair, gettingUp } from "./benchStand.ts";
import {
	ASSISTANTS,
	type HandshakeLine,
	type LineMan,
	lineState,
	STAFF_IN_LINE,
} from "./handshake.ts";

// THE PEOPLE ON THE FLOOR WHO DON'T PLAY: three officials working the game,
// each team's head coach in front of his bench, and the photographers down
// the baselines.
//
// None of them is in the play-by-play. Like the crowd, they are staged from
// the game as the director wrote it: the officials follow the ball and
// signal what each whistle was for, the coaches pace their boxes and react
// to the plays, the photographers shoot what happens at their end. All of it
// is read off the timeline at any moment, so a replay plays out the same.

export type CrewRole =
	| "ref"
	| "coach"
	// A college bench's assistant coaches (see handshake.ts ASSISTANTS).
	| "assistant"
	| "photo"
	| "table"
	| "media"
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
	spot?: Pt;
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
			spot: { x: x + (tr() - 0.5) * 0.1, y: TABLE_SEAT_Y },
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
	// The two on the air out on the floor through the warm-ups, a microphone
	// each, and their camera (see broadcasters.ts).
	const mr = makeCourtRng(`media|${teamKey(home)}|${gid}`);
	const spots = onAirSpots();
	for (const [pid, at] of [
		[HOST_PID, spots.host],
		[ANALYST_PID, spots.analyst],
	] as const) {
		const seed = `media|${teamKey(home)}|${-51 - pid}`;
		const r = makeCourtRng(seed);
		const suit = SUITS[Math.floor(mr() * SUITS.length)]!;
		const woman = mr() < 0.4;
		out.push({
			pid,
			role: "media",
			team: 0,
			spot: at,
			...somebody(seed, r, woman ? 1 : 0),
			dress: inCloth(
				dress(suit, suit, {
					sleeves: "long",
					shirt: r() < 0.7 ? "#f2f2ee" : "#cfdcef",
					...(woman ? {} : { tie: TIES[Math.floor(r() * TIES.length)] }),
					trousers: true,
					mic: true,
				}),
			),
		});
	}
	{
		const seed = `media|${teamKey(home)}|2`;
		const r = makeCourtRng(seed);
		out.push({
			pid: THEIR_CAMERA_PID,
			role: "media",
			team: 0,
			spot: spots.cameraman,
			...somebody(seed, r, 0.4),
			dress: dress(
				PHOTO_TOPS[Math.floor(r() * PHOTO_TOPS.length)]!,
				PHOTO_PANTS[Math.floor(r() * PHOTO_PANTS.length)]!,
				{ sleeves: "short", camera: true },
			),
		});
	}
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
			spot: reporterSeat(),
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
const REPORTER_PID = -71;
// STAFF ABOUT THE FLOOR, stood where they stand all game, facing the play
// side of the floor.
const STAFF: { at: Pt; anim: AnimName }[] = [
	{ at: { x: -6.8, y: -5.2 }, anim: "crossed" },
	{ at: { x: COURT_W + 6.8, y: -5.2 }, anim: "crossed" },
	// (The broadcast's own, a camera on his shoulder, at each near corner
	// of the floor.)
	{ at: { x: -3.6, y: CORNER_CAMERA_Y }, anim: "shootStand" },
	{ at: { x: COURT_W + 3.6, y: CORNER_CAMERA_Y }, anim: "shootStand" },
];
const staffState = (m: CrewMember, t: number): PlayerState => {
	const at = m.spot!;
	const anim = STAFF[REPORTER_PID - 1 - m.pid]!.anim;
	return {
		pid: m.pid,
		team: m.team,
		shown: true,
		x: at.x,
		y: at.y,
		z: 0,
		yaw: yawTo(at, { x: COURT_W / 2, y: COURT_H / 2 }),
		anim,
		phase: loopPhase(anim, t, m.pid * 0.37),
		moving: false,
	};
};

// THE MOPPERS: one at each end, down on a knee behind the photographers,
// in front of the seats - outside the clear lane round the stanchion, back
// from where the official works the baseline - in the home team's colors. At a timeout or a break - the floor
// clear, everybody at the benches - each jogs out with his towel to the
// paint at his end (beside where a man went down there, if one did since
// the last), wipes the floor down low, and jogs back.
const MOP_HOME: [Pt, Pt] = [
	{ x: -5.6, y: MOP_Y },
	{ x: COURT_W + 5.6, y: MOP_Y },
];
// Into the break (ms); wiping (ms); his pace there and back (feet a
// second); how far short of where a man went down he stops (feet); and
// back with this long (ms) to spare before the break is over.
const MOP_AFTER = 1500;
const MOP_MS = 2000;
const MOP_PACE = 12;
const MOP_SHORT = 1.3;
const MOP_SPARE = 1000;
const MOP_EASE = 250;
const MOP_BREAKS = new Set(["timeout", "period", "endOfPeriod"]);
const FELL = new Set<AnimName>([
	"fall",
	"takeCharge",
	"chargeDown",
	"hurt",
	"hurtKnee",
	"hurtAnkle",
	"hurtHead",
	"hurtHand",
	"hurtArm",
]);
type Wipe = { t0: number; at: Pt; there: number; done: number; back: number };
const wipeCache = new WeakMap<CourtTimeline, [Wipe[], Wipe[]]>();
const wipesOf = (tl: CourtTimeline): [Wipe[], Wipe[]] => {
	const had = wipeCache.get(tl);
	if (had) {
		return had;
	}
	const downs: { t: number; at: Pt }[] = [];
	for (const tr of tl.tracks.values()) {
		for (const a of tr.acts) {
			if (FELL.has(a.anim)) {
				const p = whereIs(tl, tr.pid, (a.t0 + a.t1) / 2);
				if (p.x > 0 && p.x < COURT_W && p.y > 0 && p.y < COURT_H) {
					downs.push({ t: a.t0, at: { x: p.x, y: p.y } });
				}
			}
		}
	}
	const out: [Wipe[], Wipe[]] = [[], []];
	let since = -Infinity;
	for (const brk of tl.beats) {
		if (!MOP_BREAKS.has(brk.type)) {
			continue;
		}
		// (From the horn, or the whistle for the timeout - a period's break
		// from its start - till play starts again.)
		const t0 =
			(brk.type === "period" ? brk.preStart : brk.actionStart) + MOP_AFTER;
		const t1 = (brk.type === "period" ? brk.actionStart : brk.end) - MOP_SPARE;
		for (const end of [0, 1] as const) {
			const home = MOP_HOME[end];
			const down = downs.findLast(
				(d) =>
					d.t > since &&
					d.t < brk.preStart &&
					(d.at.x < COURT_W / 2 ? 0 : 1) === end,
			);
			// (Otherwise the paint, somewhere about the rim.)
			const h = unit(Math.round(brk.preStart), end * 7 + 3);
			const spot = down?.at ?? {
				x: end === 0 ? 4 + h * 9 : COURT_W - 4 - h * 9,
				y: 25 + (unit(Math.round(brk.preStart), end * 11 + 5) - 0.5) * 9,
			};
			const L = Math.hypot(spot.x - home.x, spot.y - home.y);
			const go = Math.max(0, L - (down ? MOP_SHORT : 0));
			const run = (go / MOP_PACE) * 1000;
			if (t0 + 2 * run + MOP_MS > t1) {
				continue;
			}
			out[end].push({
				t0,
				at: {
					x: home.x + ((spot.x - home.x) * go) / (L || 1),
					y: home.y + ((spot.y - home.y) * go) / (L || 1),
				},
				there: t0 + run,
				done: t0 + run + MOP_MS,
				back: t0 + 2 * run + MOP_MS,
			});
		}
		since = brk.preStart;
	}
	wipeCache.set(tl, out);
	return out;
};
const mopState = (tl: CourtTimeline, t: number, m: CrewMember): PlayerState => {
	const home = MOP_HOME[m.team];
	const base = { pid: m.pid, team: m.team, shown: true, z: 0 };
	const court = { x: m.team === 0 ? 10 : COURT_W - 10, y: COURT_H / 2 };
	const w = wipesOf(tl)[m.team].findLast((x) => x.t0 <= t);
	// (Into each thing he does over a moment, out of what he did before.)
	const eased = (st: PlayerState, since: number, was: Blend): PlayerState => {
		const k = 1 - smooth01(since / MOP_EASE);
		return k > 0 ? { ...st, from: { ...was, w: k } } : st;
	};
	const jog = (A: Pt, B: Pt, a: number, b: number): PlayerState => {
		const u = Math.min(1, (t - a) / Math.max(1, b - a));
		return {
			...base,
			x: A.x + (B.x - A.x) * u,
			y: A.y + (B.y - A.y) * u,
			yaw: yawTo(A, B),
			anim: "jog",
			phase: (t / 1000) * 1.5,
			moving: true,
		};
	};
	const kneel: PlayerState = {
		...base,
		x: home.x,
		y: home.y,
		yaw: yawTo(home, court),
		anim: "kneel",
		phase: loopPhase("kneel", t, m.pid * 0.3),
		moving: false,
	};
	if (!w || t >= w.back) {
		return w
			? eased(kneel, t - w.back, {
					anim: "jog",
					phase: (t / 1000) * 1.5,
					w: 1,
				})
			: kneel;
	}
	if (t < w.there) {
		return eased(jog(home, w.at, w.t0, w.there), t - w.t0, {
			anim: "kneel",
			phase: 0,
			w: 1,
		});
	}
	if (t < w.done) {
		return eased(
			{
				...base,
				x: w.at.x,
				y: w.at.y,
				yaw: yawTo(home, w.at),
				anim: "wipe",
				phase: loopPhase("wipe", t, m.pid * 0.3),
				moving: false,
			},
			t - w.there,
			{ anim: "jog", phase: (t / 1000) * 1.5, w: 1 },
		);
	}
	return eased(jog(w.at, home, w.done, w.back), t - w.done, {
		anim: "wipe",
		phase: loopPhase("wipe", t, m.pid * 0.3),
		w: 1,
	});
};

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
const DANCE_OFF = COURT_H + 6;
// Into the timeout before they run out - the teams in their huddles - one
// after another (ms); their pace (feet a second); the shortest timeout they
// come out for (ms).
const DANCE_AFTER = 2500;
const DANCE_NEXT = 110;
const DANCE_PACE = 14;
const DANCE_LONGEST = 7000;
type Dance = { t0: number; end: number };
const danceCache = new WeakMap<CourtTimeline, Dance[]>();
const dancesOf = (tl: CourtTimeline, share: number): Dance[] => {
	const had = danceCache.get(tl);
	if (had) {
		return had;
	}
	const out: Dance[] = [];
	for (const b of tl.beats) {
		// (When the picture is on the building for it, not in on a huddle.)
		if (
			b.type === "timeout" &&
			b.end - b.actionStart >= DANCE_LONGEST &&
			tl.shots.some(
				(x) => x.kind === "crowd" && x.t0 < b.end && x.t1 > b.actionStart,
			) &&
			unit(Math.round(b.preStart), 4242) < share
		) {
			out.push({ t0: b.actionStart + DANCE_AFTER, end: b.end + 150 });
		}
	}
	danceCache.set(tl, out);
	return out;
};
const danceState = (
	tl: CourtTimeline,
	t: number,
	m: CrewMember,
): PlayerState | undefined => {
	const k = -81 - m.pid;
	const d = dancesOf(tl, m.share ?? 0).findLast((x) => x.t0 <= t);
	const at = m.spot!;
	const door = { x: at.x, y: DANCE_OFF };
	const run = ((DANCE_OFF - at.y) / DANCE_PACE) * 1000;
	const out0 = d && d.t0 + k * DANCE_NEXT;
	const there = out0 !== undefined ? out0 + run : 0;
	const off = d ? d.end + k * DANCE_NEXT * 0.8 : 0;
	if (!d || t < out0! || t >= off + run) {
		return undefined;
	}
	const base = { pid: m.pid, team: m.team, shown: true, z: 0, moving: false };
	const running = (A: Pt, B: Pt, a: number): PlayerState => {
		const u = Math.min(1, Math.max(0, (t - a) / run));
		return {
			...base,
			x: A.x + (B.x - A.x) * u,
			y: A.y + (B.y - A.y) * u,
			yaw: yawTo(A, B),
			anim: "run",
			phase: (t / 1000) * 1.7 + k * 0.13,
			moving: true,
		};
	};
	if (t < there) {
		return running(door, at, out0!);
	}
	if (t >= off) {
		return running(at, door, off);
	}
	// (All as one: the same count, from when the first of them is there.)
	const st: PlayerState = {
		...base,
		x: at.x,
		y: at.y,
		yaw: Math.PI / 2,
		anim: "dance",
		phase: loopPhase("dance", t - (d.t0 + run), 0),
	};
	const k0 = 1 - smooth01((t - there) / 300);
	return k0 > 0
		? { ...st, from: { anim: "run", phase: (t / 1000) * 1.7, w: k0 } }
		: st;
};

// THE SIDELINE REPORTER: sat in her seat next to the home bench through the
// game, the microphone down in her lap, watching the ball. After it (see the
// director's interviewStar) up out of it and across the floor to beside him
// as he comes over, the microphone out to him through it, and back.
// (Walking, feet a second; up out of the chair to in front of it, how far -
// feet - and how long, ms; her head no further round than this, degrees.)
const REPORTER_PACE = 5.5;
const REPORTER_RISE = 1.8;
const REPORTER_UP = 900;
const REPORTER_LOOK = 55;
const REPORTER_SAT: AnimName = "benchLean";
const reporterState = (
	tl: CourtTimeline,
	t: number,
	m: CrewMember,
	ball: Pt,
): PlayerState => {
	const seat = m.spot!;
	const base = { pid: m.pid, team: m.team, shown: true, z: 0, moving: false };
	const sat = loopPhase(REPORTER_SAT, t, 0.37);
	const seated: PlayerState = {
		...base,
		x: seat.x,
		y: seat.y,
		yaw: Math.PI / 2,
		anim: REPORTER_SAT,
		phase: sat,
		look: clamp(
			((yawTo(seat, ball) - Math.PI / 2) * 180) / Math.PI,
			-REPORTER_LOOK,
			REPORTER_LOOK,
		),
	};
	const iv = tl.interview;
	if (!iv) {
		return seated;
	}
	const spot = { x: iv.at.x + 2.4, y: iv.at.y + 0.5 };
	const front = { x: seat.x, y: seat.y + REPORTER_RISE };
	// (Out past the end of the scorer's table before she turns across.)
	const way = [front, { x: seat.x, y: CHECK_IN_Y + CHECK_IN_FRONT }, spot];
	const walk =
		((dist(way[0]!, way[1]!) + dist(way[1]!, way[2]!)) / REPORTER_PACE) * 1000;
	const off = iv.t0 - 600 - walk;
	const home = iv.t1 + walk;
	const step = (t / 1000) * 0.9;
	// Up out of her chair, and back down into it.
	if (t < off || t >= home) {
		const up =
			t < off
				? (t - (off - REPORTER_UP)) / REPORTER_UP
				: 1 - (t - home) / REPORTER_UP;
		if (up <= 0) {
			return seated;
		}
		const w = smooth01(up);
		const back = yawTo(front, seat);
		return {
			...seated,
			y: seat.y + REPORTER_RISE * w,
			yaw: t < off ? Math.PI / 2 : turnToward(Math.PI / 2, back, w),
			look: seated.look! * (1 - w),
			from: { anim: "walk", phase: step, w },
		};
	}
	const walking = (path: Pt[], u: number): PlayerState => {
		const p = alongPath(path, u);
		// (Turning into each stretch of it as she comes to it.)
		const from = alongPath(path, u - 0.02);
		const to = alongPath(path, u + 0.02);
		return {
			...base,
			x: p.x,
			y: p.y,
			yaw: yawTo(from, to),
			anim: "walk",
			phase: step,
			moving: true,
		};
	};
	const there = off + walk;
	if (t < there) {
		return walking(way, (t - off) / walk);
	}
	if (t >= iv.t1) {
		return walking(way.toReversed(), (t - iv.t1) / walk);
	}
	const w = 1 - smooth01((t - there) / 300);
	return {
		...base,
		x: spot.x,
		y: spot.y,
		// (Half to him, half to the camera.)
		yaw: yawTo(spot, { x: iv.at.x - 1, y: iv.at.y + 3 }),
		anim: t < iv.t0 ? "ready" : "micOut",
		phase: loopPhase("micOut", t, 0.2),
		...(w > 0 ? { from: { anim: "walk", phase: 0, w } } : {}),
	};
};

// THE TRAINER: out from the end of his bench at a jog to a man of his down
// hurt, down on a knee beside him, toward the bench, till he is up - and
// back. (Only if he gets there with some of it left: feet a second, ms.)
const TRAINER_PACE = 11;
const TRAINER_OFF = 700;
const TRAINER_LEAST = 900;
const trainerState = (
	tl: CourtTimeline,
	t: number,
	m: CrewMember,
): PlayerState | undefined => {
	const h = tl.hurts?.find(
		(x) => x.team === m.team && t >= x.t0 && t < x.t1 + 6000,
	);
	if (!h) {
		return undefined;
	}
	const from = {
		x: benchX(m.team) + (benchEnd(m.team) === 0 ? -1 : 1) * 9,
		y: -3.4,
	};
	const L = dist(h.at, from) || 1;
	const u = { x: (from.x - h.at.x) / L, y: (from.y - h.at.y) / L };
	const spot = { x: h.at.x + u.x * 1.7, y: h.at.y + u.y * 1.7 };
	const go0 = h.t0 + TRAINER_OFF;
	const there = go0 + (dist(from, spot) / TRAINER_PACE) * 1000;
	if (there > h.t1 - TRAINER_LEAST) {
		return undefined;
	}
	const back = (dist(spot, from) / 5) * 1000;
	if (t < go0 || t >= h.t1 + back) {
		return undefined;
	}
	const base = { pid: m.pid, team: m.team, shown: true, z: 0 };
	const going = (A: Pt, B: Pt, a: number, ms: number, anim: AnimName) => {
		const k = Math.min(1, Math.max(0, (t - a) / ms));
		return {
			...base,
			x: A.x + (B.x - A.x) * k,
			y: A.y + (B.y - A.y) * k,
			yaw: yawTo(A, B),
			anim,
			phase: (t / 1000) * (anim === "run" ? 1.6 : 0.9),
			moving: true,
		};
	};
	if (t < there) {
		return going(from, spot, go0, there - go0, "run");
	}
	if (t >= h.t1) {
		return going(spot, from, h.t1, back, "walk");
	}
	return {
		...base,
		x: spot.x,
		y: spot.y,
		yaw: yawTo(spot, h.at),
		anim: "coachKneel",
		phase: loopPhase("coachKneel", t, 0.4),
		moving: false,
	};
};

const TIES = ["#7a1f2b", "#1f3f7a", "#2b2b2f", "#6b5a2a"];

// ---- the coaches --------------------------------------------------------------

// He paces his box - a few steps to a new spot every few seconds - and
// stands there arms folded, bent over watching, or calling something out.
// His team's big plays get a clap; a call against them, sometimes, arms out
// in disbelief. Over a break he is in the huddle.
const PACE_MS = 6500;
export const COACH_Y = -2.7;
// (A team's head coach, by number.)
export const headCoach = (team: Side): number => -11 - team;
const IDLE: AnimName[] = ["crossed", "crossed", "crouch", "ready", "talk"];
// A tight finish: bent over watching every play, calling out to his five.
const IDLE_TENSE: AnimName[] = ["crouch", "talk", "crouch", "talk", "point"];
// TIME OUT, CALLED BY HIM: his hands up in a T at the official, from a
// moment before the whistle till just after it - then off to the huddle
// out of it (see huddleWalk). The whistle stopping play for each of his
// team's timeouts (when, ms), kept.
const T_BEFORE = 750;
const T_AFTER = 350;
const T_EASE = 220;
const timeoutsCalled = new WeakMap<CourtTimeline, [number, Side][]>();
const timeoutCallAt = (
	tl: CourtTimeline,
	t: number,
	team: Side,
): number | undefined => {
	let calls = timeoutsCalled.get(tl);
	if (!calls) {
		calls = [];
		for (const b of tl.beats) {
			if (b.type !== "timeout") {
				continue;
			}
			const w = recentFx(tl, b.actionStart + 1, ["whistle"], 60);
			if (w?.team !== undefined) {
				calls.push([w.t, w.team]);
			}
		}
		timeoutsCalled.set(tl, calls);
	}
	return calls.find(
		([at, by]) => by === team && t >= at - T_BEFORE && t < at + T_AFTER,
	)?.[0];
};
// WHERE IN IT HE STANDS, the j'th of them (feet along the sideline): the first
// of a few he might that nobody comes to while he is stood there - a man
// throwing it in from in front of him was inside him, he not having moved -,
// or the clearest of them. (Kept.)
const COACH_SPOTS = 6;
const COACH_ROOM = 2;
const COACH_LOOK = 250;
const coachSpots = new WeakMap<CourtTimeline, Map<number, number>>();
const coachStands = (tl: CourtTimeline, team: Side, j: number): number => {
	let kept = coachSpots.get(tl);
	if (!kept) {
		coachSpots.set(tl, (kept = new Map()));
	}
	const key = j * 2 + team;
	const had = kept.get(key);
	if (had !== undefined) {
		return had;
	}
	const at = (k: number) =>
		benchX(team) + (unit(j, team * 97 + 13 + k * 1009) - 0.5) * 11;
	const near: Pt[] = [];
	for (const [, tr] of tl.tracks) {
		for (let t = j * PACE_MS; t < (j + 1) * PACE_MS; t += COACH_LOOK) {
			const p = floorSpotOf(tr, t);
			if (p && Math.abs(p.y - COACH_Y) < COACH_ROOM) {
				near.push(p);
			}
		}
	}
	let x = at(0);
	let least = Infinity;
	for (let k = 0; k < COACH_SPOTS && least > 0; k++) {
		const q = { x: at(k), y: COACH_Y };
		let into = 0;
		for (const p of near) {
			into += Math.max(0, COACH_ROOM - Math.hypot(p.x - q.x, p.y - q.y));
		}
		if (into < least) {
			least = into;
			x = q.x;
		}
	}
	kept.set(key, x);
	return x;
};
// (All that how a head coach goes about it asks of him.)
type Coach = Pick<CrewMember, "pid" | "team">;
const coachState = (
	tl: CourtTimeline,
	t: number,
	m: Coach,
	ball: Pt,
	// (Only pacing his box: the breaks and the game's end aside.)
	paced = false,
	// (Not calling time just now.)
	calling = true,
): PlayerState => {
	const team = m.team;
	const call = calling ? timeoutCallAt(tl, t, team) : undefined;
	if (call !== undefined) {
		// (Out of all of how he was: easing out of one thing into another
		// as it came, that too - and not that left in once he is into it.)
		const { from: inner, ...st } = coachState(tl, t, m, ball, paced, false);
		const t0 = call - T_BEFORE;
		const w = 1 - smooth01((t - t0) / T_EASE);
		return {
			...st,
			anim: "timeoutT",
			phase: Math.min(1, (t - t0) / (T_BEFORE + T_AFTER)),
			moving: false,
			...(w > 0
				? {
						from: {
							anim: st.anim,
							phase: st.phase,
							w,
							...(inner ? { from: inner } : {}),
						},
					}
				: {}),
		};
	}
	const spotOf = (j: number) => ({ x: coachStands(tl, team, j), y: COACH_Y });
	const base = {
		pid: m.pid,
		team,
		shown: true,
		z: 0,
	};
	// The starting lineups: off at the end of his line, clapping his own
	// five out.
	if (tl.intro && t >= tl.intro.t0 && t < tl.intro.t1) {
		const at = coachSpot(team);
		const ours = callAt(tl.intro, t)?.team === team;
		return {
			...base,
			x: at.x,
			y: at.y,
			yaw: FACING_US,
			anim: ours ? "clap" : "crossed",
			phase: loopPhase(ours ? "clap" : "crossed", t, team * 0.5),
			moving: false,
		};
	}
	// The game over: across in front of the table to the other coach, and
	// off to his own end of the floor (see coachAfter). (Not where a walk
	// back from the huddle is headed, though: that is his box. The horn
	// before he got there, that had him going to where the game over had
	// him, which was from where the walk back had him... - the page out of
	// stack every frame from then on. The game over takes him from wherever
	// the walk has got him.)
	const last = tl.beats.at(-1);
	if (
		!paced &&
		!tl.line &&
		last?.type === "gameOver" &&
		t >= last.actionStart + COACH_OFF
	) {
		return coachAfter(tl, t, m, ball, last.actionStart + COACH_OFF);
	}
	// A break: in the huddle with his five (see huddleWalk).
	if (!paced) {
		// (Not one called before a highlight cut to since: he is in his box
		// as it opens - see ringState.)
		const h = (tl.huddles ?? []).find(
			(x) =>
				x.team === team &&
				t >= x.called &&
				t < x.t1 + HUDDLE_BACK_MOST &&
				!(tl.clips ?? []).some((c) => c > x.called && c <= t),
		);
		const st = h && huddleWalk(tl, t, m, ball, h);
		if (st) {
			return st;
		}
	}
	if (!paced) {
		const on = errandsOf(tl, m, ball).find(
			(x) => t >= x.off && t < x.home + COACH_EASE,
		);
		if (on) {
			return t < on.home
				? errandState(on, t, base)
				: easedOut(
						coachState(tl, t, m, ball, true),
						errandState(on, on.home - 1, base),
						t - on.home,
					);
		}
	}
	const j = Math.floor(t / PACE_MS);
	const from = spotOf(j - 1);
	const to = spotOf(j);
	const walkMs = (Math.abs(to.x - from.x) / 3.6) * 1000;
	const since = t - j * PACE_MS;
	// (Facing the play, a moment behind it - see ballBearing.)
	const facing = (p: Pt) => ballBearing(tl, t, p)?.yaw ?? yawTo(p, ball);
	// Stood at his spot at tt: arms folded, bent over watching, calling out
	// - clapping a big play of his team's, or arms out at a call against
	// it.
	const standing = (tt: number): { anim: AnimName; phase: number } => {
		const roar = recentFx(tl, tt, ["roar"], 1600);
		if (roar?.team === team) {
			return { anim: "clap", phase: loopPhase("clap", tt - roar.t, 0) };
		}
		const w = recentFx(tl, tt, ["whistle"], 1600);
		if (
			w?.call &&
			w.call !== "stop" &&
			w.team !== undefined &&
			w.team !== team &&
			unit(Math.round(w.t), team) < 0.45
		) {
			return { anim: "protest", phase: (tt - w.t) / 1600 };
		}
		const idle = tensionAt(tl, tt) >= 1 ? IDLE_TENSE : IDLE;
		const anim =
			idle[
				Math.floor(unit(Math.floor(tt / PACE_MS), team * 31 + 7) * idle.length)
			]!;
		return { anim, phase: loopPhase(anim, tt, team * 0.5) };
	};
	if (since < walkMs) {
		// Pacing along the sideline: turned from the play to the way he
		// walks, and back to it as he gets there, over a moment either end -
		// his head on the play all the while - and out of how he stood.
		const p = lerp(from, to, since / walkMs);
		const toPlay = facing(p);
		const yaw = turnToward(
			toPlay,
			to.x > from.x ? 0 : Math.PI,
			smooth01(Math.min(since, walkMs - since) / COACH_TURN),
		);
		let rel = toPlay - yaw;
		rel -= Math.round(rel / (Math.PI * 2)) * Math.PI * 2;
		const look = clamp((rel * 180) / Math.PI, -LOOK_MOST, LOOK_MOST);
		// (Out of all of how he was as he set off - still easing out of
		// something himself, that too.)
		const prev = coachState(tl, j * PACE_MS - 1, m, ball, paced, calling);
		const was: Blend = {
			anim: prev.anim,
			phase: prev.phase,
			w: 1,
			...(prev.from ? { from: prev.from } : {}),
		};
		const fw = 1 - smooth01(since / COACH_EASE);
		return {
			...base,
			x: p.x,
			y: p.y,
			yaw,
			anim: "walk",
			phase: (t / 1000) * COACH_STRIDE,
			moving: true,
			...(Math.abs(look) > 0.5 ? { look } : {}),
			...(fw > 0 ? { from: { ...was, w: fw } } : {}),
		};
	}
	const { anim, phase } = standing(t);
	// Going from one to the next of those over a moment too, not in a frame
	// (as it was when it changed, so much of it still showing) - and
	// stopping, out of his walk.
	let changed: Blend | undefined;
	const back = Math.max(
		j * PACE_MS + walkMs,
		t - COACH_EASE,
		clipFrom(tl.clips, t),
	);
	if (standing(back).anim !== anim) {
		let lo = back;
		let hi = t;
		for (let k = 0; k < 7; k++) {
			const mid = (lo + hi) / 2;
			if (standing(mid).anim === anim) {
				hi = mid;
			} else {
				lo = mid;
			}
		}
		changed = { ...standing(lo), w: 1 - smooth01((t - hi) / COACH_EASE) };
	}
	// (A walk too short to have got all the way into: as far as it had,
	// from how he stood before it.)
	const fw = 1 - smooth01((since - walkMs) / COACH_EASE);
	const into = 1 - smooth01(walkMs / COACH_EASE);
	const walked: Blend | undefined =
		fw > 0 && walkMs > 0
			? {
					// (The stride he stopped in, not walking on through it: his
					// legs come in from where they were.)
					anim: "walk",
					phase: ((j * PACE_MS + walkMs) / 1000) * COACH_STRIDE,
					w: fw,
					...(into > 0
						? { from: { ...standing(j * PACE_MS - 1), w: into } }
						: {}),
				}
			: undefined;
	const eased = walked ? over(changed, walked) : changed;
	return {
		...base,
		x: to.x,
		y: to.y,
		yaw: facing(to),
		anim,
		phase,
		moving: false,
		...(eased && eased.w > 0 ? { from: eased } : {}),
	};
};
// UP TO THE LINE FOR IT (see reviews.ts): asking for one to be looked at
// again, a finger round in the air at the officials - then, his arms folded,
// till they have it -, or over to hear what one of his was called for.
type Errand = {
	// Off, there, on his way back, and back.
	off: number;
	there: number;
	done: number;
	home: number;
	at: Pt;
	face: Pt;
	// What he is at there, from when on.
	doing: [number, AnimName][];
	// How he was as he set off, and how he is once back.
	was: PlayerState;
	is: PlayerState;
};
// `st`, so long (ms) after it took over from how he was at the end of `was`:
// out of all of that - still easing out of something himself, that too.
const easedOut = (
	st: PlayerState,
	was: PlayerState,
	since: number,
): PlayerState => {
	const w = 1 - smooth01(since / COACH_EASE);
	if (w <= 0) {
		return st;
	}
	const before: Blend = {
		anim: was.anim,
		phase: was.phase,
		w,
		...(was.from ? { from: was.from } : {}),
	};
	return { ...st, from: st.from ? over(st.from, before) : before };
};
const ERRAND_PACE = 5;
const ERRAND_LEAD = 300;
const ASKS_FROM = -1.3;
const WORD_COACH = { x: 1.5, y: -3.3 } as const;
const WORD_NEAR = 16;
const errands = new WeakMap<CourtTimeline, [Errand[]?, Errand[]?]>();
const errandsOf = (tl: CourtTimeline, m: Coach, ball: Pt): Errand[] => {
	const quiet = asidesOf(tl);
	if (!tl.reviews && !tl.words && quiet.length === 0) {
		return NO_ERRANDS;
	}
	let kept = errands.get(tl);
	if (!kept) {
		kept = [];
		errands.set(tl, kept);
	}
	const had = kept[m.team];
	if (had) {
		return had;
	}
	const out: Errand[] = [];
	const add = (
		at: Pt,
		face: Pt,
		by: number | undefined,
		off0: number,
		done: number,
		doing: (there: number) => [number, AnimName][],
	) => {
		const walk = (P: Pt) => (dist(P, at) / ERRAND_PACE) * 1000;
		let off = off0;
		if (by !== undefined) {
			off = by - walk(coachState(tl, by - 3000, m, ball, true)) - ERRAND_LEAD;
		}
		const was = coachState(tl, off, m, ball, true);
		const there = off + walk(was);
		// (To where he would be pacing it by the time he is back.)
		let home = done + 2500;
		let to: PlayerState = was;
		for (let k = 0; k < 4; k++) {
			to = coachState(tl, home, m, ball, true);
			home = done + walk(to) + 1;
		}
		if ((out.at(-1)?.home ?? -Infinity) > off) {
			return;
		}
		out.push({
			off,
			there,
			done,
			home,
			at,
			face,
			doing: doing(there),
			was,
			is: to,
		});
	};
	const toMiddle = benchEnd(m.team) === 0 ? 1 : -1;
	const asks = (tl.reviews ?? []).map((r) => ({ t: r.call, r, w: undefined }));
	const words = (tl.words ?? []).map((w) => ({ t: w.call, r: undefined, w }));
	const by = quiet.map((q) => ({ t: q.t0, r: undefined, w: undefined, q }));
	for (const { r, w, q } of [
		...asks.map((x) => ({ ...x, q: undefined })),
		...words.map((x) => ({ ...x, q: undefined })),
		...by,
	].sort((a, b) => a.t - b.t)) {
		if (q?.team === m.team) {
			const x = q.at.x - toMiddle * ASIDE_COACH.x;
			add(
				{ x, y: q.at.y + ASIDE_COACH.y },
				{ x: q.at.x + toMiddle * 2, y: q.at.y + 5 },
				undefined,
				q.t0,
				q.t1,
				(there) => [
					[there, "talk"],
					[there + (q.t1 - there) * 0.55, "crossed"],
				],
			);
			continue;
		}
		if (r?.by === m.team && r.kind === "challenge") {
			const was = coachState(tl, r.call + 350, m, ball, true);
			add(
				{ x: was.x + toMiddle * 2.5, y: ASKS_FROM },
				{ x: COURT_W / 2, y: 12 },
				undefined,
				r.call + 350,
				r.over + 700,
				(there) => [
					[there, "signalReview"],
					[asksUntil(r) + 150, "crossed"],
					[r.told + 250, "clap"],
				],
			);
		} else if (
			w?.team === m.team &&
			Math.abs(benchX(m.team) - w.at.x) < WORD_NEAR
		) {
			const end = Math.sign(w.at.x - COURT_W / 2) || 1;
			add(
				{ x: w.at.x + end * WORD_COACH.x, y: w.at.y + WORD_COACH.y },
				{ x: w.at.x - end * 0.3, y: w.at.y + 0.4 },
				w.t0,
				0,
				w.t1 + 300,
				(there) => [
					[there, "plead"],
					[w.t0 + WORD_HIS - 300, "hips"],
				],
			);
		}
	}
	kept[m.team] = out;
	return out;
};
const NO_ERRANDS: Errand[] = [];
// Where the coach who wants it looked at again is, for the camera on him.
export const asksAt = (tl: CourtTimeline, team: Side, t: number): Pt => {
	const st = coachState(tl, t, { pid: -11 - team, team }, ballSpot(tl, t));
	return { x: st.x, y: st.y };
};
const errandState = (
	e: Errand,
	t: number,
	base: Pick<PlayerState, "pid" | "team" | "shown" | "z">,
): PlayerState => {
	const faces = yawTo(e.at, e.face);
	// (Turned the way he goes as he sets off, and to what he is there for - or
	// back to the play - as he gets there.)
	const going = (
		A: Pt,
		B: Pt,
		yaw0: number,
		yaw1: number,
		a: number,
		b: number,
	): PlayerState => {
		const turn = Math.min(COACH_TURN, (b - a) / 2);
		return {
			...base,
			...lerp(A, B, clamp((t - a) / Math.max(1, b - a), 0, 1)),
			yaw: turnToward(
				turnToward(yaw0, yawTo(A, B), smooth01((t - a) / turn)),
				yaw1,
				smooth01((t - (b - turn)) / turn),
			),
			anim: "walk",
			phase: (t / 1000) * COACH_STRIDE,
			moving: true,
		};
	};
	if (t < e.there) {
		return easedOut(
			going(e.was, e.at, e.was.yaw, faces, e.off, e.there),
			e.was,
			t - e.off,
		);
	}
	if (t >= e.done) {
		return easedOut(
			going(e.at, e.is, faces, e.is.yaw, e.done, e.home),
			errandState(e, e.done - 1, base),
			t - e.done,
		);
	}
	const [from, anim] = e.doing.findLast(([on]) => t >= on) ?? e.doing[0]!;
	return easedOut(
		{
			...base,
			...e.at,
			yaw: faces,
			anim,
			phase: loopPhase(anim, t - from, 0),
			moving: false,
		},
		errandState(e, from - 1, base),
		t - from,
	);
};
// A break: over to his five sat on their chairs - round the end of the
// row, not through it nor the men stood behind it - and down on a knee in
// front of them, facing them, talking it through; up as they get up, and
// back round to his box, to where he would be pacing it by then.
const HUDDLE_PACE = 5.5;
const KNEEL_EASE = 400;
const TURN_AHEAD = 1.5;
const HUDDLE_BACK_MOST = 9000;
// (A walk's stride, feet - his feet on the floor as he goes.)
const WALK_STRIDE = 4.2;
const pathLength = (ps: Pt[]) =>
	ps
		.slice(1)
		.reduce((a, p, i) => a + Math.hypot(p.x - ps[i]!.x, p.y - ps[i]!.y), 0);
const pathAt = (ps: Pt[], d: number): { p: Pt; yaw: number } => {
	let left = d;
	for (let i = 1; i < ps.length; i++) {
		const a = ps[i - 1]!;
		const b = ps[i]!;
		const l = Math.hypot(b.x - a.x, b.y - a.y);
		if (left <= l || i === ps.length - 1) {
			const u = l > 0 ? Math.min(1, left / l) : 1;
			return { p: lerp(a, b, u), yaw: Math.atan2(b.y - a.y, b.x - a.x) };
		}
		left -= l;
	}
	return { p: ps.at(-1)!, yaw: 0 };
};
const huddleWalk = (
	tl: CourtTimeline,
	t: number,
	m: Coach,
	ball: Pt,
	h: Huddle,
): PlayerState | undefined => {
	const team = m.team;
	const K = huddleCoach(team);
	const set = h.called + 300;
	if (t < set) {
		return undefined;
	}
	const was = coachState(tl, set, m, ball, true);
	const s = was.x >= K.x ? 1 : -1;
	const round = [
		{ x: K.x + s * 9.6, y: 1 },
		{ x: K.x + s * 9.6, y: 4.8 },
		{ x: K.x + s * 2.5, y: 6 },
	];
	const to = [{ x: was.x, y: was.y }, ...round, K];
	const there = set + (pathLength(to) / HUDDLE_PACE) * 1000;
	const up = Math.max(h.t1 - 700, there);
	const off = up + KNEEL_EASE;
	// (Back to where his pacing has him as he gets there.)
	let home: Pt = coachState(tl, off, m, ball, true);
	let back: Pt[] = [K, ...[...round].reverse(), home];
	let done = off;
	for (let n = 0; n < 3; n++) {
		done = off + (pathLength(back) / HUDDLE_PACE) * 1000;
		home = coachState(tl, done, m, ball, true);
		back = [K, ...[...round].reverse(), home];
	}
	// (His board with him, there and back.)
	const base = { pid: m.pid, team, shown: true, z: 0, board: true };
	// Facing the way he goes - a step and a half on along it, so he comes
	// round each corner of it, not spun round there in a frame.
	const heading = (ps: Pt[], d: number): number => {
		const a = pathAt(ps, d).p;
		const b = pathAt(ps, d + TURN_AHEAD).p;
		return Math.hypot(b.x - a.x, b.y - a.y) > 0.05
			? Math.atan2(b.y - a.y, b.x - a.x)
			: pathAt(ps, d).yaw;
	};
	const stride = (ps: Pt[], from: number) =>
		(Math.min(pathLength(ps), ((t - from) / 1000) * HUDDLE_PACE) /
			WALK_STRIDE) %
		1;
	const walking = (
		ps: Pt[],
		from: number,
		yaw0: number,
		blend?: Blend,
	): PlayerState => {
		const d = ((t - from) / 1000) * HUDDLE_PACE;
		const { p } = pathAt(ps, d);
		return {
			...base,
			x: p.x,
			y: p.y,
			yaw: turnToward(yaw0, heading(ps, d), smooth01((t - from) / KNEEL_EASE)),
			anim: "walk",
			phase: stride(ps, from),
			moving: true,
			...(blend && blend.w > 0 ? { from: blend } : {}),
		};
	};
	const kneelPhase = loopPhase("coachBoard", t, team * 0.5);
	const toK = heading(to, pathLength(to) - TURN_AHEAD);
	if (t < there) {
		// (Out of all of how he was: still easing out of something as he
		// set off, that too.)
		return walking(to, set, was.yaw, {
			anim: was.anim,
			phase: was.phase,
			w: 1 - smooth01((t - set) / COACH_EASE),
			...(was.from ? { from: was.from } : {}),
		});
	}
	if (t < off) {
		// Round to face his five, and down on his knee - then up as they get
		// up, and round to the way back.
		const kneeling = t < up;
		const yaw = kneeling
			? turnToward(toK, -Math.PI / 2, smooth01((t - there) / KNEEL_EASE))
			: turnToward(
					-Math.PI / 2,
					heading(back, 0),
					smooth01((t - up) / KNEEL_EASE),
				);
		const w = kneeling
			? 1 - smooth01((t - there) / KNEEL_EASE)
			: 1 - smooth01((t - up) / KNEEL_EASE);
		return {
			...base,
			x: K.x,
			y: K.y,
			yaw,
			anim: kneeling ? "coachBoard" : "ready",
			phase: kneeling ? kneelPhase : 0,
			moving: false,
			...(w > 0
				? {
						from: kneeling
							? { anim: "walk", phase: stride(to, set), w }
							: { anim: "coachBoard", phase: kneelPhase, w },
					}
				: {}),
		};
	}
	if (t < done) {
		return walking(back, off, heading(back, 0), {
			anim: "ready",
			phase: 0,
			w: 1 - smooth01((t - off) / COACH_EASE),
		});
	}
	// Back pacing his box: out of his walk, and round to the play, over a
	// moment.
	const w = 1 - smooth01((t - done) / COACH_EASE);
	if (w <= 0) {
		return undefined;
	}
	const paced = coachState(tl, t, m, ball, true);
	return {
		...paced,
		yaw: turnToward(
			heading(back, pathLength(back) - TURN_AHEAD),
			paced.yaw,
			1 - w,
		),
		from: { anim: "walk", phase: stride(back, off), w },
	};
};

// The game over, a moment after the horn, the two head coaches go to each
// other in front of the table, at center court - a hand and a hug (see
// dapHug), right shoulder to right shoulder - and off to his own end of
// the floor, where his team goes off.
const COACH_OFF = 1500;
const COACH_MEET: Pt = { x: COURT_W / 2, y: 1.2 };
const COACH_PACE = 4.2;
// Where each of the two comes from, where he stands for it and when he is
// there, when they are both and it is over.
const coachMeet = (tl: CourtTimeline, m: Coach, ball: Pt, t0: number) => {
	const team = m.team;
	const u = benchEnd(team) === 0 ? 1 : -1;
	const where = (side: Side) => {
		const st = coachState(tl, t0 - 1, { ...m, team: side }, ball);
		return { x: st.x, y: st.y };
	};
	const P = where(team);
	const Q = where(other(team));
	// (Each over to his right of the other - see HUG_SIDE.)
	const spotFor = (k: 1 | -1): Pt => ({
		x: COACH_MEET.x - (k * HUG_APART) / 2,
		y: COACH_MEET.y - (k * HUG_SIDE) / 2,
	});
	const at = spotFor(u);
	const there = t0 + coachWalk(P, at);
	const met =
		t0 + Math.max(coachWalk(P, at), coachWalk(Q, spotFor(-u as 1 | -1))) + 60;
	return { P, at, there, met, done: met + HUG_MS };
};
const coachWalk = (A: Pt, B: Pt) =>
	(Math.hypot(B.x - A.x, B.y - A.y) / COACH_PACE) * 1000;
// When and where the two of them do (for the picture to go in close on it:
// see afterHorn.ts) - not after a college game, the two of them at the back
// of its line.
export const coachesMeet = (
	tl: CourtTimeline,
): { met: number; done: number; at: Pt; apart: Pt } | undefined => {
	const last = tl.beats.at(-1);
	if (tl.line || last?.type !== "gameOver") {
		return undefined;
	}
	const t0 = last.actionStart + COACH_OFF;
	const { met, done } = coachMeet(
		tl,
		{ pid: 0, team: 0 },
		ballSpot(tl, t0),
		t0,
	);
	return {
		met,
		done,
		at: COACH_MEET,
		apart: { x: HUG_APART, y: HUG_SIDE },
	};
};
const coachAfter = (
	tl: CourtTimeline,
	t: number,
	m: Coach,
	ball: Pt,
	t0: number,
): PlayerState => {
	const team = m.team;
	const { P, at, there, met, done } = coachMeet(tl, m, ball, t0);
	const off = {
		x: benchX(team) < COURT_W / 2 ? 4 : COURT_W - 4,
		y: COACH_Y - 1.4,
	};
	const gone = done + coachWalk(at, off);
	const base = { pid: m.pid, team, shown: true, z: 0 };
	const facing = benchEnd(team) === 0 ? 0 : Math.PI;
	// (Turned the way he goes as he sets off, and to what he is there for as he
	// gets there: about, over twice as long as a quarter of the way round.)
	const walking = (
		A: Pt,
		B: Pt,
		a: number,
		b: number,
		yaw0: number,
		yaw1: number,
	): PlayerState => {
		const p = lerp(A, B, Math.min(1, (t - a) / Math.max(1, b - a)));
		const way = yawTo(A, B);
		const over = (from: number, to: number) => {
			const x = Math.abs(Math.atan2(Math.sin(to - from), Math.cos(to - from)));
			return Math.min(
				COACH_TURN * Math.max(1, x / (Math.PI / 2)),
				Math.max(1, (b - a) / 2),
			);
		};
		const last = over(way, yaw1);
		return {
			...base,
			x: p.x,
			y: p.y,
			yaw: turnToward(
				turnToward(yaw0, way, smooth01((t - a) / over(yaw0, way))),
				yaw1,
				smooth01((t - (b - last)) / last),
			),
			anim: "walk",
			phase: (t / 1000) * COACH_STRIDE,
			moving: true,
		};
	};
	// (Out of how he stood, or what he did before, over a moment.)
	const eased = (st: PlayerState, since: number, was: Blend): PlayerState => {
		const w = 1 - smooth01(since / COACH_EASE);
		return w > 0 ? { ...st, from: { ...was, w } } : st;
	};
	if (t < there) {
		const was = coachState(tl, t0 - 1, m, ball);
		return eased(walking(P, at, t0, there, was.yaw, facing), t - t0, {
			anim: was.anim,
			phase: was.phase,
			w: 1,
		});
	}
	// (Out of the stride he stopped in at `end`.)
	const outOfWalk = (end: number): Blend => ({
		anim: "walk",
		phase: (end / 1000) * COACH_STRIDE,
		w: 1,
	});
	if (t < met) {
		return eased(
			{
				...base,
				x: at.x,
				y: at.y,
				yaw: facing,
				anim: "ready",
				phase: 0,
				moving: false,
			},
			t - there,
			outOfWalk(there),
		);
	}
	if (t < done) {
		return eased(
			{
				...base,
				x: at.x,
				y: at.y,
				yaw: facing,
				anim: "dapHug",
				phase: (t - met) / HUG_MS,
				moving: false,
			},
			t - met,
			{ anim: "ready", phase: 0, w: 1 },
		);
	}
	if (t < gone) {
		return eased(walking(at, off, done, gone, facing, FACING_US), t - done, {
			anim: "dapHug",
			phase: 1,
			w: 1,
		});
	}
	return eased(
		{
			...base,
			x: off.x,
			y: off.y,
			yaw: FACING_US,
			anim: "crossed",
			phase: loopPhase("crossed", t, team * 0.5),
			moving: false,
		},
		t - gone,
		outOfWalk(gone),
	);
};

// (A coach turning to and from the way he walks, and easing in and out of
// his walk - ms.)
const COACH_TURN = 300;
const COACH_EASE = 250;
// (And his stride: so many a second.)
const COACH_STRIDE = 0.85;

// ---- the scorer's table ---------------------------------------------------------

// Sitting at the table, turned toward the play.
const tableState = (m: CrewMember, ball: Pt, t: number): PlayerState => {
	const at = m.spot!;
	const toBall = yawTo(at, ball);
	return {
		pid: m.pid,
		team: m.team,
		shown: true,
		x: at.x,
		y: at.y,
		z: 0,
		yaw: Math.PI / 2 + clamp(toBall - Math.PI / 2, -0.7, 0.7),
		anim: "sit",
		phase: loopPhase("sit", t, m.pid * 0.29),
		moving: false,
	};
};

// ---- the photographers ------------------------------------------------------

// Down on a knee, the camera up when the play is at his end - brought up
// as it comes (over PHOTO_BAND feet of the ball's way to him either side of
// PHOTO_AT), and down as it goes, not snapped up and down in a frame.
const PHOTO_AT = 38;
const PHOTO_BAND = 8;
// A MAN COMING AT THEM off the floor after a ball (see hustle.ts): those this
// near where he comes down (feet) back off him, an arm up - and then every
// one of them near enough has his camera on him, till he is up.
const SHY_OF = 6.5;
const SHOOTS_HIM = 24;
const SHY_FROM = 500;
const SHY_FOR = 700;
const SHY_MS = 220;
const ONTO_MS = 450;
const comesAt = (tl: CourtTimeline, t: number, at: Pt) => {
	const c = tl.chases?.find(
		(x) => t > x.there - SHY_FROM && t < x.t1 + ONTO_MS,
	);
	const off = c && Math.hypot(c.at.x - at.x, c.at.y - at.y);
	if (off === undefined || off > SHOOTS_HIM) {
		return undefined;
	}
	const until = c!.there + SHY_FOR;
	return {
		at: c!.at,
		shy:
			off < SHY_OF
				? Math.min(
						smooth01((t - c!.there + SHY_FROM) / SHY_MS),
						1 - smooth01((t - until) / ONTO_MS),
					)
				: 0,
		// (How far round to him.)
		onto: Math.min(
			smooth01((t - until) / ONTO_MS),
			1 - smooth01((t - c!.t1) / ONTO_MS),
		),
	};
};
const photoState = (
	tl: CourtTimeline,
	t: number,
	m: CrewMember,
	ball: Pt,
): PlayerState => {
	const at = m.spot!;
	const goal = { x: m.team === 0 ? 12 : COURT_W - 12, y: COURT_H / 2 };
	const depth = m.team === 0 ? ball.x : COURT_W - ball.x;
	// (Down through a look round the building, nothing on - not the opening
	// tip's: the ball is in play before that one is over.)
	const look = arenaShotAt(tl, t);
	const him = comesAt(tl, t, at);
	const up =
		(look && look.kind !== "tip"
			? 0
			: smooth01((PHOTO_AT + PHOTO_BAND / 2 - depth) / PHOTO_BAND)) *
		(him ? 1 - him.shy : 1);
	const anim: AnimName =
		up > 0 ? "kneelShoot" : him?.shy ? "kneelShy" : "kneelLap";
	const under: AnimName = him?.shy ? "kneelShy" : "kneelLap";
	const yaw = yawTo(at, goal);
	const round = him ? yawTo(at, him.at) - yaw : 0;
	return {
		pid: m.pid,
		team: m.team,
		shown: true,
		x: at.x,
		y: at.y,
		z: 0,
		yaw:
			yaw + (him ? him.onto * Math.atan2(Math.sin(round), Math.cos(round)) : 0),
		anim,
		phase: loopPhase(anim, t, m.pid * 0.31),
		moving: false,
		...(up > 0 && up < 1
			? {
					from: {
						anim: under,
						phase: loopPhase(under, t, m.pid * 0.31),
						w: 1 - up,
					},
				}
			: up === 0 && him && him.shy > 0 && him.shy < 1
				? {
						from: {
							anim: "kneelLap" as const,
							phase: loopPhase("kneelLap", t, m.pid * 0.31),
							w: 1 - him.shy,
						},
					}
				: {}),
	};
};

// The two on the air before the game, and their camera on them: each turned
// to it and a little to the other, taking turns at it (see broadcasters.ts) -
// whoever is talking to the lens, the other one's eyes on him.
const TO_EACH_OTHER = 0.24;
const NECK = 50;
const mediaState = (m: CrewMember, t: number): PlayerState => {
	const spots = onAirSpots();
	const at = m.spot!;
	const state = {
		pid: m.pid,
		team: m.team,
		shown: true,
		x: at.x,
		y: at.y,
		z: 0,
		moving: false,
	};
	if (m.pid === THEIR_CAMERA_PID) {
		return {
			...state,
			yaw: yawTo(at, spots.mid),
			anim: "shootStand",
			phase: loopPhase("shootStand", t, m.pid * 0.37),
		};
	}
	const who = m.pid === HOST_PID ? 0 : 1;
	const them = who === 0 ? spots.analyst : spots.host;
	const lens = yawTo(at, spots.lens);
	const round = (to: number) => Math.atan2(Math.sin(to), Math.cos(to));
	const over = round(yawTo(at, them) - lens);
	const { anim, was, w } = micsAt(who, t);
	const deg = (rad: number) =>
		Math.max(-NECK, Math.min(NECK, (rad * 180) / Math.PI));
	const turned = Math.sign(over) * TO_EACH_OTHER;
	const eyes = [deg(-turned), deg(over - turned)] as const;
	const mine = anim === "mic" ? 0 : 1;
	return {
		...state,
		yaw: lens + turned,
		look: eyes[mine] * (1 - w) + eyes[1 - mine]! * w,
		anim,
		phase: loopPhase(anim, t, m.pid * 0.37),
		...(w > 0
			? { from: { anim: was, phase: loopPhase(was, t, m.pid * 0.37), w } }
			: {}),
	};
};

// A camera going off at his end after a big play there: a few frames each,
// at moments of their own.
const flashOf = (
	tl: CourtTimeline,
	t: number,
	st: PlayerState,
): Pt3 | undefined => {
	// (The camera up to his eye.)
	if (st.anim !== "kneelShoot" || (st.from?.w ?? 0) > 0.5) {
		return undefined;
	}
	const fx = recentFx(tl, t, ["dunk", "roar", "block"], 1600);
	if (!fx) {
		return undefined;
	}
	// A dunk names its rim; a roar's team attacks the rim at its end, a
	// block's defends it (the end each attacks as the baskets are now).
	const end =
		fx.kind === "dunk"
			? fx.rim
			: fx.kind === "block"
				? fx.team === undefined
					? undefined
					: attacks(other(fx.team))
				: fx.team === undefined
					? undefined
					: attacks(fx.team);
	if (end !== st.team) {
		return undefined;
	}
	for (let k = 0; k < 3; k++) {
		const fire = 80 + unit(Math.round(fx.t) + k * 7, -st.pid) * 1300;
		const age = t - fx.t - fire;
		if (age >= 0 && age < 90) {
			return {
				x: st.x + Math.cos(st.yaw) * 0.9,
				y: st.y + Math.sin(st.yaw) * 0.9,
				z: 3.1,
			};
		}
	}
	return undefined;
};

// The build each of them is drawn with (in trousers made as cloth, a hand
// on his knee on them - see poses.ts Body.over).
// ---- a college bench's assistant coaches ---------------------------------------

// Their numbers (below the rest of the crew's), and each one's chair: the
// first nearest the table (see benchChairs.ts chairRange).
const assistantPid = (team: Side, j: number): number =>
	-101 - team * ASSISTANTS - j;
const assistantChair = (team: Side, j: number): number =>
	benchEnd(team) === 0 ? BENCH_SEATS - 1 - j : j;
const assistantOf = (m: CrewMember): number =>
	-101 - m.pid - m.team * ASSISTANTS;
// Whose side one of them is on, heart and soul - a head coach, his
// assistants, the trainer (nobody else working a game: none).
export const sideWith = (pid: number): Side | undefined =>
	pid === -11 || pid === -97 || (pid <= -101 && pid > -101 - ASSISTANTS)
		? 0
		: pid === -12 ||
			  pid === -98 ||
			  (pid <= -101 - ASSISTANTS && pid > -101 - 2 * ASSISTANTS)
			? 1
			: undefined;
// Sat in his chair, his own way, as the men along the bench from him are
// (see benchLife.ts) - talking to the next of them along.
const assistantState = (
	tl: CourtTimeline,
	t: number,
	m: CrewMember,
	crew: CrewMember[],
	// (Off to the back of the handshake line then: see gettingUp.)
	off = Infinity,
): PlayerState => {
	const chair = assistantChair(m.team, assistantOf(m));
	const at = seatSpot(m.team, chair);
	const sat: BenchSeat = (k) => {
		for (const q of crew) {
			if (
				q.role === "assistant" &&
				q.team === m.team &&
				assistantChair(q.team, assistantOf(q)) === k
			) {
				return q.pid;
			}
		}
		return undefined;
	};
	const life = benchLife(tl, m.pid, m.team, chair, t, t, sat);
	const pose = { ...life, ...gettingUp(life, off - t) };
	return {
		pid: m.pid,
		team: m.team,
		shown: true,
		z: 0,
		...atChair(at, pose),
		yaw: Math.PI / 2,
		anim: pose.anim,
		phase: pose.phase,
		moving: false,
		...(pose.lookW > 0 ? { look: pose.look * pose.lookW } : {}),
		...(pose.from ? { from: pose.from } : {}),
		...(pose.mirror ? { mirror: true } : {}),
	};
};
// The coaches at the back of each team's handshake line: the head coach,
// then his assistants - from where each is as he sets off for it, back
// after to in front of the chairs at the table end of his bench.
const staffLines = new WeakMap<HandshakeLine, Map<number, LineMan>>();
const lineStaff = (
	tl: CourtTimeline,
	line: HandshakeLine,
	crew: CrewMember[],
	ball: Pt,
): Map<number, LineMan> => {
	let out = staffLines.get(line);
	if (out) {
		return out;
	}
	out = new Map();
	for (const m of crew) {
		const j =
			m.role === "coach" ? 0 : m.role === "assistant" ? 1 + assistantOf(m) : -1;
		if (j < 0) {
			continue;
		}
		const set = line.t0 + 300 + j * 350;
		const from =
			m.role === "coach"
				? coachState(tl, set, m, ball)
				: standSpot(seatSpot(m.team, assistantChair(m.team, j - 1)));
		out.set(m.pid, {
			pid: m.pid,
			team: m.team,
			k: line.n[m.team] - STAFF_IN_LINE + j,
			from: { x: from.x, y: from.y },
			set,
		});
	}
	staffLines.set(line, out);
	return out;
};

export const crewBody = (m: CrewMember): Body => {
	const b = bodyOf(m.hgt, m.weight);
	return m.dress.outfit?.cloth && STAFF_ON
		? { ...b, over: b.H * STAFF_OVER }
		: b;
};

// Everyone working the game, at t: where they are and what they are doing,
// and any camera flashing.
export const crewAt = (
	tl: CourtTimeline,
	t: number,
	crew: CrewMember[],
): {
	states: PlayerState[];
	flashes: Pt3[];
	// How far the ball is from where the play has it: in an official's hands,
	// where his own hands have it (see officials.ts).
	ballOff?: Pt3;
} => {
	const ball = ballSpot(tl, t);
	const states: PlayerState[] = [];
	const refs = crew.filter((m) => m.role === "ref");
	const held: RefsBall = {};
	if (refs.length > 0) {
		states.push(...refStates(tl, t, refs, held));
	}
	const flashes: Pt3[] = [];
	// (The handshake line after a college game: the coaches at the back of
	// it - see handshake.ts.)
	const line = tl.line && t >= tl.line.t0 ? tl.line : undefined;
	const staff = line ? lineStaff(tl, line, crew, ball) : undefined;
	for (const m of crew) {
		const lm = staff?.get(m.pid);
		const lined = lm
			? lineState(line!, lm, t, (at) =>
					m.role === "coach"
						? coachState(tl, at, m, ball)
						: { anim: "easy", phase: 0 },
				)
			: undefined;
		if (lined) {
			if (lined.shown) {
				states.push(lined);
			}
		} else if (m.role === "coach") {
			states.push(coachState(tl, t, m, ball));
		} else if (m.role === "assistant") {
			states.push(assistantState(tl, t, m, crew, lm?.set));
		} else if (m.role === "table") {
			states.push(tableState(m, ball, t));
		} else if (m.role === "media") {
			if (tl.warmup) {
				states.push(mediaState(m, t));
			}
		} else if (m.role === "mop") {
			states.push(mopState(tl, t, m));
		} else if (m.role === "staff") {
			states.push(
				m.pid === REPORTER_PID
					? reporterState(tl, t, m, ball)
					: staffState(m, t),
			);
		} else if (m.role === "trainer") {
			const st = trainerState(tl, t, m);
			if (st) {
				states.push(st);
			}
		} else if (m.role === "dance") {
			const st = danceState(tl, t, m);
			if (st) {
				states.push(st);
			}
		} else if (m.role === "photo") {
			const st = photoState(tl, t, m, ball);
			states.push(st);
			const f = flashOf(tl, t, st);
			if (f) {
				flashes.push(f);
			}
		}
	}
	return { states, flashes, ballOff: held.off };
};
