import { generate, type FaceConfig } from "facesjs";
import type { Race } from "../../../../common/types.ts";
import { makeCourtRng } from "../courtRng.ts";
import type { BallEnd, CourtTimeline, Fx, Huddle } from "./director.ts";
import {
	arenaShotAt,
	atClock,
	ballBearing,
	holdOf,
	poseOf,
	cameraCuts,
	floorSpotOf,
	lastCut,
	offenseAt,
	recentFx,
	tensionAt,
	type Blend,
	type PlayerState,
	whereIs,
} from "./evaluate.ts";
import { quickPass } from "./passHands.ts";
import { shade, type Look } from "./figure.ts";
import {
	atBreakOfficial,
	attackDir,
	attacks,
	endX,
	benchX,
	CHECK_IN_FRONT,
	CHECK_IN_Y,
	pathAt as alongPath,
	REPORTER_SEAT,
	atLastOfficial,
	BREAK_OFFICIALS,
	lastOfficials,
	COURT_H,
	COURT_W,
	FT_LINE_DEPTH,
	FT_OFFICIAL,
	FT_SHOOTER_DEPTH,
	ftOfficialBall,
	huddleCoach,
	other,
	RIM_Z,
	BENCH_SEATS,
	seatSpot,
	spot,
	type Pt,
	type Pt3,
	type Side,
} from "./geometry.ts";
import { loopPhase } from "./loopTime.ts";
import { playAt } from "./physics.ts";
import { callAt, coachSpot } from "./intro.ts";
import {
	ANIMS,
	bodyOf,
	HUG_APART,
	HUG_MS,
	HUG_SIDE,
	type AnimName,
	type Body,
} from "./poses.ts";
import { arenaSpecFor, type ArenaSpec } from "./arenaSpec.ts";
import { STAFF_ON, STAFF_OVER } from "./staffWear.ts";
import { type BenchSeat, benchLife } from "./benchLife.ts";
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
const PHOTO_ROW = [3.5, 6, 8.5, 11, 13.5, 36.5, 39, 41.5, 44, 46.5];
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
			pid: -11 - t,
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
					x: end === 0 ? -3 - r() * 0.3 : COURT_W + 3 + r() * 0.3,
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
			spot: { x: x + (tr() - 0.5) * 0.4, y: TABLE_SEAT_Y },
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
	// The pre-game show, out on the floor in front of the table through the
	// warm-ups: the host with the microphone, the analyst beside him, and
	// their camera.
	const mr = makeCourtRng(`media|${teamKey(home)}|${gid}`);
	MEDIA.forEach((m, n) => {
		const seed = `media|${teamKey(home)}|${n}`;
		const r = makeCourtRng(seed);
		const suit = SUITS[Math.floor(mr() * SUITS.length)]!;
		out.push({
			pid: -51 - n,
			role: "media",
			team: 0,
			spot: m.at,
			...somebody(seed, r, 0.4),
			dress:
				m.anim === "shootStand"
					? dress(
							PHOTO_TOPS[Math.floor(r() * PHOTO_TOPS.length)]!,
							PHOTO_PANTS[Math.floor(r() * PHOTO_PANTS.length)]!,
							{ sleeves: "short", camera: true },
						)
					: dress(suit, suit, {
							sleeves: "long",
							shirt: r() < 0.7 ? "#f2f2ee" : "#cfdcef",
							tie: TIES[Math.floor(r() * TIES.length)],
							...(m.anim === "mic" ? { mic: true } : {}),
						}),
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
			spot: REPORTER_SEAT,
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
	{ at: { x: -3.6, y: COURT_H - 2.2 }, anim: "shootStand" },
	{ at: { x: COURT_W + 3.6, y: COURT_H - 2.2 }, anim: "shootStand" },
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
	{ x: -5.6, y: 16.2 },
	{ x: COURT_W + 5.6, y: 16.2 },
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
		x: benchX(m.team) + (m.team === 0 ? -1 : 1) * 9,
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

// Where the pre-game show stands, and what each of them does.
const MEDIA: { at: Pt; anim: AnimName }[] = [
	{ at: { x: 45.6, y: 3.3 }, anim: "mic" },
	{ at: { x: 48.4, y: 3.1 }, anim: "talk" },
	{ at: { x: 52.6, y: 6.4 }, anim: "shootStand" },
];
const TIES = ["#7a1f2b", "#1f3f7a", "#2b2b2f", "#6b5a2a"];

// ---- reading the game ----------------------------------------------------------

const clamp = (v: number, lo: number, hi: number) =>
	Math.min(hi, Math.max(lo, v));
const lerp = (a: Pt, b: Pt, u: number): Pt => ({
	x: a.x + (b.x - a.x) * u,
	y: a.y + (b.y - a.y) * u,
});
const dist = (a: Pt, b: Pt) => Math.hypot(a.x - b.x, a.y - b.y);

const lastIndex = <T>(list: T[], t: number, key: (x: T) => number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let ans = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (key(list[mid]!) <= t) {
			ans = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return ans;
};

// A cheap hash to [0, 1), so a choice made at a moment is made the same
// every time.
const unit = (a: number, b: number): number => {
	let h =
		Math.imul((a | 0) ^ 0x9e3779b9, 0x85ebca6b) ^ Math.imul(b + 1, 0xc2b2ae35);
	h ^= h >>> 15;
	h = Math.imul(h, 0x2c1b3c6d);
	h ^= h >>> 12;
	return (h >>> 0) / 2 ** 32;
};

// Where the ball is on the floor at t, near enough for watching it: in
// someone's hands, in the air between two places, bouncing, lying still.
export const ballSpot = (tl: CourtTimeline, t: number): Pt => {
	const i = lastIndex(tl.ball, t, (s) => s.t0);
	const seg = tl.ball[Math.max(0, i)];
	if (!seg) {
		return { x: COURT_W / 2, y: COURT_H / 2 };
	}
	const end = (e: BallEnd, at: number): Pt => {
		if ("pid" in e) {
			return whereIs(tl, e.pid, at);
		}
		return { x: e.x, y: e.y };
	};
	switch (seg.kind) {
		case "hold":
			return whereIs(tl, seg.pid, t);
		case "rest":
			return { x: seg.at.x, y: seg.at.y };
		case "fly":
			return lerp(
				end(seg.from, seg.t0),
				end(seg.to, seg.t1),
				clamp((t - seg.t0) / Math.max(1, seg.t1 - seg.t0), 0, 1),
			);
		case "bounce":
			return lerp(
				seg.from,
				seg.to,
				clamp((t - seg.t0) / Math.max(1, seg.t1 - seg.t0), 0, 1),
			);
		case "path":
			return playAt(seg.pts, t - seg.t0, seg.impacts);
	}
};

// Where the last shot went up from, before t: the start of the ball's last
// flight at a rim.
const shotFrom = (tl: CourtTimeline, t: number): Pt | undefined => {
	for (let i = lastIndex(tl.ball, t, (s) => s.t0); i >= 0; i--) {
		const seg = tl.ball[i]!;
		if (t - seg.t0 > 4000) {
			break;
		}
		if (
			seg.kind === "fly" &&
			!("pid" in seg.to) &&
			(tl.ball[i + 1]?.kind === "path" || Math.abs(seg.to.z - RIM_Z) < 1.6)
		) {
			return "pid" in seg.from
				? whereIs(tl, seg.from.pid, seg.t0)
				: { x: seg.from.x, y: seg.from.y };
		}
	}
	return undefined;
};

// When a shot taken from t comes down at the rim - the arm up for a three
// held till then, as an official does, not dropped with it in the air; and
// going in, held on till both arms go up for it.
const comesDown = (tl: CourtTimeline, t: number): number => {
	const i = Math.max(
		0,
		lastIndex(tl.ball, t, (s) => s.t0),
	);
	for (let j = i; j < tl.ball.length && j < i + 12; j++) {
		const seg = tl.ball[j]!;
		if (seg.t0 > t + 3000) {
			break;
		}
		if (
			seg.kind === "fly" &&
			!("pid" in seg.to) &&
			(tl.ball[j + 1]?.kind === "path" || Math.abs(seg.to.z - RIM_Z) < 1.6)
		) {
			const roar = nextFx(tl, seg.t1, "roar");
			return roar?.kind === "roar" &&
				roar.what === "three" &&
				roar.t < seg.t1 + 1500
				? roar.t
				: seg.t1 + 150;
		}
	}
	return -Infinity;
};

const beatAt = (tl: CourtTimeline, t: number) => {
	const i = lastIndex(tl.beats, t, (b) => b.preStart);
	return i >= 0 ? tl.beats[i] : undefined;
};

// The first fx of a kind at or after t (within a few seconds).
const nextFx = (
	tl: CourtTimeline,
	t: number,
	kind: Fx["kind"],
): Fx | undefined => {
	for (
		let i = Math.max(
			0,
			lastIndex(tl.fx, t, (f) => f.t),
		);
		i < tl.fx.length;
		i++
	) {
		const f = tl.fx[i]!;
		if (f.t >= t && f.kind === kind) {
			return f;
		}
		if (f.t > t + 8000) {
			break;
		}
	}
	return undefined;
};

// Facing a point on the floor.
const yawTo = (from: Pt, to: Pt) => Math.atan2(to.y - from.y, to.x - from.x);

// ---- the officials ----------------------------------------------------------------

// Where the official who hands the shooter the ball stands: under the
// basket, in the lane, the ball held out in front of him.
const ftAdminAt = (team: Side): Pt => spot(team, ...FT_OFFICIAL);

// The ball still his at the line: resting in his hands, on its way to him,
// or only just bounced in.
const withOfficial = (tl: CourtTimeline, t: number, team: Side): boolean => {
	const ball = ftOfficialBall(team);
	const near = (p: BallEnd) =>
		!("pid" in p) && Math.hypot(p.x - ball.x, p.y - ball.y) < 0.6;
	const seg = tl.ball[lastIndex(tl.ball, t, (b) => b.t0)];
	if (!seg) {
		return false;
	}
	return (
		(seg.kind === "rest" && near(seg.at)) ||
		(seg.kind === "fly" &&
			(near(seg.to) || (near(seg.from) && t < seg.t0 + 250)))
	);
};

// Whether, since `from`, he has bounced the shooter the ball - and it is
// gone from him.
const handedOver = (
	tl: CourtTimeline,
	t: number,
	team: Side,
	from: number,
): boolean => {
	if (withOfficial(tl, t, team)) {
		return false;
	}
	const ball = ftOfficialBall(team);
	for (let i = lastIndex(tl.ball, t, (b) => b.t0); i >= 0; i--) {
		const seg = tl.ball[i]!;
		if (seg.t0 < from) {
			break;
		}
		if (
			seg.kind === "fly" &&
			!("pid" in seg.from) &&
			Math.hypot(seg.from.x - ball.x, seg.from.y - ball.y) < 0.6
		) {
			return true;
		}
	}
	return false;
};

// The last of a trip to the line.
const lastFreeThrow = (tl: CourtTimeline, t: number): boolean => {
	const i = lastIndex(tl.beats, t, (b) => b.preStart);
	const next = tl.beats[i + 1];
	return !next || (next.type !== "ft" && next.type !== "missFt");
};

// Out of the way: a man working along the line where an official means to
// stand, the official gives him room - along the sideline, or the end line,
// whichever he works.
const ROOM = 4.5;
const clearOfPlayers = (
	tl: CourtTimeline,
	t: number,
	goal: [Pt, Pt, Pt],
): [Pt, Pt, Pt] =>
	goal.map((g) => {
		const sideline = g.y < 2 || g.y > COURT_H - 2;
		let q = { ...g };
		for (const [, tr] of tl.tracks) {
			const p = floorSpotOf(tr, t);
			if (!p || Math.hypot(p.x - q.x, p.y - q.y) >= ROOM) {
				continue;
			}
			q = sideline
				? { x: p.x + (q.x >= p.x ? 1 : -1) * ROOM, y: q.y }
				: { x: q.x, y: p.y + (q.y >= p.y ? 1 : -1) * ROOM };
		}
		return q;
	}) as [Pt, Pt, Pt];

// The three of them, by crew position: the lead under the basket the ball is
// going at, the trail behind the play on the far (table) side, the slot on
// the near sideline. Lead and trail trade places every change of possession,
// as a crew does in transition; the third keeps the near side. In a break
// they gather by the table; for a jump ball the third throws it up, facing
// the table, the other two watching from either sideline.
export const TOSS = { x: COURT_W / 2, y: COURT_H / 2 + 1.65 };
const TOSSER = 2;
const TOSS_FACING = -Math.PI / 2;
const TOSS_WATCH = 24;
// (Out of the way at the foot of the circle while they come out to it.)
const TOSS_WAIT = { x: COURT_W / 2, y: COURT_H / 2 + 8.5 };
// Backed out after the toss, his eyes on it, for so long (ms) - then turned
// to go where he is to be, over so long.
const TOSS_OUT = { x: COURT_W / 2, y: COURT_H / 2 + 5 };
const TOSS_ASIDE = 4.5;
const TOSS_BACK_MS = 1300;
const TOSS_TURN_MS = 300;
// (His arm up after it till so long after he lets it go, ms.)
const TOSS_ARM = 350;
// (Off to the side the ball isn't tipped to.)
export const tossedOut = (tl: CourtTimeline, toss: number): Pt => {
	const away = ballSpot(tl, toss + 1000).x < COURT_W / 2 ? 1 : -1;
	return { x: TOSS_OUT.x + away * TOSS_ASIDE, y: TOSS_OUT.y };
};
const atCenter = (p: BallEnd) =>
	!("pid" in p) && Math.hypot(p.x - COURT_W / 2, p.y - COURT_H / 2) < 0.6;
// Whether the ball is in his hands there yet - not still on its way out
// to him from the huddle.
const tossBallIn = (tl: CourtTimeline, t: number): boolean => {
	const seg = tl.ball[lastIndex(tl.ball, t, (b) => b.t0)];
	return (
		seg !== undefined &&
		((seg.kind === "rest" && atCenter(seg.at)) ||
			(seg.kind === "fly" &&
				(atCenter(seg.from) || (atCenter(seg.to) && t >= seg.t1))))
	);
};
// When the ball is given to him out there, if it is (from `t0` on).
const tossBallSent = (tl: CourtTimeline, t0: number): number | undefined => {
	for (let i = lastIndex(tl.ball, t0, (b) => b.t0); i < tl.ball.length; i++) {
		const seg = tl.ball[i];
		if (seg?.kind === "fly" && seg.t0 >= t0 && atCenter(seg.to)) {
			return seg.t0;
		}
	}
	return undefined;
};
// (From the horn, ms.)
const REFS_OFF = 1200;
// Which end of the floor the ball is given to the officials at, the horn
// gone at `from`.
const ballInRight = (tl: CourtTimeline, from: number): boolean => {
	for (let i = tl.ball.length - 1; i >= 0 && tl.ball[i]!.t0 >= from; i--) {
		const seg = tl.ball[i]!;
		if (seg.kind === "fly" && !("pid" in seg.to) && atLastOfficial(seg.to)) {
			return seg.to.x > COURT_W / 2;
		}
	}
	return true;
};
const refTargets = (tl: CourtTimeline, t: number): [Pt, Pt, Pt] => {
	const beat = beatAt(tl, t);
	const shot = arenaShotAt(tl, t);
	// (Over a break - a timeout, from the whistle - by the table; not the
	// last look round the building, the game over. The one under the basket
	// with the ball for a free throw stays there with it.)
	if (
		(shot && shot !== tl.shots[0] && beat?.type !== "gameOver") ||
		(beat?.type === "timeout" && t >= beat.actionStart)
	) {
		const out: [Pt, Pt, Pt] = [...BREAK_OFFICIALS];
		const team = offenseAt(tl, t);
		if (withOfficial(tl, t, team)) {
			const k = lastIndex(tl.poss, t, (p) => p[0]);
			out[k % 2 === 0 ? 0 : 1] = ftAdminAt(team);
		}
		return out;
	}
	// (The one with the ball from a timeout stays there with it till he
	// gives it up.)
	const keep = (out: [Pt, Pt, Pt]): [Pt, Pt, Pt] =>
		breakBallAt(tl, t) ? [out[0], out[1], BREAK_OFFICIALS[2]] : out;
	if (beat?.type === "gameOver" && t >= beat.actionStart + REFS_OFF) {
		// The game over, the three of them off the floor together, straight
		// away - over by the near corner, out of the way of the handshakes
		// (as far off it as an official goes: see refStates), at the end the
		// ball is given to them.
		return lastOfficials(ballInRight(tl, beat.actionStart));
	}
	if (beat?.type === "ft" || beat?.type === "missFt") {
		// Free throws: the lead, under the basket, bounces the shooter the
		// ball from the lane - and once it is in his hands, steps out to the
		// end line, out of the lane before the shot: for good after the last
		// of them, otherwise back in for the ball as the shot comes down. The
		// trail stands out by the arc on the table side, the slot across from
		// the line.
		const team = offenseAt(tl, t);
		const d = attackDir(team);
		const X = (depth: number) => (d > 0 ? COURT_W - depth : depth);
		const lead =
			handedOver(tl, t, team, beat.preStart) &&
			(lastFreeThrow(tl, t) || t < beat.end - 600)
				? { x: X(-1.3), y: 36.5 }
				: ftAdminAt(team);
		const trail = { x: X(29), y: 3.2 };
		const slot = { x: X(FT_LINE_DEPTH), y: COURT_H + 1.2 };
		const k = lastIndex(tl.poss, t, (p) => p[0]);
		return keep(k % 2 === 0 ? [lead, trail, slot] : [trail, lead, slot]);
	}
	if (beat?.type === "jumpBall") {
		// (The ball up out of his hands, he backs out of there.)
		const toss = nextFx(tl, beat.preStart, "toss");
		if (toss && t < toss.t + 150) {
			// Out to the circle once they are there and the ball is coming
			// out to him.
			// (The game's opening tip: out there with it from the first.)
			const sent =
				beat === tl.beats[0] ? undefined : tossBallSent(tl, beat.preStart);
			// (The one who is to be the trail by the table, the one who is to be
			// the lead across from him, up toward the end he will take.)
			const by = toss.t + 600;
			const trail = { x: COURT_W / 2 - 7, y: 0.9 };
			const lead = {
				x: COURT_W / 2 + attackDir(offenseAt(tl, by)) * TOSS_WATCH,
				y: COURT_H + 1.2,
			};
			const third = sent === undefined || t >= sent - 1500 ? TOSS : TOSS_WAIT;
			return lastIndex(tl.poss, by, (p) => p[0]) % 2 === 0
				? [lead, trail, third]
				: [trail, lead, third];
		}
	}
	// The ball up, the man who threw it straight back out from between them -
	// out of the way of their arms going up - before he goes on to his place.
	const tossed =
		beat?.type === "jumpBall" ? nextFx(tl, beat.preStart, "toss") : undefined;
	const team = offenseAt(tl, t);
	const d = attackDir(team);
	const X = (depth: number) => (d > 0 ? COURT_W - depth : depth);
	const b = ballSpot(tl, t);
	const bd = d > 0 ? COURT_W - b.x : b.x;
	const lead = { x: X(-1.4), y: 25 + clamp((b.y - 25) * 0.7, -13, 13) };
	const trail = { x: X(clamp(bd + 12, 26, 54)), y: 0.9 };
	const slot = { x: X(clamp(bd + 2, 17, 47)), y: COURT_H + 1.2 };
	const k = lastIndex(tl.poss, t, (p) => p[0]);
	const out = keep(
		clearOfPlayers(
			tl,
			t,
			k % 2 === 0 ? [lead, trail, slot] : [trail, lead, slot],
		),
	);
	if (tossed && t >= tossed.t && t < tossed.t + TOSS_BACK_MS) {
		out[TOSSER] = tossedOut(tl, tossed.t);
	}
	return out;
};

// Where each official is: running after the places the game calls for, as
// fast as an official runs and no faster - even end to end in transition -
// and settled at once where the picture cuts away. Worked out a step at a
// time over the whole game, once, and blended between steps, so the glide
// is smooth at any frame rate.
const STEP = 250;
// How hard he goes after his place (a second), how fast he can run (feet a
// second) and how quickly he gets going (feet a second, a second).
const REF_GAIN = 1.8;
const REF_RUN = 22;
const REF_ACCEL = 20;
type Places = { at: Pt[] };
// Round the edge of the floor, not across it: from the sideline down to the
// end line - or back up - by way of the corner.
const viaCorner = (p: Pt, g: Pt): Pt => {
	const side = (q: Pt) => q.y < 2 || q.y > COURT_H - 2;
	const end = (q: Pt) => q.x < 0.5 || q.x > COURT_W - 0.5;
	if (Math.abs(g.x - p.x) < 6) {
		return g;
	}
	if (side(p) && end(g)) {
		return {
			x: g.x,
			y: p.y < COURT_H / 2 ? Math.min(p.y, 0.9) : Math.max(p.y, COURT_H + 1.2),
		};
	}
	if (end(p) && side(g) && Math.abs(p.y - g.y) > 6) {
		return { x: p.x, y: g.y };
	}
	return g;
};
// How far it is from p to g that way, and where he is a fraction `u` of the
// way along it.
const edgeDist = (p: Pt, g: Pt): number => {
	const w = viaCorner(p, g);
	return dist(p, w) + dist(w, g);
};
const alongEdge = (p: Pt, g: Pt, u: number): Pt => {
	const w = viaCorner(p, g);
	const a = dist(p, w);
	const s = u * (a + dist(w, g));
	return s < a ? lerp(p, w, s / a) : lerp(w, g, (s - a) / (dist(w, g) || 1));
};
// (Worked out as far as it is needed - the game so far, a step at a time as
// it goes on - not the whole game at once before the first picture: that
// takes seconds. And after a jump ahead - on to the next key play, joining
// late - from ten seconds short of where it lands, not every step of what
// it jumped: the picture cuts there anyway, and that many steps would hold
// it up most of a second.)
type RefRun = {
	// The step it works out next, and where the officials are as of the one
	// before.
	k: number;
	at: Pt[];
	vel: Pt[];
	// The next camera cut to pass.
	ci: number;
	// Starting afresh: everyone where the play has them.
	fresh: boolean;
	// Steps it has gone on over ones worked out from a later fresh start,
	// till it meets up with them.
	over: number;
};
type RefPath = {
	out: (Pt[] | undefined)[];
	runs: RefRun[];
	cuts: number[];
	n: number;
};
// How far ahead (steps) a run goes on to rather than a fresh start, and how
// far short of where it is wanted one starts.
const JUMP = 40;
const WARM = 40;
const refPaths = new WeakMap<CourtTimeline, RefPath>();
const refRunFrom = (track: RefPath, k: number): RefRun => {
	let ci = 0;
	while (ci < track.cuts.length && track.cuts[ci]! <= k * STEP) {
		ci++;
	}
	return { k, at: [], vel: [], ci, fresh: true, over: 0 };
};
// The officials at the run's next step.
const refStep = (tl: CourtTimeline, track: RefPath, run: RefRun): Pt[] => {
	const { cuts } = track;
	const t = run.k * STEP;
	const dt = STEP / 1000;
	const goal = refTargets(tl, t);
	let cut = run.fresh;
	while (run.ci < cuts.length && cuts[run.ci]! <= t) {
		cut ||= cuts[run.ci]! > t - STEP;
		run.ci++;
	}
	run.fresh = false;
	run.k++;
	if (cut) {
		run.at = goal.map((q) => ({ ...q }));
		run.vel = run.at.map(() => ({ x: 0, y: 0 }));
		return run.at;
	}
	const vel = run.vel;
	run.at = run.at.map((p, i) => {
		const g = goal[i]!;
		const W = viaCorner(p, g);
		// (How far he has to go, round the corner if he goes that way.)
		const d0 = dist(p, W);
		const left = d0 + dist(W, g);
		const u =
			d0 > 0.01 ? { x: (W.x - p.x) / d0, y: (W.y - p.y) / d0 } : { x: 0, y: 0 };
		let wx = u.x * left * REF_GAIN;
		let wy = u.y * left * REF_GAIN;
		const w = Math.hypot(wx, wy);
		// No faster than he can pull up from by the time he gets there.
		const most = Math.min(REF_RUN, Math.sqrt(2 * REF_ACCEL * left));
		if (w > most) {
			wx *= most / w;
			wy *= most / w;
		}
		const v = vel[i]!;
		let dx = wx - v.x;
		let dy = wy - v.y;
		const dv = Math.hypot(dx, dy);
		if (dv > REF_ACCEL * dt) {
			dx *= (REF_ACCEL * dt) / dv;
			dy *= (REF_ACCEL * dt) / dv;
		}
		vel[i] = { x: v.x + dx, y: v.y + dy };
		// Never out past where an official stands, off the floor.
		return {
			x: Math.min(COURT_W + 2.8, Math.max(-2.8, p.x + vel[i]!.x * dt)),
			y: Math.min(COURT_H + 1.8, Math.max(-0.9, p.y + vel[i]!.y * dt)),
		};
	});
	return run.at;
};
// Step `want` worked out: by the run that has got nearest it, if one is
// near enough, or one started afresh a little short of it. A run that
// catches up with steps a fresh start already worked out goes on over them
// till it has the officials where they had them - no jump where they meet.
const refFill = (tl: CourtTimeline, track: RefPath, want: number) => {
	const { out, runs } = track;
	for (let guard = 0; guard < 8; guard++) {
		const have = out[want] !== undefined;
		let run: RefRun | undefined;
		for (const q of runs) {
			if (
				q.k <= want &&
				want - q.k <= JUMP &&
				(!have || out[q.k] !== undefined) &&
				(!run || q.k > run.k)
			) {
				run = q;
			}
		}
		if (!run) {
			if (have) {
				return;
			}
			run = refRunFrom(track, Math.max(0, want - WARM));
			runs.push(run);
		}
		while (run.k <= want) {
			const was = out[run.k];
			const at = refStep(tl, track, run);
			if (
				was &&
				(run.over >= JUMP || was.every((q, i) => dist(q, at[i]!) < 0.25))
			) {
				runs.splice(runs.indexOf(run), 1);
				break;
			}
			if (was) {
				run.over++;
			}
			out[run.k - 1] = at;
			if (run.k >= track.n) {
				runs.splice(runs.indexOf(run), 1);
				break;
			}
			if (out[run.k] === undefined) {
				// (Where the run it went on over had got to: this one goes on
				// from here for it.)
				run.over = 0;
				for (let j = runs.length - 1; j >= 0; j--) {
					if (runs[j] !== run && runs[j]!.k === run.k) {
						runs.splice(j, 1);
					}
				}
			}
		}
	}
};
const refPlaces = (tl: CourtTimeline, t: number): Places => {
	let track = refPaths.get(tl);
	if (!track) {
		track = {
			out: [],
			runs: [],
			cuts: cameraCuts(tl),
			n: Math.ceil(tl.end / STEP) + 2,
		};
		refPaths.set(tl, track);
	}
	// Through his steps (a quarter of a second apart) on a curve: half way
	// between each two of them at the half steps, and round the step
	// between, so his speed and the way he goes change as he goes rather
	// than all at once at each step.
	const s0 = t / STEP - 0.5;
	const g = Math.max(0, Math.min(track.n - 3, Math.floor(s0)));
	const u = Math.max(0, Math.min(1, s0 - g));
	// (The picture cutting anywhere in it: from one step to the next, and
	// settled at once where it cuts, not slid there.)
	const cut = lastCut(tl, (g + 2) * STEP);
	if (cut > g * STEP || s0 < 0) {
		const h = Math.max(0, Math.min(track.n - 2, Math.floor(t / STEP)));
		refFill(tl, track, h);
		refFill(tl, track, h + 1);
		const a = track.out[h]!;
		const b = track.out[h + 1]!;
		let v = Math.max(0, Math.min(1, (t - h * STEP) / STEP));
		const at = lastCut(tl, (h + 1) * STEP);
		if (at > h * STEP) {
			v = t < at ? 0 : 1;
		}
		return { at: a.map((p, i) => lerp(p, b[i]!, v)) };
	}
	refFill(tl, track, g);
	refFill(tl, track, g + 1);
	refFill(tl, track, g + 2);
	const [a, b, c] = [track.out[g]!, track.out[g + 1]!, track.out[g + 2]!];
	const wa = 0.5 * (1 - u) * (1 - u);
	const wc = 0.5 * u * u;
	const wb = 1 - wa - wc;
	return {
		at: a.map((p, i) => ({
			x: p.x * wa + b[i]!.x * wb + c[i]!.x * wc,
			y: p.y * wa + b[i]!.y * wb + c[i]!.y * wc,
		})),
	};
};

type Signal = {
	ref: number;
	t0: number;
	// Each move of it: the anim, its span, which way he faces.
	moves: { anim: AnimName; t0: number; t1: number; yaw: number }[];
	// Where he stood to make it, and how long he then takes to run back to
	// where the play has him - and, if he ran in to make it, from where.
	still: Pt;
	back: number;
	from?: Pt;
};

const FACING_US = Math.PI / 2;
// His right arm out toward x's direction `dir`.
const pointing = (dir: number) => (dir > 0 ? -Math.PI / 2 : Math.PI / 2);

// The officials' average pace (feet a second) running back after a signal.
const BACK_PACE = 13;
const BACK_LEAST = 500;
// Where an official is while he signals: still where he made the call,
// then running back to his place in the play.
const signalPos = (s: Signal, t: number, liveAt: (when: number) => Pt): Pt => {
	const t1 = s.moves.at(-1)!.t1;
	if (t < t1) {
		const m0 = s.moves[0]!.t0;
		if (s.from && t < m0) {
			const k = smooth01((t - s.t0) / (m0 - s.t0));
			return {
				x: s.from.x + (s.still.x - s.from.x) * k,
				y: s.from.y + (s.still.y - s.from.y) * k,
			};
		}
		return s.still;
	}
	if (t >= t1 + s.back) {
		return liveAt(t);
	}
	// Back to where the play will have him once he gets there - round the
	// edge of the floor, as he goes anywhere - getting going from where he
	// stood, and coming into his place as quick as it goes on: not off at a
	// run from a standstill and pulled up dead, or stopped short as it runs
	// on.
	const goal = liveAt(t1 + s.back);
	const far = edgeDist(s.still, goal);
	const u = (t - t1) / s.back;
	if (far < 0.05) {
		return alongEdge(s.still, goal, u);
	}
	const w = viaCorner(s.still, goal);
	const from = dist(w, goal) > 0.01 ? w : s.still;
	const way = { x: goal.x - from.x, y: goal.y - from.y };
	const len = Math.hypot(way.x, way.y) || 1;
	const a = liveAt(t1 + s.back - 50);
	const b = liveAt(t1 + s.back + 50);
	const ends = (((b.x - a.x) * way.x + (b.y - a.y) * way.y) / len) * 10;
	// (How quick it goes, as a share of his average, at most three times it:
	// a curve from standing to that.)
	const m = clamp((ends * s.back) / 1000 / far, 0, 3);
	return alongEdge(s.still, goal, (m - 2) * u * u * u + (3 - m) * u * u);
};

// The cues signalsAt plays through for `t`: those CUE_MS * 2 back, and
// before them any one could still be signaling or running back from when
// the next began - so that how one still to be seen is made never changes
// as an older one goes out of it (one long run of them back to back once
// had an official jump three feet). At most CUE_MS * 6 back.
const settledCues = (tl: CourtTimeline, t: number): Cue[] => {
	const cues = cuesBefore(tl, t, CUE_MS * 6);
	let s = cues.findIndex((c) => c.t0 >= t - CUE_MS * 2);
	if (s < 0) {
		return cues;
	}
	// (The latest any before each could still be going: ends[i] for those
	// before i.)
	const ends: number[] = [];
	let end = -Infinity;
	for (const c of cues) {
		ends.push(end);
		end = Math.max(
			end,
			c.moves.at(-1)!.t1 + ((c.onto ?? 0) / WAVE_PACE) * 1000 + 6500,
		);
	}
	while (s > 0 && ends[s]! > cues[s]!.t0) {
		s--;
	}
	return cues.slice(s);
};

// Everything the officials have had to signal lately: each whistle's call,
// a three going up (an arm raised while it is in the air) and going in
// (both arms). Some he runs in this far toward to make (feet) - and some go
// to another official than the one before (`pair`).
type Cue = {
	at: Pt;
	t0: number;
	moves: Signal["moves"];
	onto?: number;
	pair?: boolean;
	// (Only an official through with whatever he was signaling.)
	idle?: boolean;
	// (The official who made the cue begun then, and only him.)
	by?: number;
	// (Run in to this far short of it, feet: WAVE_SHORT if unsaid.)
	short?: number;
};
// A shot after the horn waved off: run in at it - no nearer it than this
// (feet), as quick as this (feet a second) - waving it off this long (ms).
const WAVE_ONTO = 7;
const WAVE_SHORT = 5;
const WAVE_PACE = 11;
const WAVE_MS = 1600;
// (Long enough for the signal and the jog back to his place after it.)
const CUE_MS = 11000;
// A man waiting at the table to come on: the official nearest him waves him
// on, turned to the table - from this long (ms) before he steps on, for
// this long - once for all of them going on at once.
const BECKON_LEAD = 350;
const BECKON_MS = 1100;
const TO_TABLE = -Math.PI / 2;
// A foul away from a shot, the ball to be taken out: the official who
// called it, through with the signal, runs over to the table - to a beat
// after it, as far as this (feet) - and reports it, turned to it: who, and
// what. Where he goes: this far (feet) along from the middle, on the side
// it was called, and this far in off the sideline in front of the table.
const REPORT_AFTER = 150;
const REPORT_RUN = 60;
const REPORT_MS = 1700;
const REPORT_ALONG = 3;
const REPORT_AT_Y = 2.5;
// (The longest it can be after the call till he has reported it: ms.)
const REPORT_LONGEST =
	3000 + REPORT_AFTER + (REPORT_RUN / WAVE_PACE) * 1000 + REPORT_MS;
const reported = (tl: CourtTimeline, t: number): boolean =>
	beatAt(tl, t)?.type === "pfNonShooting";
const checkInsOf = new WeakMap<CourtTimeline, { at: Pt; t: number }[]>();
const beckons = (tl: CourtTimeline): { at: Pt; t: number }[] => {
	let list = checkInsOf.get(tl);
	if (!list) {
		list = [];
		for (const c of [...(tl.checkIns ?? [])].sort((a, b) => a.t1 - b.t1)) {
			const last = list.at(-1);
			if (last && c.t1 - last.t < 400) {
				continue;
			}
			list.push({ at: c.path.at(-1)!, t: c.t1 });
		}
		checkInsOf.set(tl, list);
	}
	return list;
};
// (Looking back `span`: further than any one stays to be seen, so that one
// going out of it never changes who made one still being seen - see
// signalsAt.)
const cuesBefore = (tl: CourtTimeline, t: number, span = CUE_MS): Cue[] => {
	const out: Cue[] = [];
	const waiting = beckons(tl);
	for (let i = lastIndex(waiting, t + BECKON_LEAD, (c) => c.t); i >= 0; i--) {
		const c = waiting[i]!;
		const t0 = c.t - BECKON_LEAD;
		if (t - t0 > span) {
			break;
		}
		out.push({
			at: c.at,
			t0,
			moves: [{ anim: "beckon", t0, t1: t0 + BECKON_MS, yaw: TO_TABLE }],
			idle: true,
		});
	}
	for (let i = lastIndex(tl.fx, t, (f) => f.t); i >= 0; i--) {
		const f = tl.fx[i]!;
		if (t - f.t > span + REPORT_LONGEST) {
			break;
		}
		// (Long after the call, it is only its report there might still be
		// to see through.)
		const reports = f.call === "foul" && reported(tl, f.t);
		if (t - f.t > span && !reports) {
			continue;
		}
		if (f.kind === "whistle" && f.call === "noBasket") {
			// The one nearest the man who let it go runs in at him, another
			// in at the basket, both waving it off.
			const wave = (at: Pt, pair: boolean): Cue => ({
				at,
				t0: f.t,
				moves: [
					{ anim: "waveOff", t0: f.t, t1: f.t + WAVE_MS, yaw: FACING_US },
				],
				onto: WAVE_ONTO,
				pair,
			});
			out.push(wave(f.at ?? ballSpot(tl, f.t), false));
			if (f.rim !== undefined) {
				out.push(wave({ x: endX(f.rim), y: COURT_H / 2 }, true));
			}
		} else if (f.kind === "whistle" && f.call) {
			const dir = f.team === undefined ? 1 : attackDir(f.team);
			const side = { anim: "signalSide" as const, yaw: pointing(dir) };
			const up = { anim: "signalUp" as const, yaw: FACING_US };
			// (A foul, after the fist, what it was: hit, held, blocked,
			// pushed; on a shot, the hit; the charge, a fist punched out.)
			const what = (anim: AnimName) => ({ anim, yaw: FACING_US });
			const how: AnimName | undefined =
				f.call === "offensive"
					? "signalCharge"
					: f.call === "shootingFoul" || f.call === "andOne"
						? "signalHit"
						: f.call === "foul"
							? f.how === "hold"
								? "signalHold"
								: f.how === "block"
									? "signalBlock"
									: f.how === "push"
										? "signalPush"
										: "signalHit"
							: undefined;
			const plan: [{ anim: AnimName; yaw: number }, number][] =
				f.call === "out"
					? [[side, 1300]]
					: f.call === "travel"
						? [
								[{ anim: "travel", yaw: FACING_US }, 1000],
								[side, 950],
							]
						: f.call === "stop"
							? [[up, 1100]]
							: f.call === "shootingFoul" && how
								? [
										[up, 800],
										[what(how), 900],
									]
								: how
									? [
											[up, 700],
											[what(how), 900],
											[side, 850],
										]
									: [
											[up, 850],
											[side, 950],
										];
			let t0 = f.t;
			const P = f.at ?? ballSpot(tl, f.t);
			out.push({
				at: P,
				t0: f.t,
				moves: plan.map(([m, ms]) => {
					const move = { ...m, t0, t1: t0 + ms };
					t0 += ms;
					return move;
				}),
			});
			// (And reported to the table.)
			const r0 = t0 + REPORT_AFTER;
			if (reports && r0 <= t) {
				out.push({
					at: {
						x: COURT_W / 2 + (P.x < COURT_W / 2 ? -1 : 1) * REPORT_ALONG,
						y: REPORT_AT_Y,
					},
					t0: r0,
					moves: [
						{ anim: "report", t0: r0, t1: r0 + REPORT_MS, yaw: TO_TABLE },
					],
					onto: REPORT_RUN,
					short: 0.3,
					by: f.t,
				});
			}
		} else if (f.kind === "roar" && f.what === "three") {
			const from = shotFrom(tl, f.t);
			if (from) {
				out.push({
					at: from,
					t0: f.t,
					moves: [{ anim: "threeUp", t0: f.t, t1: f.t + 1500, yaw: FACING_US }],
				});
			}
		}
	}
	for (let i = lastIndex(tl.beats, t, (b) => b.actionStart); i >= 0; i--) {
		const b = tl.beats[i]!;
		if (t - b.actionStart > span) {
			break;
		}
		if (b.type === "fgaTp" || b.type === "fgaTpFake") {
			out.push({
				at: ballSpot(tl, b.actionStart),
				t0: b.actionStart,
				moves: [
					{
						anim: "signalUp",
						t0: b.actionStart,
						t1: Math.max(b.actionStart + 1000, comesDown(tl, b.actionStart)),
						yaw: FACING_US,
					},
				],
			});
		}
	}
	return out.sort((x, y) => x.t0 - y.t0);
};

// What each official is signaling at t, if anything. Each call goes to
// whoever is nearest it then - played through from the last few seconds, so
// one who is still signaling or running back is where he really is.
// (And with `after`, one he has been through with as long ago as that.)
const signalsAt = (
	tl: CourtTimeline,
	t: number,
	after = 0,
): (Signal | undefined)[] => {
	const per: (Signal | undefined)[] = [undefined, undefined, undefined];
	// A cut settles everyone where the play has them.
	const cut = lastCut(tl, t);
	let last = -1;
	// (Who made each, by when it was begun.)
	const made = new Map<number, number>();
	// (Back further than any is seen: who made each one still to be seen
	// is settled by those before it, gone or not.)
	for (const cue of settledCues(tl, t)) {
		if (cue.t0 < cut) {
			continue;
		}
		const live = refPlaces(tl, cue.t0).at;
		const pos = live.map((p, i) => {
			const s = per[i];
			return s ? signalPos(s, cue.t0, (when) => refPlaces(tl, when).at[i]!) : p;
		});
		const taken = cue.pair ? last : -1;
		// (Still at another, or on his way back from it.)
		const busy = (i: number) => {
			const s = per[i];
			return (
				cue.idle === true &&
				s !== undefined &&
				cue.t0 < s.moves.at(-1)!.t1 + s.back
			);
		};
		let ref = -1;
		if (cue.by !== undefined) {
			ref = made.get(cue.by) ?? -1;
		} else {
			for (let i = 0; i < 3; i++) {
				if (
					i !== taken &&
					!busy(i) &&
					(ref < 0 || dist(pos[i]!, cue.at) < dist(pos[ref]!, cue.at))
				) {
					ref = i;
				}
			}
		}
		if (ref < 0) {
			continue;
		}
		made.set(cue.t0, ref);
		last = ref;
		let still = pos[ref]!;
		let moves = cue.moves;
		let from: Pt | undefined;
		// (Running in to make it: the signal once he is there.)
		const onto = cue.onto
			? Math.min(cue.onto, dist(still, cue.at) - (cue.short ?? WAVE_SHORT))
			: 0;
		if (onto > 0.5) {
			const k = onto / dist(still, cue.at);
			from = still;
			still = {
				x: still.x + (cue.at.x - still.x) * k,
				y: still.y + (cue.at.y - still.y) * k,
			};
			const ms = (onto / WAVE_PACE) * 1000;
			moves = moves.map((m) => ({ ...m, t0: m.t0 + ms, t1: m.t1 + ms }));
		}
		const t1 = moves.at(-1)!.t1;
		// As long as it takes him to jog back to where the play will have him
		// by then (longer, never shorter, till he can make it) - BACK_PACE
		// feet a second, on average (see signalPos) - and never so short he
		// is spun round to it: BACK_LEAST.
		let back = BACK_LEAST;
		for (let k = 0; k < 8; k++) {
			const need = clamp(
				(edgeDist(still, refPlaces(tl, t1 + back).at[ref]!) / BACK_PACE) * 1000,
				BACK_LEAST,
				6500,
			);
			if (need <= back) {
				break;
			}
			back = need;
		}
		per[ref] = {
			ref,
			t0: cue.t0,
			moves,
			still,
			back,
			...(from ? { from } : {}),
		};
	}
	return per.map((s) =>
		s && t < s.moves.at(-1)!.t1 + s.back + after ? s : undefined,
	);
};

// The official at the line with the ball: catching it when it's tossed out
// to him, holding it, bouncing it in to the shooter.
const handingIn = (
	tl: CourtTimeline,
	t: number,
): { anim: AnimName; phase: number } | undefined => {
	const beat = beatAt(tl, t);
	if (beat?.type !== "ft" && beat?.type !== "missFt") {
		return undefined;
	}
	const ball = ftOfficialBall(offenseAt(tl, t));
	return handing(
		tl,
		t,
		(p) => !("pid" in p) && Math.hypot(p.x - ball.x, p.y - ball.y) < 0.6,
	);
};
// The ball with an official, at a spot `near` picks out: on its way to him,
// in his hands, or only just let go of. Where it is in his hands; how much
// he stands right there to have it in them (0 to 1: all the while it is
// coming and his, eased off over HOLD_EASE as he lets it go); and how much
// it is really in his hands (eased in as it gets there, off as it goes).
type OfficialBall = { at: Pt3; w: number; has: number };
const HOLD_EASE = 400;
const officialBallAt = (
	tl: CourtTimeline,
	t: number,
	near: (p: Pt3) => boolean,
): OfficialBall | undefined => {
	const k = lastIndex(tl.ball, t, (b) => b.t0);
	const seg = tl.ball[k];
	if (seg?.kind === "rest") {
		return near(seg.at) ? { at: seg.at, w: 1, has: 1 } : undefined;
	}
	if (seg?.kind !== "fly") {
		return undefined;
	}
	if (!("pid" in seg.to) && near(seg.to)) {
		// (Coming to him: his hands to it as it comes, there by the time it
		// gets there - not a step across all at once as it is thrown, if he
		// is still getting there.)
		const ease = Math.min(HOLD_EASE, seg.t1 - seg.t0);
		return {
			at: seg.to,
			w: ease > 0 ? smooth01((t - seg.t0) / ease) : 1,
			has: smooth01((t - seg.t1) / 150),
		};
	}
	// (Let go of: the throw out of his hands, or the second half of a
	// bounce pass.)
	const prev = tl.ball[k - 1];
	const off =
		!("pid" in seg.from) && near(seg.from)
			? seg
			: prev?.kind === "fly" && !("pid" in prev.from) && near(prev.from)
				? prev
				: undefined;
	if (!off || "pid" in off.from) {
		return undefined;
	}
	const w = 1 - smooth01((t - off.t0) / HOLD_EASE);
	return w > 0 ? { at: off.from, w, has: 0 } : undefined;
};
// The one by the table with the ball over a timeout.
const breakBallAt = (tl: CourtTimeline, t: number): OfficialBall | undefined =>
	officialBallAt(tl, t, atBreakOfficial);
// Where an official stands to have the ball at `ball` in his hands, facing
// `yaw` - and how high his hands have it there (feet): his own reach.
const holdReach = new WeakMap<CrewMember, { f: number; u: number }>();
const reachOf = (m: CrewMember): { f: number; u: number } => {
	let r = holdReach.get(m);
	if (!r) {
		const st: PlayerState = {
			pid: m.pid,
			team: 0,
			shown: true,
			x: 0,
			y: 0,
			z: 0,
			yaw: 0,
			anim: "hold",
			phase: 0,
			moving: false,
			holding: true,
		};
		const { ball } = holdOf(st, crewBody(m), poseOf(st));
		r = { f: ball.f, u: ball.u };
		holdReach.set(m, r);
	}
	return r;
};
const holdingAt = (m: CrewMember, ball: Pt, yaw: number): Pt => {
	const { f } = reachOf(m);
	return { x: ball.x - Math.cos(yaw) * f, y: ball.y - Math.sin(yaw) * f };
};
// An official with the ball where `near` says: catching it, holding it,
// and giving it up - off a bounce, or thrown.
const handing = (
	tl: CourtTimeline,
	t: number,
	near: (p: BallEnd) => boolean,
): { anim: AnimName; phase: number } | undefined => {
	const throwOf = (s: { to: BallEnd }): AnimName =>
		"pid" in s.to ? "pass" : "passBounce";
	const k = lastIndex(tl.ball, t, (b) => b.t0);
	const seg = tl.ball[k];
	if (!seg) {
		return undefined;
	}
	if (seg.kind === "fly" && near(seg.from)) {
		return t < seg.t0 + PASS_OUT
			? { anim: throwOf(seg), phase: flicked((t - seg.t0 + PASS_WIND) / 300) }
			: undefined;
	}
	// (Still in his hands, the bounce pass under way a moment before it
	// leaves them - not begun half done as it goes.)
	const next = tl.ball[k + 1];
	const holding =
		(seg.kind === "fly" && near(seg.to) && t >= seg.t1 + 150) ||
		(seg.kind === "rest" && near(seg.at));
	if (
		holding &&
		next?.kind === "fly" &&
		near(next.from) &&
		next.t0 - t < PASS_WIND
	) {
		return {
			anim: throwOf(next),
			phase: flicked((t - next.t0 + PASS_WIND) / 300),
		};
	}
	if (seg.kind === "fly" && near(seg.to)) {
		return t < seg.t1 + 150
			? { anim: "catch", phase: clamp((t - seg.t1 + 200) / 350, 0, 1) }
			: { anim: "hold", phase: loopPhase("hold", t, 0) };
	}
	if (seg.kind === "rest" && near(seg.at)) {
		return { anim: "hold", phase: loopPhase("hold", t, 0) };
	}
	return undefined;
};
// The bounce pass in to the shooter: how long before it leaves his hands it
// starts, and how long after he is through with it (ms).
const PASS_WIND = 120;
const PASS_OUT = 200;
// (Straight out of his hands, no load to it: see quickPass in passHands.ts.)
const flicked = (u: number) => atClock(quickPass(), u);
// Just through with it, how much of his pass still shows as he goes back
// to how the play has him (over SIGNAL_EASE).
const passedIn = (tl: CourtTimeline, t: number): number => {
	const beat = beatAt(tl, t);
	if (beat?.type !== "ft" && beat?.type !== "missFt") {
		return 0;
	}
	const ball = ftOfficialBall(offenseAt(tl, t));
	// (Back past its bounce on the way in.)
	const k = lastIndex(tl.ball, t, (b) => b.t0);
	const seg = [0, 1, 2]
		.map((j) => tl.ball[k - j])
		.find(
			(b) =>
				b?.kind === "fly" &&
				!("pid" in b.from) &&
				Math.hypot(b.from.x - ball.x, b.from.y - ball.y) < 0.6,
		);
	const after = seg ? t - seg.t0 - PASS_OUT : -1;
	return !seg || after < 0 || after >= SIGNAL_EASE
		? 0
		: 1 - smooth01(after / SIGNAL_EASE);
};

// WHICH WAY AN OFFICIAL FACES: the ball - or, running with the play, the
// way he goes, more of it the quicker he goes (from FACE_RUN_FROM to
// FACE_RUN_TO, feet a second), his head turned to keep the ball in sight.
// How quick, over a moment either side (FACE_SPAN): his places are worked
// out a STEP apart, and from one stretch to the next he would turn in a
// frame. A signal's facing - and the run back to his place after it - is
// come round to over SIGNAL_TURN, from whichever way he faced before.
const FACE_SPAN = 400;
const FACE_RUN_FROM = 6;
const FACE_RUN_TO = 12;
const SIGNAL_TURN = 220;
const LOOK_MOST = 70;
const LOOK_BACK = 115;
const smooth01 = (u: number) => {
	const x = clamp(u, 0, 1);
	return x * x * (3 - 2 * x);
};
// An official's gait by how quick he goes (feet a second, over GAIT_SPAN):
// stood, walking, running - the quicker one eased in from the slower across
// a band of speeds (GAIT_BANDS), not switched in a frame as he crosses a
// line.
const GAIT_SPAN = 200;
const GAIT_BANDS: [AnimName, AnimName, number, number][] = [
	["ready", "walk", 0.8, 2.4],
	["walk", "run", 6, 10],
];
const gaitOf = (
	speed: number,
): { anim: AnimName; from?: { anim: AnimName; w: number } } => {
	const [a, b, lo, hi] =
		speed < (GAIT_BANDS[0]![3] + GAIT_BANDS[1]![2]) / 2
			? GAIT_BANDS[0]!
			: GAIT_BANDS[1]!;
	const u = smooth01((speed - lo) / (hi - lo));
	return u <= 0
		? { anim: a }
		: u >= 1
			? { anim: b }
			: { anim: b, from: { anim: a, w: 1 - u } };
};
// Easing out of one thing (was, so much of it still showing) while his
// gait eases between two of its own: the three of them in the shares the
// two easings give - as one blend, the gait's other inside it with that.
const SIGNAL_EASE = 200;
const over = (gait: Blend | undefined, was: Blend): Blend => {
	if (!gait || gait.w <= 0) {
		return was;
	}
	const w = 1 - (1 - gait.w) * (1 - was.w);
	return { ...gait, w, from: { ...was, w: was.w / w } };
};
// As turnToward, but the way `way` says when it is a long way round: not
// one way one frame and the other the next as `to` passes right behind.
const turnRound = (from: number, to: number, w: number, way: number) => {
	let d = to - from;
	d -= Math.round(d / (Math.PI * 2)) * Math.PI * 2;
	let k = way;
	k -= Math.round(k / (Math.PI * 2)) * Math.PI * 2;
	if (Math.abs(d) > Math.PI / 2 && k !== 0 && Math.sign(d) !== Math.sign(k)) {
		d += Math.sign(k) * Math.PI * 2;
	}
	return from + d * w;
};
const turnToward = (from: number, to: number, w: number) => {
	let d = to - from;
	d -= Math.round(d / (Math.PI * 2)) * Math.PI * 2;
	return from + d * w;
};
const refStates = (
	tl: CourtTimeline,
	t: number,
	refs: CrewMember[],
	ball: Pt,
	// (How far back through one signal after another this is looking.)
	depth = 0,
	// (Set to how far the ball is to be drawn up or down off where the play
	// has it, to be in the hands of the one who has it - see crewAt.)
	lift?: { dz: number },
): PlayerState[] => {
	const { at } = refPlaces(tl, t);
	// How quick each goes over a moment either side - not reaching across
	// a cut, where they are settled at once wherever the play has them:
	// not run there, nor run from there. (Feet a second.)
	const pace = (span: number): Pt[] => {
		const was = lastCut(tl, t);
		const next = lastCut(tl, t + span / 2);
		const lo = Math.max(t - span / 2, was);
		const hi = next > t ? next - 1 : t + span / 2;
		if (hi - lo < 20) {
			return at.map(() => ({ x: 0, y: 0 }));
		}
		const a = refPlaces(tl, lo).at;
		const b = refPlaces(tl, hi).at;
		// (The way from the one end to the other, as quick as he went along
		// it - by way of where he is now, not straight across a corner he
		// went round, which has him slow as he turns it.)
		const m = Math.min(hi, Math.max(lo, t));
		const c = m > lo && m < hi ? refPlaces(tl, m).at : undefined;
		return a.map((p, i) => {
			const chord = dist(p, b[i]!);
			const along = c ? dist(p, c[i]!) + dist(c[i]!, b[i]!) : chord;
			const k = chord > 1e-6 ? along / chord : 0;
			return {
				x: ((b[i]!.x - p.x) * k * 1000) / (hi - lo),
				y: ((b[i]!.y - p.y) * k * 1000) / (hi - lo),
			};
		});
	};
	const going = pace(FACE_SPAN);
	const gaitGoing = pace(GAIT_SPAN);
	// (Just back from one, how quick he goes and the way he goes still taken
	// over the run back as well.)
	const signals = signalsAt(tl, t, FACE_SPAN / 2);
	// The jump ball: the third holds it out between the two of them, then
	// throws it up.
	const beat = beatAt(tl, t);
	const toss =
		beat?.type === "jumpBall" ? nextFx(tl, beat.preStart, "toss") : undefined;
	const handed = handingIn(tl, t);
	// (By the table over a break - or, the game over, off by the corner.)
	const tableBall = breakBallAt(tl, t);
	const breakBall = tableBall ?? officialBallAt(tl, t, atLastOfficial);
	const breakPlace =
		tableBall || !breakBall
			? BREAK_OFFICIALS[2]
			: lastOfficials(breakBall.at.x > COURT_W / 2)[2];
	const breakHand = breakBall
		? handing(
				tl,
				t,
				(q) =>
					!("pid" in q) && (tableBall ? atBreakOfficial : atLastOfficial)(q),
			)
		: undefined;
	const ftTeam =
		beat?.type === "ft" || beat?.type === "missFt"
			? offenseAt(tl, t)
			: undefined;
	const ftAt = ftTeam === undefined ? undefined : ftOfficialBall(ftTeam);
	const ftBall = ftAt
		? officialBallAt(tl, t, (q) => Math.hypot(q.x - ftAt.x, q.y - ftAt.y) < 0.6)
		: undefined;
	// (The one who passed it in: the nearest of them to where he stood.)
	const passed = handed || ftTeam === undefined ? 0 : passedIn(tl, t);
	const passer =
		passed > 0
			? at.reduce(
					(best, p, i) =>
						dist(p, ftAdminAt(ftTeam!)) < dist(at[best]!, ftAdminAt(ftTeam!))
							? i
							: best,
					0,
				)
			: -1;
	return refs.map((m, i) => {
		let p = at[i]!;
		const gx = going[i]!.x;
		const gy = going[i]!.y;
		// Stood, walking or running by how quick he goes over that moment
		// too, and between two of them, the one eased into the other.
		const gaitPhase = (a: AnimName) =>
			a === "run"
				? (t / 1000) * 1.6
				: a === "walk"
					? (t / 1000) * 1.1
					: loopPhase(a, t, i * 0.37);
		const gait = gaitOf(Math.hypot(gaitGoing[i]!.x, gaitGoing[i]!.y));
		let anim = gait.anim;
		let phase = gaitPhase(anim);
		let gaitFrom: Blend | undefined = gait.from
			? {
					anim: gait.from.anim,
					phase: gaitPhase(gait.from.anim),
					w: gait.from.w,
					paced: true,
				}
			: undefined;
		// (The ball in his own hands, or going right by him: facing us.)
		const seen = ballBearing(tl, t, p);
		const toBall = seen
			? turnToward(FACING_US, seen.yaw, seen.near)
			: yawTo(p, ball);
		let yaw = turnToward(
			toBall,
			Math.atan2(gy, gx),
			smooth01(
				(Math.hypot(gx, gy) - FACE_RUN_FROM) / (FACE_RUN_TO - FACE_RUN_FROM),
			),
		);
		let watching = true;
		// (Doing something of his own the play has him do.)
		let busy = false;
		// The ball in his hands, if it is (0 to 1).
		let holds = 0;
		// (Right there to have it in his hands - not a step off it - as it
		// comes to him and while it is his: `w` of the way from where he
		// would be, as near as he is to there.)
		const toHold = (b: OfficialBall, from: Pt) => {
			const there = holdingAt(m, b.at, yaw);
			const w = b.w * smooth01((2.5 - dist(from, there)) / 1.5);
			p = lerp(p, there, w);
			if (w > 0.5) {
				holds = b.has;
				if (lift) {
					lift.dz = (reachOf(m).u - b.at.z) * b.has;
				}
			}
		};
		if (ftTeam !== undefined) {
			// The one with the ball at the line: facing the shooter (come
			// round to as he gets there).
			const d = dist(p, ftAdminAt(ftTeam));
			yaw = turnToward(
				yaw,
				yawTo(p, spot(ftTeam, FT_SHOOTER_DEPTH, 25)),
				smooth01((1.6 - d) / 0.8),
			);
			if (ftBall && d < 2.5) {
				toHold(ftBall, p);
			}
			if (handed && d < 0.8) {
				({ anim, phase } = handed);
				gaitFrom = undefined;
				watching = false;
				busy = true;
			} else if (i === passer && d < 2.5) {
				// (Through with the bounce pass: out of it over a moment.)
				gaitFrom = over(gaitFrom, {
					anim: "passBounce",
					phase: (PASS_OUT + PASS_WIND) / 300,
					w: passed,
				});
				busy = true;
			}
		}
		if (breakBall && i === 2) {
			// Stood there with the ball, facing the way it goes back in (or,
			// the game over, the floor).
			const o = breakPlace;
			const d = dist(p, o);
			const B = breakBall.at;
			yaw = turnToward(
				yaw,
				Math.atan2(B.y - o.y, B.x - o.x),
				smooth01((2.5 - d) / 1.5),
			);
			toHold(breakBall, p);
			if (breakHand && d < 0.8) {
				({ anim, phase } = breakHand);
				gaitFrom = undefined;
				watching = false;
				busy = true;
			}
		}
		if (
			toss &&
			i === TOSSER &&
			t < toss.t + 600 &&
			dist(p, TOSS) < 0.6 &&
			(t >= toss.t || tossBallIn(tl, t))
		) {
			anim = "toss";
			gaitFrom = undefined;
			phase = t < toss.t ? 0 : (t - toss.t) / 600;
			yaw = TOSS_FACING;
			watching = false;
			busy = true;
		} else if (
			toss &&
			i === TOSSER &&
			t >= toss.t &&
			t < toss.t + TOSS_BACK_MS
		) {
			const back = smooth01((toss.t + TOSS_BACK_MS - t) / TOSS_TURN_MS);
			yaw = turnToward(yaw, yawTo(p, { x: COURT_W / 2, y: COURT_H / 2 }), back);
			// (Out of the toss, his arm coming down; into his walk as he turns.)
			const thrown = 1 - smooth01((t - toss.t - TOSS_ARM) / TOSS_TURN_MS);
			gaitFrom =
				thrown > 0
					? { anim: "toss", phase: Math.min(1, (t - toss.t) / 600), w: thrown }
					: { anim, phase, w: 1 - back, paced: true };
			anim = "backWalk";
			phase = loopPhase(anim, t, i * 0.37);
		}
		const ends = signals[i] && signals[i].moves.at(-1)!.t1 + signals[i].back;
		const signal =
			ends !== undefined && (t < ends || !busy) ? signals[i] : undefined;
		if (signal) {
			const move = signal.moves.find((s) => t >= s.t0 && t < s.t1);
			const live = p;
			const liveAt = (when: number) =>
				when === t ? live : refPlaces(tl, when).at[i]!;
			p = signalPos(signal, t, liveAt);
			// (The last of it he came round from: the move before, or as he
			// faced before it.)
			const done = signal.moves.filter((s) => s.t1 <= t).at(-1);
			// How he was at the end of a move: its last frame.
			const endOf = (s: Signal["moves"][number]): Blend => ({
				anim: s.anim,
				phase:
					ANIMS[s.anim].kind === "act" ? 1 : loopPhase(s.anim, s.t1 - s.t0, 0),
				w: 1,
			});
			if (move) {
				anim = move.anim;
				const a = ANIMS[anim];
				phase =
					a.kind === "act"
						? (t - move.t0) / (move.t1 - move.t0)
						: loopPhase(anim, t - move.t0, 0);
				const chained = done && done.t1 >= move.t0 - 1;
				// (Straight on from another call's signal - a three's arm up
				// as it goes in, say: round from how that left him, not from
				// how the play would have him.)
				const prior =
					!chained &&
					depth < 2 &&
					t - move.t0 < Math.max(SIGNAL_TURN, SIGNAL_EASE) &&
					signalsAt(tl, move.t0 - 16)[i]?.t0 !== signal.t0 &&
					signalsAt(tl, move.t0 - 16)[i] !== undefined
						? refStates(
								tl,
								move.t0 - 16,
								refs,
								ballSpot(tl, move.t0 - 16),
								depth + 1,
							)[i]
						: undefined;
				// (Run in to make it: round from the way he ran.)
				const ran =
					signal.from && move === signal.moves[0]
						? Math.atan2(
								signal.still.y - signal.from.y,
								signal.still.x - signal.from.x,
							)
						: undefined;
				yaw = turnToward(
					chained ? done.yaw : (ran ?? prior?.yaw ?? yaw),
					move.yaw,
					smooth01((t - move.t0) / SIGNAL_TURN),
				);
				// Into it from the move before, or from his stride as he
				// pulled up to make it - over a moment, not in a frame.
				const w = 1 - smooth01((t - move.t0) / SIGNAL_EASE);
				gaitFrom =
					w <= 0
						? undefined
						: chained
							? { ...endOf(done), w }
							: prior
								? { anim: prior.anim, phase: prior.phase, w }
								: {
										anim: gait.anim,
										phase: gaitPhase(gait.anim),
										w,
										...(gaitFrom ? { from: gaitFrom } : {}),
									};
			} else {
				// Running back - or walking, or stood, as quick as he goes -
				// the way he goes, and as he gets there, round to the way he
				// would face there; out of the last move over a moment.
				const a = signalPos(signal, t - GAIT_SPAN / 2, liveAt);
				const b = signalPos(signal, t + GAIT_SPAN / 2, liveAt);
				const speed = (dist(a, b) * 1000) / GAIT_SPAN;
				const back = gaitOf(speed);
				anim = back.anim;
				phase = gaitPhase(anim);
				const easing: Blend | undefined = back.from
					? {
							anim: back.from.anim,
							phase: gaitPhase(back.from.anim),
							w: back.from.w,
							paced: true,
						}
					: undefined;
				const out = done ? 1 - smooth01((t - done.t1) / SIGNAL_EASE) : 0;
				gaitFrom =
					out > 0 && done ? over(easing, { ...endOf(done), w: out }) : easing;
				// (Which way round he comes, about to face the other way - into
				// the play from running back to his place in it: the same
				// way all through, never one way one frame and the other the
				// next as the two come to face away from each other.)
				const end = signal.moves.at(-1)!.t1 + signal.back;
				const home = liveAt(end);
				const leg = viaCorner(signal.still, home);
				const into =
					Math.atan2(
						home.y - (dist(leg, home) > 0.01 ? leg : signal.still).y,
						home.x - (dist(leg, home) > 0.01 ? leg : signal.still).x,
					) - yawTo(home, ballSpot(tl, end));
				// (The way he goes over the longer moment, as he faces in
				// the play: round a corner of the floor, not swung round it.)
				const fa = signalPos(signal, t - FACE_SPAN / 2, liveAt);
				const fb = signalPos(signal, t + FACE_SPAN / 2, liveAt);
				// (By how quick he goes over that longer moment too: pulling up
				// sharp, round from the way he ran to the play as he slows - not
				// in the frame or two he stops in.)
				const faceSpeed = (dist(fa, fb) * 1000) / FACE_SPAN;
				const going = turnRound(
					yaw,
					dist(fa, fb) > 1e-3
						? Math.atan2(fb.y - fa.y, fb.x - fa.x)
						: Math.atan2(b.y - a.y, b.x - a.x),
					smooth01(
						(faceSpeed - GAIT_BANDS[0]![2]) /
							(GAIT_BANDS[0]![3] - GAIT_BANDS[0]![2]),
					),
					into,
				);
				// (Round the way he will be going once he is round - not the
				// short way each frame, which, turning right about, is one way
				// one frame and the other the next.)
				const from = done ? done.yaw : yaw;
				const round = (done ? done.t1 : signal.t0) + SIGNAL_TURN;
				const ra = signalPos(signal, round - GAIT_SPAN / 2, liveAt);
				const rb = signalPos(signal, round + GAIT_SPAN / 2, liveAt);
				// (Only if he is off somewhere by then: stood, an inch of drift
				// is no way round - the short way, not right round the long.)
				const off = (dist(ra, rb) * 1000) / GAIT_SPAN >= GAIT_BANDS[0]![2];
				const toward = turnRound(
					from,
					going,
					smooth01((t - (done ? done.t1 : signal.t0)) / SIGNAL_TURN),
					off ? Math.atan2(rb.y - ra.y, rb.x - ra.x) - from : 0,
				);
				yaw = turnRound(yaw, toward, smooth01((end - t) / SIGNAL_TURN), into);
				// Running in to make it: the way he runs, round from how he
				// was as he set off - another signal he was making, say - and
				// out of it over a moment.
				if (signal.from && t < signal.moves[0]!.t0) {
					const since = t - signal.t0;
					const prior =
						depth < 2 &&
						since < Math.max(SIGNAL_TURN, SIGNAL_EASE) &&
						signalsAt(tl, signal.t0 - 16)[i] !== undefined
							? refStates(
									tl,
									signal.t0 - 16,
									refs,
									ballSpot(tl, signal.t0 - 16),
									depth + 1,
								)[i]
							: undefined;
					yaw = turnToward(
						prior?.yaw ?? yaw,
						Math.atan2(
							signal.still.y - signal.from.y,
							signal.still.x - signal.from.x,
						),
						smooth01(since / SIGNAL_TURN),
					);
					const w = 1 - smooth01(since / SIGNAL_EASE);
					if (prior && w > 0) {
						gaitFrom = over(gaitFrom, {
							anim: prior.anim,
							phase: prior.phase,
							w,
						});
					}
				}
			}
			watching = !move;
		}
		// His head turned to keep the ball in sight, as far as a neck goes.
		let rel = (toBall - yaw) % (Math.PI * 2);
		rel -= Math.round(rel / (Math.PI * 2)) * Math.PI * 2;
		const a = (Math.abs(rel) * 180) / Math.PI;
		const look = watching
			? Math.sign(rel) *
				Math.min(a, LOOK_MOST) *
				(a <= LOOK_BACK ? 1 : Math.max(0, (180 - a) / (180 - LOOK_BACK)))
			: 0;

		return {
			pid: m.pid,
			team: 0,
			shown: true,
			x: p.x,
			y: p.y,
			z: 0,
			yaw,
			anim,
			phase,
			moving: anim === "run" || anim === "walk",
			...(holds > 0.5 ? { holding: true } : {}),
			...(Math.abs(look) > 0.5 ? { look } : {}),
			...(gaitFrom ? { from: gaitFrom } : {}),
		};
	});
};

// ---- the coaches --------------------------------------------------------------

// He paces his box - a few steps to a new spot every few seconds - and
// stands there arms folded, bent over watching, or calling something out.
// His team's big plays get a clap; a call against them, sometimes, arms out
// in disbelief. Over a break he is in the huddle.
const PACE_MS = 6500;
const COACH_Y = -2.7;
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
	const home = benchX(team);
	const spotOf = (j: number) => ({
		x: home + (unit(j, team * 97 + 13) - 0.5) * 11,
		y: COACH_Y,
	});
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
			phase: (t / 1000) * 0.85,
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
	const back = Math.max(j * PACE_MS + walkMs, t - COACH_EASE);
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
					phase: ((j * PACE_MS + walkMs) / 1000) * 0.85,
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
	const u = team === 0 ? 1 : -1;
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
	const facing = team === 0 ? 0 : Math.PI;
	const walking = (A: Pt, B: Pt, a: number, b: number): PlayerState => {
		const p = lerp(A, B, Math.min(1, (t - a) / Math.max(1, b - a)));
		return {
			...base,
			x: p.x,
			y: p.y,
			yaw: Math.atan2(B.y - A.y, B.x - A.x),
			anim: "walk",
			phase: (t / 1000) * 0.85,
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
		return eased(walking(P, at, t0, there), t - t0, {
			anim: was.anim,
			phase: was.phase,
			w: 1,
		});
	}
	// (Out of the stride he stopped in at `end`.)
	const outOfWalk = (end: number): Blend => ({
		anim: "walk",
		phase: (end / 1000) * 0.85,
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
		return eased(walking(at, off, done, gone), t - done, {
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
	const up =
		look && look.kind !== "tip"
			? 0
			: smooth01((PHOTO_AT + PHOTO_BAND / 2 - depth) / PHOTO_BAND);
	const anim: AnimName = up > 0 ? "kneelShoot" : "kneelLap";
	return {
		pid: m.pid,
		team: m.team,
		shown: true,
		x: at.x,
		y: at.y,
		z: 0,
		yaw: yawTo(at, goal),
		anim,
		phase: loopPhase(anim, t, m.pid * 0.31),
		moving: false,
		...(up > 0 && up < 1
			? {
					from: {
						anim: "kneelLap",
						phase: loopPhase("kneelLap", t, m.pid * 0.31),
						w: 1 - up,
					},
				}
			: {}),
	};
};

// The pre-game show: the two on air turned to their camera, it on them.
const mediaState = (m: CrewMember, t: number): PlayerState => {
	const k = -51 - m.pid;
	const at = m.spot!;
	const cam = MEDIA[2]!.at;
	const anim = MEDIA[k]!.anim;
	return {
		pid: m.pid,
		team: m.team,
		shown: true,
		x: at.x,
		y: at.y,
		z: 0,
		yaw:
			anim === "shootStand"
				? yawTo(at, { x: (MEDIA[0]!.at.x + MEDIA[1]!.at.x) / 2, y: 3.2 })
				: yawTo(at, cam),
		anim,
		phase: loopPhase(anim, t, m.pid * 0.37),
		moving: false,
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
	team === 0 ? BENCH_SEATS - 1 - j : j;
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
	const pose = benchLife(tl, m.pid, m.team, chair, t, t, sat);
	return {
		pid: m.pid,
		team: m.team,
		shown: true,
		z: 0,
		x: at.x,
		y: at.y,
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
				: seatSpot(m.team, assistantChair(m.team, j - 1));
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
	// How far to draw the ball up or down off where the play has it: in an
	// official's hands, at the height his own hands have it.
	ballLift: number;
} => {
	const ball = ballSpot(tl, t);
	const states: PlayerState[] = [];
	const refs = crew.filter((m) => m.role === "ref");
	const lift = { dz: 0 };
	if (refs.length > 0) {
		states.push(...refStates(tl, t, refs, ball, 0, lift));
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
						: assistantState(tl, at, m, crew),
				)
			: undefined;
		if (lined) {
			if (lined.shown) {
				states.push(lined);
			}
		} else if (m.role === "coach") {
			states.push(coachState(tl, t, m, ball));
		} else if (m.role === "assistant") {
			states.push(assistantState(tl, t, m, crew));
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
	return { states, flashes, ballLift: lift.dz };
};
