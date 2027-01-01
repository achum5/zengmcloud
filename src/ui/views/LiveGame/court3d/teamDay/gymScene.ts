import {
	canvasHere,
	type PicCanvas,
	type PicPen,
	makeCanvas,
	pen2d,
} from "../canvases.ts";
import { schoolCourtColors } from "../../../../../common/courtMarks.ts";
import type { TeamDay } from "../../../../../common/teamDay.ts";
import type { CourtStyle } from "../../../../../common/types.ts";
import { makeCourtRng } from "../../courtRng.ts";
import { crewBody } from "../crew.ts";
import { BASKETS, filmed, seenOf } from "../camerawork.ts";
import { castState, shotOf } from "../draftStage.ts";
import { BALL_R, COURT_H, COURT_W } from "../geometry.ts";
import { withBody, type PlayerState } from "../evaluate.ts";
import { lightness, shade } from "../colors.ts";
import type { Look } from "../dress.ts";
import { stageDrills, WARMUP_MS, warmupAt, type Drill } from "../pregame.ts";
import {
	bodyOf,
	poseAt,
	skeleton,
	type AnimName,
	type Body,
} from "../poses.ts";
import { paintBoard } from "./lockerScene.ts";
import type { Hall, Room, RoomLook, RoomSpot, RoomStyle } from "./room.ts";
import { practiceDress, type ShootTeam } from "./shootaroundScene.ts";
import {
	across,
	byDark,
	coachesOf,
	DAY_LOOP,
	DAY_MS,
	emptyTimeline,
	hex,
	logoSquare,
	loopBeats,
	muted,
	saturation,
	worthOf,
	vividOf,
	type Placed,
	type Staged,
	type Take,
} from "./stageKit.ts";

// THE TEAM AT PRACTICE, IN ITS OWN GYM (see gym.py for the hall,
// TeamDayStage.tsx for the page): a long white hall under open trusses and
// rows of lamps, a band of windows high along both sides, its walls padded
// in the team's color to over a man's head, its own court laid on the
// floor - polished: the lamps and the windows show in it - and the game's
// baskets stood on it. Half of them at each basket in their practice gear,
// an assistant under each rim feeding them (the warm-ups' own drills: see
// pregame.ts), the head coach at the sideline, whoever is hurt sat watching
// on the chairs along it. In the offseason a few of them and an assistant
// or two; the season over, nobody, and its lamps off.

// THE HALL'S OWN (see gym.py MATS).
export const hallOf = (a: number[]): Hall => ({
	box: [a[0]!, a[1]!, a[2]!, a[3]!],
	pad: a[5]!,
	windows: [a[6]!, a[7]!],
	// (The columns its trusses stand on: gym.py TRUSS_X.)
	posts: [a[0]! + 6, 12, 0.35],
	lamps: {
		x: a[8]!,
		y: a[9]!,
		dx: a[10]!,
		dy: a[11]!,
		hx: a[12]!,
		hy: a[13]!,
		z: a[14]!,
		nx: a[15]!,
		ny: a[16]!,
	},
});
export const GYM_STYLE: RoomStyle = {
	albedo: {
		floor: "#c79f66",
		pad: "#1b2433",
		padTrim: "#0f1012",
		wall: "#e6e5e0",
		office: "#dcdad3",
		carpet: "#55585e",
		desk: "#a98058",
		machine: "#1d1f23",
		panel: "#d9d7d0",
		seam: "#9a9993",
		steel: "#e9e9e6",
		deck: "#d2d2ce",
		duct: "#b4b8bd",
		fixture: "#cfd0d2",
		lightStrip: "#ffffff",
		window: "#ffffff",
		mullion: "#2b2d31",
		glass: "#27323b",
		door: "#3a3d42",
		exitSign: "#000000",
		scoreboard: "#0b0c0e",
		screen: "#08090b",
		plate: "#101114",
		banner: "#d8d8d4",
		wallLogo: "#e6e5e0",
		board: "#f6f6f3",
		chair: "#15161a",
		chairFrame: "#8d9095",
		ball: "#c2622b",
		rack: "#26272b",
		table: "#d6d5d0",
		cooler: "#e8701e",
		towel: "#f1f0ec",
		rim: "#d2491f",
		net: "#f4f4f2",
		speaker: "#141517",
	},
	emit: {
		lightStrip: ["#f6f8ff", 6],
		window: ["#dce9ff", 2.2],
		exitSign: ["#ff3b2f", 2.2],
	},
	lamps: ["lightStrip"],
	logo: ["wallLogo"],
	pic: ["plate", "banner", "board"],
	screen: ["screen"],
	floor: {
		material: "floor",
		hall: hallOf,
		pad: "pad",
		wall: "panel",
		window: "window",
		lamp: "lightStrip",
		roof: "deck",
		wallLight: 0.75,
		roofLight: 0.4,
		// (A satin finish: a mirror any more than this, and sharper, and a
		// team's own floor picture laid on it showed through a haze of the
		// walls and streaks of the lamps - Alex 2026-12-02.)
		gloss: 0.5,
		rough: 0.03,
	},
	exposure: 0.45,
};

// Its spots (see gym.py SPOT_KINDS).
const SPOT_KINDS = ["chair", "coach", "drinks", "board"] as const;
const spotsOf = (room: Room) => {
	const of = (kind: (typeof SPOT_KINDS)[number]) =>
		room.spots.filter((s) => SPOT_KINDS[s.kind] === kind);
	return {
		chairs: of("chair").toSorted((a, b) => a.x - b.x),
		coach: of("coach")[0],
		drinks: of("drinks")[0],
		board: of("board")[0],
	};
};

export type GymPlayer = {
	pid: number;
	pos?: string;
	hurt: boolean;
};
// How many of them are in it: all of them at practice; a few working out,
// in the offseason and over the All-Star break; nobody, the season over.
export type GymDay = "practice" | "workout" | "empty";
export const gymDayOf = (kind: TeamDay["kind"]): GymDay =>
	kind === "seasonOver"
		? "empty"
		: kind === "workouts" || kind === "allStarBreak"
			? "workout"
			: "practice";

// ---- its pictures -----------------------------------------------------------

export const FONT = `"Arial Narrow", "Roboto Condensed", sans-serif`;
// The scoreboard on the wall: nothing on it but a clock stopped and no
// score, lit - or a game's (a scrimmage in it: see gymGame.ts).
export type ScoreShown = {
	home: number;
	guest: number;
	clock: string;
	period: string;
};
const NO_GAME: ScoreShown = { home: 0, guest: 0, clock: "12:00", period: "1" };
export const paintScore = (
	g: PicPen,
	s: { x: number; y: number; w: number; h: number },
	on: boolean,
	shown: ScoreShown = NO_GAME,
) => {
	g.fillStyle = "#050506";
	g.fillRect(s.x, s.y, s.w, s.h);
	if (!on) {
		return;
	}
	g.textBaseline = "middle";
	g.textAlign = "center";
	g.fillStyle = "#e9e9e6";
	g.font = `700 ${Math.round(s.h * 0.1)}px ${FONT}`;
	g.fillText("HOME", s.x + s.w * 0.17, s.y + s.h * 0.2);
	g.fillText("GUEST", s.x + s.w * 0.83, s.y + s.h * 0.2);
	g.fillText("PERIOD", s.x + s.w * 0.5, s.y + s.h * 0.62);
	g.fillStyle = "#ffb52e";
	g.font = `700 ${Math.round(s.h * 0.34)}px ${FONT}`;
	g.fillText(shown.clock, s.x + s.w * 0.5, s.y + s.h * 0.3);
	g.fillStyle = "#ff3b2f";
	g.fillText(String(shown.home), s.x + s.w * 0.17, s.y + s.h * 0.56);
	g.fillText(String(shown.guest), s.x + s.w * 0.83, s.y + s.h * 0.56);
	g.fillStyle = "#ffb52e";
	g.font = `700 ${Math.round(s.h * 0.2)}px ${FONT}`;
	g.fillText(shown.period, s.x + s.w * 0.5, s.y + s.h * 0.82);
};

// Its name along the pads: its logo, and the name in letters spaced wide
// (with no ground, straight on the wall).
export const paintName = (
	g: PicPen,
	s: { x: number; y: number; w: number; h: number },
	team: ShootTeam,
	logo: PicCanvas | undefined,
	ground: string | undefined,
	ink: string,
) => {
	if (ground) {
		g.fillStyle = ground;
		g.fillRect(s.x, s.y, s.w, s.h);
	}
	const name = `${team.region ?? ""} ${team.name ?? ""}`.trim().toUpperCase();
	if (!name) {
		return;
	}
	const size = Math.round(s.h * 0.56);
	g.font = `700 ${size}px ${FONT}`;
	g.textBaseline = "middle";
	g.textAlign = "left";
	const gap = size * 0.16;
	const mark = logo ? s.h * 0.86 : 0;
	const letters = [...name];
	let wide = letters.reduce((w, ch) => w + g.measureText(ch).width + gap, 0);
	const most = s.w * 0.94 - mark * 1.25;
	const k = Math.min(1, most / wide);
	if (k < 1) {
		g.font = `700 ${Math.floor(size * k)}px ${FONT}`;
		wide *= k;
	}
	let x = s.x + (s.w - wide - mark * 1.25) / 2;
	if (logo) {
		const m = mark / Math.max(logo.width, logo.height);
		g.drawImage(
			logo,
			x + (mark - logo.width * m) / 2,
			s.y + (s.h - logo.height * m) / 2,
			logo.width * m,
			logo.height * m,
		);
		x += mark * 1.25;
	}
	g.fillStyle = ink;
	for (const ch of letters) {
		g.fillText(ch, x, s.y + s.h / 2 + 1);
		x += g.measureText(ch).width + gap * k;
	}
};

// A banner hung on the wall for a season it won it all: the year, in its
// colors.
const paintBanner = (
	g: PicPen,
	s: { x: number; y: number; w: number; h: number },
	season: number,
	ground: string,
	trim: string,
	ink: string,
) => {
	g.fillStyle = ground;
	g.fillRect(s.x, s.y, s.w, s.h);
	g.strokeStyle = trim;
	g.lineWidth = Math.max(2, s.w * 0.045);
	const e = g.lineWidth * 1.3;
	g.strokeRect(s.x + e, s.y + e, s.w - e * 2, s.h - e * 2);
	g.fillStyle = ink;
	g.textAlign = "center";
	g.textBaseline = "middle";
	g.font = `700 ${Math.round(s.w * 0.15)}px ${FONT}`;
	g.fillText("CHAMPIONS", s.x + s.w / 2, s.y + s.h * 0.3, s.w * 0.78);
	g.font = `800 ${Math.round(s.w * 0.36)}px ${FONT}`;
	g.fillText(String(season), s.x + s.w / 2, s.y + s.h * 0.56, s.w * 0.8);
};

// THE HALL FOR A TEAM: its pads in its darkest color (charcoal, for a team
// in black or with none dark), a stripe of its brightest along their tops;
// its name along them, its logo up on the end wall; a banner for each
// season it won it all (the last ten of them - none, the wall bare).
export const gymLook = ({
	room,
	team,
	logo,
	titles,
	day,
	seed,
}: {
	room: Room;
	team: ShootTeam;
	logo: PicCanvas | undefined;
	titles: number[];
	day: GymDay;
	seed: string;
}): RoomLook => {
	const dark = byDark(team.colors);
	let pad = dark[0]!;
	if (lightness(pad) < 0.05) {
		pad = "#191a1e";
	} else if (lightness(pad) > 0.4) {
		pad = "#23262d";
	} else {
		pad = hex(shade(muted(pad, 0.12), -0.12));
	}
	const vivid = vividOf(team.colors);
	const trim =
		Math.abs(lightness(vivid) - lightness(pad)) > 0.12 &&
		saturation(vivid) > 0.3
			? vivid
			: "#d9d9d6";
	const won = titles.slice(-10);
	const look: RoomLook = {
		colors: { pad, padTrim: trim, plate: pad },
		// (Daylight, through the windows.)
		cove: "#eef4ff",
		...(day === "empty" ? { lights: 0.07 } : {}),
	};
	// (Each banner a group of the room's, banner i's group i + 1.)
	const nBanners = room.slots.filter((s) => s.kind === "banner").length;
	look.hide = 0;
	for (let i = won.length; i < Math.min(nBanners, 31); i++) {
		look.hide += 2 ** i;
	}
	const square = logoSquare(logo, 512, 0.86);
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
	const main = hex(team.colors?.[0] ?? pad);
	const bannerGround = lightness(main) > 0.75 ? pad : main;
	const bannerInk = lightness(bannerGround) > 0.55 ? "#15161a" : "#f6f6f3";
	const bannerTrim =
		dark.find((c) => Math.abs(lightness(c) - lightness(bannerGround)) > 0.25) ??
		bannerInk;
	for (const s of room.slots) {
		if (s.kind === "screen") {
			paintScore(g, s, day !== "empty");
		} else if (s.kind === "plate") {
			paintName(g, s, team, logo, pad, "#f4f4f1");
		} else if (s.kind === "banner") {
			const season = won[s.index];
			if (season !== undefined) {
				paintBanner(g, s, season, bannerGround, bannerTrim, bannerInk);
			}
		} else if (s.kind === "board") {
			paintBoard(g, s, seed);
		}
	}
	look.pic = pic;
	return look;
};

// ---- who is where ------------------------------------------------------------

// How many shoot at an end, at the most (the rest on their handle), and
// how many of those.
const SHOOTERS = 6;
const HANDLERS = 2;
const GUARD: Record<string, number> = { PG: 0, G: 1, SG: 2 };
// How many are sat watching, at the most; how many work out in the
// offseason.
const SAT = 4;
const WORKOUT = [3, 5] as const;

// Sat in a chair: his hips this high over the top of its seat, a little
// behind its middle.
const HIPS_OVER = 0.23;
const HIPS_BACK = 0.08;
const SIT_LOOPS: [AnimName, number][][] = [
	[
		["sitListen", 14_000],
		["sitTalk", 6000],
		["sitListen", 10_000],
	],
	[
		["planeRest", 16_000],
		["sitListen", 9000],
		["planeRest", 6000],
	],
	[
		["sitTalk", 8000],
		["sitLaugh", 2500],
		["sitListen", 12_000],
	],
	[
		["planePhone", 18_000],
		["sitListen", 9000],
	],
];

const dirOf = (s: RoomSpot) => ({ x: Math.cos(s.angle), y: Math.sin(s.angle) });

export const stageGym = ({
	room,
	players,
	team,
	day,
	seed,
}: {
	room: Room;
	players: GymPlayer[];
	team: ShootTeam;
	day: GymDay;
	seed: string;
}): Staged => {
	const rng = makeCourtRng(`gym|${seed}`);
	const spots = spotsOf(room);
	const hall = hallOf(room.anchors);
	const [X0, X1, , Y1] = hall.box;
	const mid = { x: COURT_W / 2, y: COURT_H / 2 };

	// Who is out there: at practice everybody fit, half at each end - as
	// they come, so each end has its big men and its guards; working out, a
	// few of them at one end (and one or two at the other, if there are
	// enough). Whoever is hurt sat along the side, at practice.
	const mixed = players
		.filter((p) => !p.hurt)
		.map((p) => ({ p, r: rng() }))
		.toSorted((a, b) => a.r - b.r)
		.map(({ p }) => p);
	const few = WORKOUT[0] + Math.floor(rng() * (WORKOUT[1] - WORKOUT[0] + 1));
	const fit =
		day === "empty"
			? []
			: mixed.slice(0, day === "workout" ? few : 2 * (SHOOTERS + HANDLERS));
	const hurt =
		day === "practice" ? players.filter((p) => p.hurt).slice(0, SAT) : [];

	// The head coach as he is at practice; his assistants in T-shirts and
	// shorts, working
	// - one under each rim to a side of the floor, one by the water, one at
	// the board.
	const staff = coachesOf(team, 6, {
		sleeves: "short",
		plain: true,
	}).slice(1);
	const head = coachesOf(team, 0)[0]!;
	const ends: (typeof fit)[] =
		day === "workout"
			? fit.length > 3
				? [fit.slice(0, 3), fit.slice(3)]
				: [fit, []]
			: [fit.filter((_, i) => i % 2 === 0), fit.filter((_, i) => i % 2 === 1)];
	const drills: Drill[] = ([0, 1] as const).flatMap((end) => {
		const mine = ends[end]!;
		if (mine.length === 0) {
			return [];
		}
		const handlers =
			mine.length > 4
				? mine
						.toSorted(
							(a, b) =>
								(GUARD[(a.pos ?? "").toUpperCase()] ?? 9) -
								(GUARD[(b.pos ?? "").toUpperCase()] ?? 9),
						)
						.slice(0, Math.min(HANDLERS, mine.length - 4))
				: [];
		const shooters = mine.filter((p) => !handlers.includes(p));
		return [
			{
				team: end,
				// (One feeding, for three or fewer.)
				feeders:
					shooters.length > 3
						? [-61 - end * 2, -62 - end * 2]
						: [-61 - end * 2],
				shooters: shooters.map((p) => p.pid),
				handlers: handlers.map((p) => p.pid),
			},
		];
	});
	let n = 0;
	for (const ch of seed) {
		n = (n * 31 + ch.charCodeAt(0)) | 0;
	}
	const warm =
		drills.length > 0 ? stageDrills(drills, Math.abs(n) % 100_000) : undefined;
	const feeding = new Set(drills.flatMap((d) => d.feeders));

	// Stood and sat in their places: the head coach at the sideline, watching
	// one end and then the other; the two by the table and the board; the
	// hurt in the chairs, a chair between them.
	const placed: Placed[] = [];
	const coachAt = spots.coach ?? { x: mid.x, y: 1.8, z: 0, angle: 0, kind: 1 };
	if (day === "practice") {
		placed.push({
			pid: head.pid,
			anim: "crossed",
			beats: loopBeats(coachAt, Math.PI / 2, [
				["crossed", 16_000],
				["hips", 7000],
				["crossed", 12_000],
				["talk", 5000],
				["crossed", 9000],
			]),
		});
	}
	if (day !== "empty" && spots.drinks) {
		placed.push({
			pid: -65,
			anim: "hips",
			// (Turned from the table to the floor: watching.)
			beats: loopBeats(spots.drinks, spots.drinks.angle + Math.PI, [
				["hips", 13_000],
				["crossed", 15_000],
				["easy", 8000],
			]),
		});
	}
	if (day === "practice" && spots.board) {
		placed.push({
			pid: -66,
			anim: "easy",
			beats: loopBeats(spots.board, spots.board.angle, [
				["easy", 12_000],
				["hips", 9000],
				["crossed", 10_000],
			]),
		});
	}
	const chairs = spots.chairs;
	const first = Math.max(0, Math.floor((chairs.length - hurt.length * 2) / 2));
	hurt.forEach((p, i) => {
		const chair = chairs[first + i * 2];
		if (!chair) {
			return;
		}
		const d = dirOf(chair);
		const steps = SIT_LOOPS[(i + Math.floor(rng() * 4)) % SIT_LOOPS.length]!;
		placed.push({
			pid: p.pid,
			anim: steps[0]![0],
			beats: loopBeats(
				{ x: chair.x - d.x * HIPS_BACK, y: chair.y - d.y * HIPS_BACK },
				chair.angle,
				steps,
			),
			hips: chair.z + HIPS_OVER,
		});
	});
	const cast = [
		...(day === "practice" ? [head] : []),
		...staff.filter(
			(m) => feeding.has(m.pid) || placed.some((s) => s.pid === m.pid),
		),
	];
	const castBody = new Map(cast.map((m) => [m.pid, crewBody(m)]));

	// (How high each man sat sits: his hips at the seat's, whatever he does
	// in it.)
	const lifts = new Map<number, number>();
	const stateOf = (s: Placed, t: number, body: Body): PlayerState => {
		let z = 0;
		if (s.hips !== undefined) {
			const had = lifts.get(s.pid);
			z =
				had ??
				Math.max(
					-0.2,
					Math.min(0.35, s.hips - skeleton(body, poseAt(s.anim, 0)).pelvis.u),
				);
			lifts.set(s.pid, z);
		}
		return castState(s.pid, s.beats, t % DAY_LOOP, () => z);
	};

	// (Everybody in the drills at a time, worked out once a frame: the men
	// and the coaches under the rims are the same drills'.)
	let kept: { t: number; at: ReturnType<typeof warmupAt> } | undefined;
	const drillsAt = (time: number, bodyFor: (pid: number) => Body) => {
		if (!warm) {
			return { players: [], balls: [] };
		}
		const t = time % WARMUP_MS;
		if (kept?.t !== t) {
			kept = {
				t,
				at: warmupAt(warm, t, (pid) => castBody.get(pid) ?? bodyFor(pid)),
			};
		}
		return kept.at;
	};
	let bodies: ((pid: number) => Body) | undefined;

	// THE CAMERAS, round the loop (as long as the drills, so they start
	// again on a cut) - all of them in the hall, under its lamps: the whole
	// of it from up in a near corner; down at the floor by one basket; from
	// up behind the other; the head coach at the sideline; low along the
	// floor, the lamps in it; whoever is sat watching; the length of it from
	// the side. (Each from wherever nobody is stood in its way - see
	// clearest.) Nobody in it: the hall alone, slowly.
	// (Its near duct - see gym.py - is behind every one of them.)
	const near = Y1 - 13;
	const wide: Take = {
		ms: 12_000,
		cam: across(
			{ x: X0 + 4, y: near, z: 19 },
			{ x: X0 + 14, y: near, z: 18 },
			{ x: mid.x + 2, y: mid.y - 13, z: 5 },
			150,
			140,
		),
	};
	const side: Take = {
		ms: 13_000,
		cam: across(
			{ x: mid.x - 12, y: near + 6, z: 15 },
			{ x: mid.x + 12, y: near + 6, z: 15 },
			{ x: mid.x, y: mid.y - 10, z: 6 },
			118,
			118,
		),
	};
	// (Toward an end somebody is at.)
	const lowAt = (end: 0 | 1) => {
		const s = end === 0 ? 1 : -1;
		return across(
			{ x: mid.x + s * 16, y: COURT_H + 9, z: 2.1 },
			{ x: mid.x + s * 10, y: COURT_H + 9, z: 2.1 },
			{ x: mid.x - s * (mid.x - 16), y: mid.y - 3, z: 6.5 },
			58,
			54,
		);
	};
	const low: Take = {
		ms: 10_000,
		cam: (drills.length > 0 ? drills.map((d) => d.team) : [1, 0])
			.toReversed()
			.map((end) => lowAt(end as 0 | 1)),
	};
	const takes: Take[] =
		day === "empty"
			? [
					{ ...wide, ms: 16_000 },
					{
						ms: 14_000,
						cam: across(
							{ x: mid.x - 10, y: COURT_H + 6, z: 1.9 },
							{ x: mid.x - 4, y: COURT_H + 6, z: 1.9 },
							{ x: COURT_W - 10, y: mid.y - 2, z: 7 },
							64,
							60,
						),
					},
					{
						ms: 14_000,
						cam: across(
							{ x: X1 - 8, y: near, z: 12 },
							{ x: X1 - 8, y: near - 12, z: 12 },
							{ x: 30, y: mid.y - 8, z: 6 },
							110,
							110,
						),
					},
					{ ...side, ms: 16_000 },
				]
			: [
					wide,
					{
						ms: 11_000,
						cam: [
							across(
								{ x: 33, y: COURT_H + 5, z: 5.4 },
								{ x: 28, y: COURT_H + 4, z: 5.2 },
								{ x: 9, y: mid.y - 2, z: 6.2 },
								46,
								42,
							),
							across(
								{ x: 37, y: COURT_H + 9, z: 6 },
								{ x: 32, y: COURT_H + 8, z: 5.8 },
								{ x: 9, y: mid.y - 2, z: 6 },
								50,
								46,
							),
							across(
								{ x: 43, y: COURT_H + 6, z: 5.6 },
								{ x: 38, y: COURT_H + 5, z: 5.4 },
								{ x: 9, y: mid.y - 1, z: 6.2 },
								50,
								46,
							),
							across(
								{ x: 30, y: COURT_H + 14, z: 9 },
								{ x: 25, y: COURT_H + 13, z: 8.6 },
								{ x: 9, y: mid.y - 2, z: 5 },
								52,
								48,
							),
						],
					},
					...(day === "practice"
						? [
								{
									ms: 9000,
									cam: (
										[
											[3.5, 1, 12, 1],
											[-3.5, -1, 12, 1],
											[2.4, 0.8, 8.5, 0.75],
											[-2.4, -0.8, 8.5, 0.75],
										] as const
									).map(([x0, x1, back, k]) =>
										across(
											{ x: coachAt.x + x0, y: coachAt.y + back, z: 5.6 },
											{ x: coachAt.x + x1, y: coachAt.y + back + 0.5, z: 5.5 },
											{ x: coachAt.x, y: coachAt.y, z: 4.4 },
											12 * k,
											10.5 * k,
										),
									),
								},
							]
						: []),
					low,
					// (Only with a second end working.)
					...(drills.length > 1
						? [
								{
									ms: 11_000,
									cam: [
										across(
											{ x: COURT_W + 9, y: COURT_H - 2, z: 13 },
											{ x: COURT_W + 9, y: COURT_H - 12, z: 13 },
											{ x: COURT_W - 22, y: mid.y - 5, z: 5 },
											52,
											52,
										),
										across(
											{ x: COURT_W + 9, y: 2, z: 13 },
											{ x: COURT_W + 9, y: 12, z: 13 },
											{ x: COURT_W - 22, y: mid.y + 5, z: 5 },
											52,
											52,
										),
										across(
											{ x: COURT_W + 13, y: COURT_H + 2, z: 17 },
											{ x: COURT_W + 13, y: COURT_H - 8, z: 17 },
											{ x: COURT_W - 20, y: mid.y - 4, z: 4 },
											56,
											56,
										),
									],
								},
							]
						: []),
					// (Whoever is sat watching, from out on the floor.)
					...(hurt.length > 0
						? [
								{
									ms: 8000,
									cam: [1, -1].map((s) => {
										const c = chairs[first + hurt.length - 1]!;
										return across(
											{ x: c.x + s * 7, y: c.y + 13, z: 4.6 },
											{ x: c.x + s * 4, y: c.y + 13.5, z: 4.5 },
											{ x: c.x, y: c.y, z: 3.6 },
											15,
											13.5,
										);
									}),
								},
							]
						: []),
					side,
				];
	// (Where everybody is at a time: of a usual build till he has been drawn.)
	const anyBody = bodyOf(78, 215);
	const worth = worthOf(cast);
	const cameraAt = filmed(
		takes,
		WARMUP_MS,
		(t) => [
			...(warm
				? warmupAt(
						warm,
						t % WARMUP_MS,
						(pid) => castBody.get(pid) ?? bodies?.(pid) ?? anyBody,
					).players.map((p) =>
						seenOf(
							p,
							castBody.get(p.pid) ?? bodies?.(p.pid) ?? anyBody,
							worth(p.pid),
						),
					)
				: []),
			...placed.map((s) => {
				const body = castBody.get(s.pid) ?? bodies?.(s.pid) ?? anyBody;
				return seenOf(stateOf(s, t, body), body, worth(s.pid));
			}),
		],
		{ ...room, boxes: BASKETS },
	);

	const sat = placed.filter((s) => s.pid >= 0);
	const stood = placed.filter((s) => s.pid < 0);
	const tl = warm ? { ...warm.tl, end: DAY_MS } : emptyTimeline();
	return {
		show: { tl, parts: warm ? warm.parts : [tl] },
		ms: DAY_MS,
		moment: (time, bodyFor) => {
			bodies = bodyFor;
			const { players: all, balls } = drillsAt(time, bodyFor);
			return {
				t: time,
				players: [
					...all.filter((p) => p.pid >= 0),
					...sat.map((s) => {
						const body = bodyFor(s.pid);
						return withBody(stateOf(s, time, body), body);
					}),
				],
				// (Nobody in it: one ball left out on the floor.)
				ball: balls[0] ?? { x: mid.x + 9, y: mid.y + 6, z: BALL_R },
				balls: balls.slice(1),
			};
		},
		aim: (time, narrow) => shotOf(cameraAt(time, narrow)),
		// (Nobody working a game is there for it.)
		crew: () => false,
		cast,
		castAt: (time) => [
			...stood.map((s) => {
				const body = castBody.get(s.pid)!;
				return withBody(stateOf(s, time, body), body);
			}),
			...(bodies
				? drillsAt(time, bodies).players.filter((p) => p.pid < 0)
				: []),
		],
		seated: [...fit, ...hurt].map((p) => p.pid),
	};
};

// WHAT THEY WEAR IN IT: their practice gear (see practiceDress); hurt, sat
// watching, the team's sweats - a hooded top and trousers in its dark
// color.
export const gymDress = (
	pid: number,
	seed: string,
	team: ShootTeam,
	hurt: boolean,
	look: Look,
): Look => {
	const worn = practiceDress(pid, seed, team, look);
	if (!hurt) {
		return worn;
	}
	const dark = byDark(team.colors)[0]!;
	const sweats =
		lightness(dark) < 0.05 || lightness(dark) > 0.4
			? "#24262c"
			: hex(shade(muted(dark, 0.2), -0.1));
	const { chest: _, ...kit } = worn.kit;
	const next: Look = {
		...worn,
		jerseyNumber: "",
		wordmark: "",
		kit: {
			...kit,
			jersey: sweats,
			trim: sweats,
			number: sweats,
			numberEdge: sweats,
			shorts: sweats,
			stripe: sweats,
		},
		outfit: { sleeves: "long", plain: true, trousers: true },
	};
	if (next.gear) {
		next.gear = {
			...next.gear,
			tights: { legs: "RL", color: sweats },
			sock: sweats,
		};
	}
	return next;
};

// A COLLEGE'S FLOOR, for the road gym (see roadGymScene.ts): laid out as a
// college floor (see courtMarks.ts), the school's color in the lane and
// round the edges unless its court has its own; its wood, colors and logo,
// none of an arena floor's pictures (a floor picture has the pro lines in
// it). The team's own gym at home keeps the team's own court.
const PRACTICE_KEEPS = [
	"floor",
	"floorPattern",
	"lines",
	"lineColors",
	"paint",
	"paintTrim",
	"paintCircle",
	"paintTop",
	"insideFloor",
	"centerCircle",
	"apron",
	"apronText",
	"apronFloor",
	"border",
	"railText",
	"railText2",
	"hideRailText",
	"lettering",
	"railSize",
	"logoURL",
] as const satisfies readonly (keyof CourtStyle)[];
export const practiceCourt = (
	court: CourtStyle | undefined,
	colors: readonly string[] | undefined,
): CourtStyle => {
	const out: CourtStyle = { ...schoolCourtColors(colors) };
	for (const k of PRACTICE_KEEPS) {
		if (court?.[k] !== undefined && court[k] !== "") {
			(out as Record<string, unknown>)[k] = court[k];
		}
	}
	// (Lines the lane's own color would be lost on it: white, as on a
	// college floor.)
	if (
		out.lines &&
		out.paint &&
		out.lines.toLowerCase() === out.paint.toLowerCase()
	) {
		delete out.lines;
	}
	return out;
};
