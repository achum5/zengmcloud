import { panAmFloor } from "./court3d/panAm.ts";
import { kohlDedications, kohlLines, motionW } from "./court3d/kohl.ts";
import { blockP, mackeyFloor, mackeyLines } from "./court3d/mackey.ts";
import { RuppFloor } from "./court3d/RuppFloor.tsx";
import { ruppPaths } from "./court3d/ruppMark.ts";
import { novaPath, novaEdges } from "./court3d/phillyMark.ts";
import { gardenMark, gardenLetters } from "./court3d/gardenCourt.ts";
import { FiservFloor } from "./court3d/FiservFloor.tsx";
import { BarnFloor } from "./court3d/BarnFloor.tsx";
import { barnCourt, barnFloorArt, barnMark } from "./court3d/barnCourt.ts";
import {
	useEffect,
	useId,
	useLayoutEffect,
	useMemo,
	useRef,
	useState,
	type CSSProperties,
	type ReactNode,
} from "react";
import { courtRandom, makeCourtRng } from "./courtRng.ts";
import {
	APRON,
	COURT_H,
	COURT_W,
	degToRad,
	MOTION_OFFENSE_SPOTS,
	rand,
	RIM_INSET,
	rimXFor,
	toCourt,
	TRANSITION_OFFENSE_SPOTS,
} from "./courtSpots.ts";
import { useLocal } from "../../util/local.ts";
import { WIDE_END, WIDE_SIDE } from "../courtTemplate.ts";
import { useWideFloor } from "./useWideFloor.ts";
import { useCourtArt } from "./courtArt/useCourtArt.ts";
import type {
	CourtImageAdjust,
	CourtImageSlot,
} from "../../../common/types.ts";
import { pairedAdjust } from "../../../common/courtVersions.ts";
import {
	cornerLength,
	courtMarksFor,
	schoolCourtColors,
} from "../../../common/courtMarks.ts";
import type { CourtArt } from "../../../common/courtArt.ts";
import {
	courtInk,
	courtInkOf,
	type CourtLinePart,
} from "../../../common/courtInks.ts";
import { courtStrips } from "./courtStrips.ts";
import { type BoardLaying, boardColor, boardsOf } from "./floorBoards.ts";
import { schoolSideSid } from "../../../common/college.ts";
import { nextSpinDeg, rimReaction } from "./courtAnimation.ts";
import { bodyRenderOrder } from "./bodyOrder.ts";
import { usePlayerFace } from "../../util/playerFaces.ts";
import { PlayerPicture } from "../../components/PlayerPicture.tsx";

// A full-court live-game graphic (FBGM-field style, but hardwood): team-colored
// rails with the team names behind each baseline, the home team's logo at
// center court (with the championship trophy behind it during the finals), and
// a SCENE for every play. The full 5-on-5 stands on the floor - the players
// involved in the play appear with their FACE, name, and the exact play-by-play
// line, while their eight teammates read as small team-colored jersey-number
// CHIPS (clean, uncluttered, and cheap to move). The ball animates every
// outcome (swish, rim-out, block, steal, turnover...).
//
// Locations are stylized: the sim only knows coarse shot zones (at rim / low
// post / mid-range / three), so spots are synthesized inside the right zone.
// The away team always attacks the LEFT rim, home the RIGHT (fixed for
// readability, like broadcast graphics - real teams swap at halftime).

// Full court in feet: 94 x 50. Rails/aprons extend the viewBox around it.
// (Dimensions and the spot synthesis live in courtSpots.ts - see the imports
// above - so the geometry can be reasoned about without the SVG.)
const RAIL_W = 5; // team-colored strip behind each baseline
const VIEW = `${-RAIL_W} ${-APRON} ${COURT_W + 2 * RAIL_W} ${COURT_H + 2 * APRON}`;

const THREE_R = 23.75;

export { rimXFor, setupBallPath } from "./courtSpots.ts";

export type CourtZone = "atRim" | "lowPost" | "midRange" | "three" | "ft";

export type CourtActor = {
	pid: number;
	name: string;
	// Court coordinates (x along the 94ft length, y across the 50ft width).
	x: number;
	y: number;
	role: "main" | "defender" | "victim" | "in" | "out" | "assist" | "onCourt";
	// Display team (0 = away/left, 1 = home/right). Set for "onCourt" background
	// players so they're colored by their own team rather than the scene's.
	t?: 0 | 1;
};

// THE FINALS AT CENTER COURT, as a finals floor has it: the trophy, 27 ft
// tall, and the home logo in front of it, a dozen feet across - on a floor
// picture, over the picture's own logo painted out (see FINALS_COVER).
const TROPHY_FT = 27;
const FINALS_LOGO_FT = 12;
// (How far round center court a floor picture's own logo is painted out -
// feet, across and up - for a finals game: see coverCenter in
// courtTexture. The court's "cover" sliders size and move it.)
const FINALS_COVER = { rx: 15, ry: 13.5 };

// BIG BASELINE LETTERING (see CourtStyle.railSize), feet: how high, how far
// behind the baseline its middle is - in front of the photographers and the
// basket's base - and each word's place, from the basket out.
const BIG_HIGH = 3.6;
const BIG_DEEP = 2.6;
const BIG_GAP = 3;
const BIG_WORD = 20;
// (The words along the near sideline: how high.)
const SIDE_HIGH = 1.4;
// The stripe between the court and the apron, how wide.
const BORDER = 0.6;

// A court's lines as a drawing's path, one for each of its lines.
const linePaths = (college: boolean) => {
	const out: Partial<Record<CourtLinePart, string>> = {};
	const at = (x: number) => Number(x.toFixed(2));
	for (const { part, pts, closed } of courtStrips(college)) {
		out[part] = `${out[part] ?? ""}M${pts
			.map((p) => `${at(p.x)} ${at(p.y)}`)
			.join("L")}${closed ? "Z" : ""}`;
	}
	return Object.entries(out) as [CourtLinePart, string][];
};
// A capital's height, of its font's size.
const CAPITAL = 0.72;
// (The rest is stained into the wood, the paint over it.)
const isOverPaint = (a: CourtArt) =>
	a.motif === "logo" ||
	a.area === "lane" ||
	a.area === "top" ||
	a.area === "circle" ||
	a.area === "apron";

// THE FLOOR'S LETTERING (see CourtStyle.lettering), named outright - the 3D
// court draws the floor as a picture, where nothing is inherited from the
// page and an unnamed font comes out a book serif.
const SANS = "'Helvetica Neue', Helvetica, Arial, sans-serif";
const LETTERING = {
	block: { fontFamily: SANS, fontWeight: 800 },
	serif: {
		fontFamily: "Georgia, 'Times New Roman', Times, serif",
		fontWeight: 700,
	},
	italic: { fontFamily: SANS, fontWeight: 800, fontStyle: "italic" },
} as const;
// Text too long for its place squeezed to fit it, rather than cut off or run
// off the floor (a guess at its width: bold capitals are about two-thirds
// as wide as they are tall).
const squeezed = (
	text: string,
	fontSize: number,
	spacing: number,
	max: number,
): { textLength?: number; lengthAdjust?: "spacingAndGlyphs" } =>
	text.length * fontSize * 0.66 + Math.max(0, text.length - 1) * spacing > max
		? { textLength: max, lengthAdjust: "spacingAndGlyphs" }
		: {};

export type CourtSceneKind =
	| "attempt"
	| "make"
	| "miss"
	| "block"
	// A textless SETUP beat between possessions: the ball is brought up the floor
	// and the five settle into their set (fast break or half-court, per what's
	// coming) BEFORE the play that follows. This is what stops a possession from
	// teleporting end-to-end - the trip up the court gets its own beat.
	| "advance"
	| "tov"
	| "stl"
	| "reb"
	| "foul"
	| "sub"
	| "jump"
	// A REVERSAL inside a possession that is still developing: the ball is swung
	// to a teammate and the five move with it (see MOTION_OFFENSE_SPOTS). Like
	// "advance" it is textless and consumes no event - it is what the offense
	// does with the seconds the sim actually spent.
	| "swing"
	// The ball squirts across a boundary line and dies there.
	| "oob"
	// Play is stopped (timeout, end of a period, the final buzzer): the ten on
	// the floor collapse into a huddle in front of their own bench and the ball
	// goes dead.
	| "dead"
	| "other";

export type CourtScene = {
	key: number; // increments per scene, retriggers animations
	// Deterministic seed for this play, so the ball's flight jitter is identical
	// on every device (and on every replay) rather than re-rolled per viewer.
	seed?: string;
	kind: CourtSceneKind;
	t: 0 | 1; // display team of the main actor (0 = away/left, 1 = home/right)
	// The shot zone, on a make/miss/block - so the shooter's animation matches the
	// shot (a dunk vs a layup vs a post move vs a jumper vs a set free throw).
	zone?: CourtZone;
	actors: CourtActor[];
	text: ReactNode; // the play-by-play line, shown on the floor
	// A scored basket's running score line (both logos flanking the score),
	// shown centered under the play text.
	score?: ReactNode;
	// Ball flight. For shots: from the attempt spot (ballFrom) to the rim
	// (rimX). For rebounds: from the rim (ballFrom) to the rebounder (ballTo).
	ballFrom?: { x: number; y: number };
	ballTo?: { x: number; y: number };
	rimX?: number;
	// A pass that PRECEDES the play: on an attempt, the ball starts in the
	// passer's hands here and is zipped to the shooter (the "main" actor) just as
	// he arrives at his spot - so the assist reads BEFORE the shot, the way it
	// actually happens. (On a shot-result scene it instead prefixes the flight.)
	passFrom?: { x: number; y: number };
	// The ball-handler's previous spot, so on an attempt the ball comes up the
	// floor WITH him from there instead of beating him to the spot.
	shooterFrom?: { x: number; y: number };
	// How long (ms) the ball-handler takes to glide to his spot, so the ball's
	// arrival (a dribble up, or the catch off a pass) lands exactly when he does.
	arriveMs?: number;
	// How long (ms) THIS scene is on screen, when it differs from the playback
	// interval. The beats that develop a possession share one budget, so a swing
	// is shorter than a play - and the glides it triggers have to be capped to
	// what it actually gets, or bodies are still moving when the next beat fires.
	ms?: number;
};

// A fictional-but-plausible spot for a shot in a zone, oriented toward team
// t's rim. Angles fan out from the rim (90° = straight toward half court).
export const synthShotSpot = (
	t: 0 | 1,
	zone: CourtZone,
): { x: number; y: number } => {
	if (zone === "ft") {
		return toCourt(t, 19, 25 + rand(-0.5, 0.5));
	}

	let r: number;
	let theta: number;
	if (zone === "atRim") {
		r = rand(1, 4);
		theta = rand(25, 155);
	} else if (zone === "lowPost") {
		r = rand(4.5, 10);
		theta = rand(30, 150);
	} else if (zone === "midRange") {
		r = rand(11, 20);
		theta = rand(18, 162);
	} else {
		if (courtRandom() < 0.3) {
			// Corner three: BEHIND the corner line, which sits at y=3 near the top
			// sideline and y=47 near the bottom. Placed in the y<3 / y>47 strip a
			// short way up from the baseline, so the shooter is genuinely outside
			// the arc instead of standing in front of it.
			const nearSide = courtRandom() < 0.5;
			return toCourt(
				t,
				rand(3, 12),
				nearSide ? rand(1.4, 2.7) : rand(47.3, 48.6),
			);
		}
		r = rand(THREE_R + 1, THREE_R + 3.5);
		theta = rand(32, 148);
	}

	// Kept a few feet off every edge so the face centered on this spot (and its
	// name tag) never clips the sideline/baseline.
	const depth = RIM_INSET + r * Math.sin(degToRad(theta));
	const across = 25 + r * Math.cos(degToRad(theta));
	return toCourt(
		t,
		Math.min(43, Math.max(4, depth)),
		Math.min(46, Math.max(4, across)),
	);
};

// A generic spot for non-shot plays (turnovers, fouls...) in team t's
// frontcourt, away from the paint so faces don't sit on the rim.
// (`at`: where it was, when the sim says - [depth, across], as a shot's spot.)
export const synthPlaySpot = (
	t: 0 | 1,
	[depth, across]: readonly [number, number] = [rand(14, 34), rand(8, 42)],
): { x: number; y: number } => toCourt(t, depth, across);

// Rebound spot: right around the rim the shot was at.
export const synthReboundSpot = (rimT: 0 | 1): { x: number; y: number } =>
	toCourt(rimT, rand(3, 9), 25 + rand(-8, 8));

// Subs check in near half court: a well-spaced row so the faces + name tags
// don't cram together, set a little in from the sideline. `y` lets substitutions
// stack the players LEAVING on a top row and the players COMING ON on a lower
// one (see the sub handling), the way a real check-in looks.
export const scorerTableRow = (
	n: number,
	y = 11,
): { x: number; y: number }[] => {
	const gap = Math.min(11, 62 / Math.max(1, n));
	const startX = COURT_W / 2 - ((n - 1) * gap) / 2;
	return Array.from({ length: n }, (_, i) => ({
		x: startX + i * gap,
		y,
	}));
};

// Rank a lineup player by court position so the sorted order fills the formation
// slots guard→wing→big, however the sim labels positions.
const posRank = (pos: string | undefined): number => {
	switch (pos) {
		case "PG":
			return 0;
		case "G":
			return 1;
		case "SG":
			return 2;
		case "GF":
			return 3;
		case "SF":
			return 4;
		case "F":
			return 5;
		case "PF":
			return 6;
		case "FC":
			return 7;
		case "C":
			return 8;
		default:
			return 4;
	}
};

export type LineupPlayer = {
	pid: number;
	name: string;
	pos?: string;
	inGame?: boolean;
};

// A small deterministic offset off a player's formation slot, so the five don't
// stand in a rigid geometric lattice. Seeded by (pid) ALONE - NOT the scene -
// so a player keeps the SAME spot every play and simply holds his ground
// between possessions instead of being reshuffled to a new random spot each
// time (which read as everyone teleporting around). He only moves when the ball
// changes ends or when he's the one featured in the play.
const drift = (pid: number, salt: number): number => {
	const h = Math.sin(pid * 668265 + salt * 97) * 43758.5453;
	return (h - Math.floor(h) - 0.5) * 2.8; // ±1.4 ft
};

// The full on-floor 5-on-5 as background actors at their formation spots.
// Returns ALL ten (the caller drops any who are actors in the current play and
// may promote/nudge others - e.g. the assister, or a defender stepping up to
// contest). `teams` is display order [away, home]; `offenseT` is the display
// team with the ball.
export const buildLineupActors = ({
	teams,
	offenseT,
	transition = false,
	motion = 0,
}: {
	teams: [LineupPlayer[], LineupPlayer[]];
	offenseT: 0 | 1;
	// A fast break: the offense streaks toward the rim (TRANSITION_OFFENSE_SPOTS)
	// and the defense is caught RECOVERING - one man back protecting the rim, the
	// rest trailing the play - instead of a set man-to-man. Turns a steal / defensive
	// board into a real numbers-advantage break instead of another half-court set.
	transition?: boolean;
	// How far into its motion the half-court offense is: 0 is the set they walk
	// into, and each swing of the ball advances it (MOTION_OFFENSE_SPOTS). A
	// break has no phases - it is over before an offense could run anything.
	motion?: number;
}): CourtActor[] => {
	const out: CourtActor[] = [];
	const offSpots = transition
		? TRANSITION_OFFENSE_SPOTS
		: MOTION_OFFENSE_SPOTS[
				Math.min(MOTION_OFFENSE_SPOTS.length - 1, Math.max(0, motion))
			]!;
	for (const t of [0, 1] as const) {
		const isOffense = t === offenseT;
		const onFloor = (teams[t] ?? [])
			.filter((p) => p.inGame)
			.sort((a, b) => posRank(a.pos) - posRank(b.pos))
			.slice(0, offSpots.length);
		for (const [i, p] of onFloor.entries()) {
			const slot = offSpots[i]!;
			let depth: number;
			let across: number;
			if (isOffense) {
				depth = slot.depth;
				across = slot.across;
			} else if (transition) {
				// Recovering defense: the first man sprints back to protect the rim;
				// everyone else trails the break (a higher depth = further from the
				// rim being attacked = behind the streaking offense), pinched middle.
				if (i === 0) {
					depth = 9;
					across = 25 + (slot.across - 25) * 0.3;
				} else {
					depth = Math.min(42, slot.depth + 7);
					across = 25 + (slot.across - 25) * 0.8;
				}
			} else {
				// Half-court man-to-man: shadow the man a step toward the rim, pinched.
				depth = Math.max(4, slot.depth - 4.5);
				across = 25 + (slot.across - 25) * 0.78;
			}
			const { x, y } = toCourt(offenseT, depth, across);
			out.push({
				pid: p.pid,
				name: p.name,
				x: Math.min(90, Math.max(4, x + drift(p.pid, 1))),
				y: Math.min(46, Math.max(4, y + drift(p.pid, 2))),
				role: "onCourt",
				t,
			});
		}
	}
	return out;
};

// Free-throw alignment (depth from the attacked baseline, across the width),
// oriented to the shooting team's rim. Five players line the lane - the taller
// ones nearest the basket for the rebound - with the defense taking the box
// spots (3) and the offense between them (2); the remaining two-a-side wait
// behind the arc, out of the play. Left lane line is at across≈17, right at ≈33.
const FT_DEF_LANE: { depth: number; across: number }[] = [
	{ depth: 7, across: 16.5 }, // left low block (nearest rim)
	{ depth: 7, across: 33.5 }, // right low block
	{ depth: 15, across: 16.5 }, // left high block
];
const FT_OFF_LANE: { depth: number; across: number }[] = [
	{ depth: 11, across: 33.5 }, // right mid block
	{ depth: 11, across: 16.5 }, // left mid block
];
const FT_OFF_BACK: { depth: number; across: number }[] = [
	{ depth: 26, across: 13 },
	{ depth: 26, across: 37 },
];
const FT_DEF_BACK: { depth: number; across: number }[] = [
	{ depth: 31, across: 20 },
	{ depth: 31, across: 30 },
];

// Line the other nine players up for a free throw: the offense (minus the
// shooter) and the defense sorted TALLEST-first (position as the height proxy),
// the biggest bodies taking the lane's rebound spots and the rest waiting behind
// the arc. Oriented to the shooter's rim (offenseT).
export const buildFreeThrowActors = ({
	teams,
	offenseT,
	shooterPid,
}: {
	teams: [LineupPlayer[], LineupPlayer[]];
	offenseT: 0 | 1;
	shooterPid: number;
}): CourtActor[] => {
	const defT: 0 | 1 = offenseT === 0 ? 1 : 0;
	// Tallest first (C/PF before guards), so the bigs get the rebound blocks.
	const byHeight = (arr: LineupPlayer[]) =>
		arr.filter((p) => p.inGame).sort((a, b) => posRank(b.pos) - posRank(a.pos));
	const offense = byHeight(teams[offenseT] ?? [])
		.filter((p) => p.pid !== shooterPid)
		.slice(0, 4);
	const defense = byHeight(teams[defT] ?? []).slice(0, 5);

	const out: CourtActor[] = [];
	const place = (p: LineupPlayer, t: 0 | 1, depth: number, across: number) => {
		const { x, y } = toCourt(offenseT, depth, across);
		out.push({
			pid: p.pid,
			name: p.name,
			x: Math.min(90, Math.max(4, x)),
			y: Math.min(46, Math.max(4, y)),
			role: "onCourt",
			t,
		});
	};
	// Defense: 3 tallest on the lane blocks, the other 2 behind the arc.
	defense.forEach((p, i) => {
		const slot = i < 3 ? FT_DEF_LANE[i]! : FT_DEF_BACK[i - 3]!;
		place(p, defT, slot.depth, slot.across);
	});
	// Offense (minus shooter): 2 tallest on the lane, the other 2 behind the arc.
	offense.forEach((p, i) => {
		const slot = i < 2 ? FT_OFF_LANE[i]! : FT_OFF_BACK[i - 2]!;
		place(p, offenseT, slot.depth, slot.across);
	});
	return out;
};

// Map a play-by-play event type to a shot descriptor, or undefined for
// non-shot events (which the caller handles separately).
export const courtActionFromEventType = (
	type: string,
):
	| { kind: "attempt"; zone: CourtZone }
	| { kind: "result"; zone: CourtZone; made: boolean; blocked?: boolean }
	| undefined => {
	switch (type) {
		case "fgaTipIn":
		case "fgaPutBack":
		case "fgaAtRim":
			return { kind: "attempt", zone: "atRim" };
		case "fgaLowPost":
			return { kind: "attempt", zone: "lowPost" };
		case "fgaMidRange":
			return { kind: "attempt", zone: "midRange" };
		case "fgaTp":
		case "fgaTpFake":
			return { kind: "attempt", zone: "three" };
		case "fgTipIn":
		case "fgTipInAndOne":
		case "fgPutBack":
		case "fgPutBackAndOne":
		case "fgAtRim":
		case "fgAtRimAndOne":
			return { kind: "result", zone: "atRim", made: true };
		case "fgLowPost":
		case "fgLowPostAndOne":
			return { kind: "result", zone: "lowPost", made: true };
		case "fgMidRange":
		case "fgMidRangeAndOne":
			return { kind: "result", zone: "midRange", made: true };
		case "tp":
		case "tpAndOne":
			return { kind: "result", zone: "three", made: true };
		case "missTipIn":
		case "missPutBack":
		case "missAtRim":
			return { kind: "result", zone: "atRim", made: false };
		case "missLowPost":
			return { kind: "result", zone: "lowPost", made: false };
		case "missMidRange":
			return { kind: "result", zone: "midRange", made: false };
		case "missTp":
			return { kind: "result", zone: "three", made: false };
		case "blkAtRim":
		case "blkTipIn":
		case "blkPutBack":
			return { kind: "result", zone: "atRim", made: false, blocked: true };
		case "blkLowPost":
			return { kind: "result", zone: "lowPost", made: false, blocked: true };
		case "blkMidRange":
			return { kind: "result", zone: "midRange", made: false, blocked: true };
		case "blkTp":
			return { kind: "result", zone: "three", made: false, blocked: true };
		case "ft":
			return { kind: "result", zone: "ft", made: true };
		case "missFt":
			return { kind: "result", zone: "ft", made: false };
		default:
			return undefined;
	}
};

export const zoneLabel = (zone: CourtZone): string => {
	switch (zone) {
		case "atRim":
			return "at the rim";
		case "lowPost":
			return "low post";
		case "midRange":
			return "mid-range";
		case "three":
			return "three";
		case "ft":
			return "free throw";
	}
};

export type CourtTeam = {
	tid: number;
	abbrev?: string;
	region?: string;
	name?: string;
	colors?: [string, string, string];
	imgURL?: string;
	court?: import("../../../common/types.ts").CourtStyle;
	// Laid out as a college floor though no school's (a practice gym's: see
	// teamDay/gymScene.ts practiceCourt).
	collegeFloor?: boolean;
	// The school it is, in an exhibition game (see schoolSideSid).
	sid?: number;
};

const FLIGHT_MS = 650;
const OUTCOME_MS = 450;
// The assist pass leg (assister → shooter) shown before an assisted make's
// shot flight: quick and flat, like a real kick-out or entry pass.
const PASS_MS = 340;

// Sizes are in container-query units (cqw = % of the court container width), so
// faces and text scale WITH the court on any screen, mobile included - clamped
// so they never get unreadably small on a phone or huge on a wide monitor.
const FACE_W = "clamp(20px, 3.6cqw, 46px)";
const FACE_H = "clamp(30px, 5.4cqw, 68px)";
const NAME_FONT = "clamp(8px, 1.4cqw, 13px)";

// A background teammate reads as a small team-colored jersey CHIP (a numbered
// disc) rather than a full face: clean, unmistakably "the other four guys", and
// cheap to glide (no facesjs SVG per body). Only the play's actors get faces.
const CHIP_SIZE = "clamp(13px, 2.2cqw, 28px)";
const CHIP_FONT = "clamp(8px, 1.3cqw, 14px)";

// Turn a player's real build into on-court body scale, so a 7-footer visibly
// TOWERS over a 6-foot guard and a bruiser reads BROADER than a wiry scorer.
// Height (inches) drives overall size; weight (lbs) adds width-only girth. Both
// fall back to an average build (1) until the measurements load. Referenced off
// a middle-of-the-roster wing (6'6", 215 lb).
const REF_HGT = 78;
const REF_WEIGHT = 215;
const bodyScale = (
	hgt: number | undefined,
	weight: number | undefined,
): { size: number; girth: number } => ({
	size:
		hgt === undefined
			? 1
			: Math.min(1.2, Math.max(0.85, 1 + ((hgt - REF_HGT) / REF_HGT) * 1.35)),
	girth:
		weight === undefined
			? 1
			: Math.min(
					1.2,
					Math.max(0.86, 1 + ((weight - REF_WEIGHT) / REF_WEIGHT) * 0.55),
				),
});

// A soft ground shadow under a body, so it reads as standing ON the floor
// (a light 3D cue) rather than floating flat on the hardwood.
const GROUND_SHADOW =
	"radial-gradient(ellipse at center, rgba(0,0,0,0.42), rgba(0,0,0,0) 70%)";

// Face-tag animation keyframes, injected once. The resting transform centers
// the whole tag ON its court point (face directly over the shot dot), baked
// into every frame so the animation doesn't fight the positioning.
const REST = "translate(-50%, -50%)";
// The fouled/stripped player gets ROCKED - a bigger, snappier recoil than a
// polite wobble - and the fouler/stripper takes a hard swiping CHOP. These read
// clearly even at the small on-court face size, which the gentle old versions
// did not.
const FACE_ANIM_CSS = `
@keyframes liveCourtShake {
	0%,100% { transform: ${REST} rotate(0deg) scale(1); }
	12% { transform: ${REST} translateX(6px) rotate(13deg) scale(1.08); }
	28% { transform: ${REST} translateX(-6px) rotate(-12deg) scale(1.06); }
	44% { transform: ${REST} translateX(4px) rotate(9deg) scale(1.04); }
	60% { transform: ${REST} translateX(-3px) rotate(-6deg) scale(1.02); }
	78% { transform: ${REST} translateX(2px) rotate(3deg) scale(1.01); }
}
@keyframes liveCourtSwipe {
	0% { transform: ${REST} rotate(0deg) scale(1); }
	35% { transform: ${REST} translateX(-11px) rotate(-27deg) scale(1.1); }
	55% { transform: ${REST} translateX(5px) rotate(12deg) scale(1.04); }
	75% { transform: ${REST} translateX(-2px) rotate(-5deg) scale(1.01); }
	100% { transform: ${REST} rotate(0deg) scale(1); }
}
/* A jump shot: a small gather, rise off the floor (translateY up = airborne),
   hang, then land. translateY is a % of the body's own height, so it scales
   with the court. The body grows a touch at the apex (closer to the camera). */
@keyframes liveCourtJump {
	0% { transform: ${REST} translateY(0) scale(1); }
	18% { transform: ${REST} translateY(6%) scale(0.98); }
	55% { transform: ${REST} translateY(-60%) scale(1.08); }
	78% { transform: ${REST} translateY(-38%) scale(1.05); }
	100% { transform: ${REST} translateY(0) scale(1); }
}
/* A dunk / block elevation: explosive, higher, with a hang and a hard landing. */
@keyframes liveCourtDunk {
	0% { transform: ${REST} translateY(0) scale(1); }
	14% { transform: ${REST} translateY(7%) scale(0.95); }
	48% { transform: ${REST} translateY(-96%) scale(1.15); }
	68% { transform: ${REST} translateY(-74%) scale(1.13); }
	86% { transform: ${REST} translateY(0) scale(1.02); }
	100% { transform: ${REST} translateY(0) scale(1); }
}
/* The feet-shadow shrinks and fades while its owner is in the air, then returns
   as he lands - the ground cue that makes the leap read as real height. */
@keyframes liveCourtJumpShadow {
	0% { transform: translate(-50%, -50%) scale(1); opacity: 1; }
	55% { transform: translate(-50%, -50%) scale(0.55); opacity: 0.45; }
	100% { transform: translate(-50%, -50%) scale(1); opacity: 1; }
}
@keyframes liveCourtDunkShadow {
	0% { transform: translate(-50%, -50%) scale(1); opacity: 1; }
	48% { transform: translate(-50%, -50%) scale(0.4); opacity: 0.35; }
	86% { transform: translate(-50%, -50%) scale(1.08); opacity: 1; }
	100% { transform: translate(-50%, -50%) scale(1); opacity: 1; }
}
/* A layup: a quick gather and a soft, low finish off one foot - barely leaves
   the floor, a lean toward the rim rather than a big leap. */
@keyframes liveCourtLayup {
	0% { transform: ${REST} translateY(0) scale(1); }
	35% { transform: ${REST} translateY(-16%) scale(1.02); }
	60% { transform: ${REST} translateY(-34%) scale(1.05); }
	100% { transform: ${REST} translateY(0) scale(1); }
}
@keyframes liveCourtLayupShadow {
	0% { transform: translate(-50%, -50%) scale(1); opacity: 1; }
	60% { transform: translate(-50%, -50%) scale(0.72); opacity: 0.6; }
	100% { transform: translate(-50%, -50%) scale(1); opacity: 1; }
}
/* A low-post move: back it down, turn, and rise into a short shot/hook - a
   power move with a body pivot, almost no air, NOT a jump shot. */
@keyframes liveCourtPost {
	0% { transform: ${REST} translateY(0) scale(1) rotate(0deg); }
	28% { transform: ${REST} translateY(3%) scale(1.04) rotate(-5deg); }
	58% { transform: ${REST} translateY(-16%) scale(1.06) rotate(4deg); }
	100% { transform: ${REST} translateY(0) scale(1) rotate(0deg); }
}`;

// Glide duration (seconds) for a body moving `dist` feet, CAPPED so it always
// finishes within the current scene interval `sceneMs`. Without the cap a
// cross-court possession swing (the whole team running to the other end) took
// longer than a scene lasts, so players were still sprinting down as the next
// play - the shot - fired, which read as bodies popping in late (or the ball
// beating them there). Capping to a bit under the interval makes the team land
// before the next play, at any playback speed. Exported so the ball can be
// paced to the exact same arrival.
export const glideSeconds = (
	dist: number,
	sceneMs: number | undefined,
): number => {
	const cap = Math.min(0.9, ((sceneMs ?? 1100) / 1000) * 0.82);
	return Math.min(cap, 0.3 + dist * 0.006);
};

// The compositor-friendly placement style for a body on the floor, shared by
// faces and chips. Moved with a translate3d transform (in measured px) rather
// than left/top - animating left/top forces layout+paint every frame for every
// body, which is what made the court chug on mobile. The transform TRANSITIONS,
// so a change of court point reads as a GLIDE whose duration scales with the
// distance moved (a cross-court end swap RUNS the floor, a small cut barely
// moves), capped to the scene interval; background bodies start on small
// deterministic staggered delays so a team flows down-court instead of shifting
// as one rigid block. Previous position is banked in an effect (post-commit),
// so a double render can't zero out the measured distance. Falls back to
// left/top % for the one paint before the container is measured.
const useGlideStyle = (
	actor: CourtActor,
	size: { w: number; h: number } | undefined,
	background: boolean,
	sceneMs: number | undefined,
): CSSProperties => {
	const fx = (actor.x + RAIL_W) / (COURT_W + 2 * RAIL_W);
	const fy = (actor.y + APRON) / (COURT_H + 2 * APRON);
	const prevPos = useRef<{ x: number; y: number } | undefined>(undefined);
	const prev = prevPos.current;
	const moveDist = prev ? Math.hypot(actor.x - prev.x, actor.y - prev.y) : 0;
	useEffect(() => {
		prevPos.current = { x: actor.x, y: actor.y };
	}, [actor.x, actor.y]);
	const glideDur = glideSeconds(moveDist, sceneMs);
	const glideDelay = background
		? (((actor.pid * 2654435761) >>> 0) % 5) * 0.03
		: 0;
	return size
		? {
				left: 0,
				top: 0,
				transform: `translate3d(${fx * size.w}px, ${fy * size.h}px, 0)`,
				transition: `transform ${glideDur}s ease ${glideDelay}s, opacity 0.3s ease`,
				willChange: "transform",
			}
		: {
				left: `${fx * 100}%`,
				top: `${fy * 100}%`,
			};
};

// One body on the floor, centered ON its court point. Two looks, ONE component
// (and ONE element), always keyed by pid at the call site:
//   - a background teammate reads as a small team-colored jersey CHIP;
//   - a player featured in the current play becomes his FACE, with a name tag.
// Because both looks live in the same component and the outer positioning div is
// identical, a teammate who steps into the play (or drops back out of it) keeps
// the SAME element - so he GLIDES from his formation chip to his action face
// (the shooter visibly runs to his spot) instead of one element vanishing and a
// second popping in elsewhere. That single-element identity is what ended the
// old duplicate-face / teleport glitch, and it also avoids tearing down and
// regenerating the facesjs SVG every play. The one-shot shake/swipe recoil
// retriggers via `animKey`: only the inner animated wrapper remounts on a fresh
// foul/steal, so the face keeps gliding on its persistent outer element.
const BodyOnCourt = ({
	actor,
	season,
	lid,
	color,
	background,
	anim,
	animKey,
	nameAbove,
	size,
	sceneMs,
}: {
	actor: CourtActor;
	season: number | undefined;
	lid: number | undefined;
	color: string;
	// A background 5-on-5 teammate (not part of the current play): a jersey chip.
	background: boolean;
	anim?: "shake" | "swipe" | "jump" | "dunk" | "layup" | "post";
	// The current scene key, passed only when `anim` is set, so the recoil
	// animation retriggers on a fresh foul/steal without remounting the face on
	// every ordinary play.
	animKey?: number;
	nameAbove?: boolean;
	// Measured px size of the court container (see LiveCourt's ResizeObserver).
	size: { w: number; h: number } | undefined;
	// Current scene interval (ms), so the glide never outlasts a play.
	sceneMs: number | undefined;
}) => {
	const faceData = usePlayerFace(actor.pid, season, lid);
	const glide = useGlideStyle(actor, size, background, sceneMs);
	// Size this body by the player's real build (once his measurements load).
	const { size: sizeScale, girth } = bodyScale(faceData?.hgt, faceData?.weight);

	if (background) {
		const chip = `calc(${CHIP_SIZE} * ${sizeScale})`;
		return (
			<div
				className="position-absolute"
				data-court-body={actor.pid}
				data-court-role={actor.role}
				data-court-team={actor.t}
				style={{ ...glide, pointerEvents: "none", zIndex: 2 }}
			>
				<div
					style={{
						position: "relative",
						width: chip,
						height: chip,
						transform: REST,
					}}
				>
					{/* A ground shadow under the chip so it stands ON the floor. */}
					<div
						style={{
							position: "absolute",
							left: "50%",
							bottom: "-14%",
							transform: "translateX(-50%)",
							width: "92%",
							height: "32%",
							background: GROUND_SHADOW,
							pointerEvents: "none",
						}}
					/>
					<div
						style={{
							width: "100%",
							height: "100%",
							borderRadius: "50%",
							background: color,
							border: "1px solid rgba(255,255,255,0.7)",
							boxShadow: "0 2px 3px rgba(0,0,0,0.4)",
							color: "#fff",
							display: "flex",
							alignItems: "center",
							justifyContent: "center",
							fontSize: `calc(${CHIP_FONT} * ${sizeScale})`,
							fontWeight: 700,
							lineHeight: 1,
							textShadow: "0 1px 1px rgba(0,0,0,0.45)",
						}}
					>
						{faceData?.jerseyNumber ?? ""}
					</div>
				</div>
			</div>
		);
	}

	const animation =
		anim === "shake"
			? "liveCourtShake 0.62s ease"
			: anim === "swipe"
				? "liveCourtSwipe 0.6s ease"
				: anim === "jump"
					? "liveCourtJump 0.7s ease"
					: anim === "dunk"
						? "liveCourtDunk 0.8s ease"
						: anim === "layup"
							? "liveCourtLayup 0.6s ease"
							: anim === "post"
								? "liveCourtPost 0.7s ease"
								: undefined;
	// A jump/dunk/layup lifts the body off the floor; its feet-shadow shrinks and
	// fades in sync so the leap reads as real height. A post move and shake/swipe
	// stay grounded, so their shadow holds.
	const shadowAnim =
		anim === "jump"
			? "liveCourtJumpShadow 0.7s ease"
			: anim === "dunk"
				? "liveCourtDunkShadow 0.8s ease"
				: anim === "layup"
					? "liveCourtLayupShadow 0.6s ease"
					: undefined;

	const nameTag = (
		<div
			style={{
				position: "absolute",
				left: "50%",
				transform: "translateX(-50%)",
				[nameAbove ? "bottom" : "top"]: "100%",
				background: color,
				color: "#fff",
				borderRadius: 3,
				fontSize: NAME_FONT,
				fontWeight: 600,
				lineHeight: 1.3,
				padding: "0 4px",
				whiteSpace: "nowrap",
				textShadow: "0 1px 1px rgba(0,0,0,0.5)",
				boxShadow: "0 1px 2px rgba(0,0,0,0.4)",
			}}
		>
			{actor.role === "in" ? "▲ " : actor.role === "out" ? "▼ " : ""}
			{actor.name}
		</div>
	);

	// A real player PHOTO is drawn as a clean circular avatar (team-colored ring,
	// head cropped to fill) instead of a raw rectangular headshot floating on the
	// hardwood - the rectangles were the worst of the clutter. A generated
	// facesjs face already reads as a tidy head-and-jersey portrait, so it keeps
	// that shape. Both are sized by the player's real build.

	// The OUTER div only places the point on the court (compositor-friendly
	// translate3d, transitioned for the glide between plays). The INNER div
	// carries the centering REST transform and the one-shot shake/swipe
	// animations (whose keyframes bake REST in), so animating never fights the
	// positioning. That inner div is keyed by the scene so its CSS animation
	// replays each foul/steal; the outer div persists and keeps gliding.
	return (
		<div
			className="position-absolute"
			data-court-body={actor.pid}
			data-court-role={actor.role}
			data-court-team={actor.t}
			style={{
				...glide,
				pointerEvents: "none",
				zIndex: actor.role === "main" ? 5 : 4,
			}}
		>
			{/* Feet shadow on the FLOOR - a sibling of the body (not a child), so when
			    the body leaps (translateY up) the shadow stays down and instead
			    shrinks/fades via shadowAnim. That separation is what reads as real
			    elevation. Keyed so the shadow animation replays on each fresh jump. */}
			<div
				key={anim ? `sh-${animKey}` : "sh-static"}
				style={{
					position: "absolute",
					left: 0,
					top: `calc(${FACE_H} * ${sizeScale} * 0.48)`,
					transform: "translate(-50%, -50%)",
					width: `calc(${FACE_W} * ${sizeScale} * ${girth} * 0.95)`,
					height: `calc(${FACE_H} * ${sizeScale} * 0.14)`,
					background: GROUND_SHADOW,
					borderRadius: "50%",
					pointerEvents: "none",
					animation: shadowAnim,
				}}
			/>
			<div
				key={anim ? `anim-${animKey}` : "static"}
				style={{
					position: "relative",
					// Sized by the player's real build: height grows the whole body,
					// weight adds a little width-only girth. A photo uses the same box
					// as a generated face, so the two look like the same game.
					height: `calc(${FACE_H} * ${sizeScale})`,
					width: `calc(${FACE_W} * ${sizeScale} * ${girth})`,
					transform: REST,
					animation,
					filter: "drop-shadow(0 1px 2px rgba(0,0,0,0.5))",
				}}
			>
				{/* PlayerPicture already handles both: a photo renders as a plain
				    image, a generated face as the usual portrait. Going through it
				    rather than a bespoke branch is what keeps a photo on the court
				    looking like the same player everywhere else in the app. */}
				<PlayerPicture
					face={faceData?.face}
					imgURL={faceData?.imgURL}
					colors={faceData?.colors}
					jersey={faceData?.jersey}
					tid={faceData?.tid}
					season={faceData?.season}
				/>
				{nameTag}
			</div>
		</div>
	);
};

const teamColor = (team: CourtTeam | undefined, i: number, fallback: string) =>
	team?.colors?.[i] ?? fallback;

const LiveCourt = ({
	barnVenue,
	panAmVenue,
	kohlVenue,
	mackeyVenue,
	ruppVenue,
	phillyVenue,
	gardenVenue,
	capitalVenue,
	fedexVenue,
	fiservVenue,
	scene,
	teams,
	finals,
	season,
	sceneMs,
}: {
	barnVenue?: boolean;
	panAmVenue?: boolean;
	kohlVenue?: boolean;
	mackeyVenue?: boolean;
	ruppVenue?: boolean;
	phillyVenue?: boolean;
	gardenVenue?: boolean;
	capitalVenue?: boolean;
	fedexVenue?: boolean;
	fiservVenue?: boolean;
	scene: CourtScene | undefined;
	// Display order: [away (left rim), home (right rim)].
	teams: [CourtTeam | undefined, CourtTeam | undefined];
	finals: boolean;
	season: number | undefined;
	// How long each play stays on screen (playback speed), so a glide never
	// outlasts the play it belongs to.
	sceneMs: number | undefined;
}) => {
	const { lid } = useLocal(["lid"]);

	// The ball is a GROUP now, not a circle: it carries seams and is placed by
	// one transform, so it can spin as it travels.
	const ballRef = useRef<SVGGElement | null>(null);
	const ballShadowRef = useRef<SVGEllipseElement | null>(null);
	const ringRef = useRef<SVGCircleElement | null>(null);
	const burstRef = useRef<SVGGElement | null>(null);
	// A short motion trail behind the ball, so a fast arc reads as a path
	// rather than a dot that jumps.
	const trailRef = useRef<(SVGCircleElement | null)[]>([]);
	// The two rims, so the iron can answer a shot - see rimReact.
	const rimRefs = useRef<(SVGGElement | null)[]>([]);
	// Accumulated ball rotation (degrees) and its last floor position, kept
	// across frames so spin follows distance travelled rather than being
	// re-derived by every caller.
	const spinRef = useRef({ deg: 0, x: 0, y: 0, has: false });
	const rafRef = useRef<number | undefined>(undefined);

	// Measured px size of the court container, so faces can be positioned with a
	// compositor transform (translate3d) instead of layout-triggering left/top.
	// useLayoutEffect measures before first paint; the ResizeObserver keeps it
	// current through resizes/rotations.
	const containerRef = useRef<HTMLDivElement | null>(null);
	const [size, setSize] = useState<{ w: number; h: number } | undefined>(
		undefined,
	);
	useLayoutEffect(() => {
		const el = containerRef.current;
		if (!el) {
			return;
		}
		const measure = () => {
			const w = el.clientWidth;
			const h = el.clientHeight;
			if (w > 0 && h > 0) {
				setSize((prev) =>
					prev && prev.w === w && prev.h === h ? prev : { w, h },
				);
			}
		};
		measure();
		const observer = new ResizeObserver(measure);
		observer.observe(el);
		return () => {
			observer.disconnect();
		};
	}, []);

	const away = teams[0];
	const home = teams[1];
	const awayColor = teamColor(away, 0, "#fd7e14");
	const homeColor = teamColor(home, 0, "#0d6efd");
	const sceneColor = scene?.t === 0 ? awayColor : homeColor;

	// Ball + effect animation, driven imperatively on the SVG nodes (no React
	// re-render per frame).
	useEffect(() => {
		if (!scene) {
			return;
		}
		const ball = ballRef.current;
		const ballShadow = ballShadowRef.current;
		const ring = ringRef.current;
		const burst = burstRef.current;
		if (!ball) {
			return;
		}
		if (rafRef.current !== undefined) {
			cancelAnimationFrame(rafRef.current);
		}
		// Clear any lingering impact burst from a previous scene.
		if (burst) {
			burst.style.opacity = "0";
		}
		// A new scene starts the ball somewhere else entirely, so the trail must
		// not draw a streak between the two, and the spin must not lurch by the
		// jump distance.
		const trailPrev: { x: number; y: number }[] = [];
		spinRef.current.has = false;
		for (const node of trailRef.current) {
			if (node) {
				node.style.opacity = "0";
			}
		}

		const hideBall = () => {
			ball.style.opacity = "0";
			if (ballShadow) {
				ballShadow.style.opacity = "0";
			}
			if (ring) {
				ring.style.opacity = "0";
			}
			for (const node of trailRef.current) {
				if (node) {
					node.style.opacity = "0";
				}
			}
		};

		// Place the ball at a floor point (gx, gy) raised `h` feet into the air:
		// the ball is drawn `h` above its ground spot and swells slightly (closer to
		// the camera), while its shadow stays on the floor at (gx, gy) and shrinks +
		// fades as the ball climbs. The gap between them is what sells height on a
		// flat top-down floor - a real arc instead of a sliding dot. Height is
		// clamped so a high arc near the top sideline never clips out of frame.
		const BALL_R = 0.85;
		// A ball that TRAVELS rotates. Spin is accumulated from the distance
		// covered between frames rather than passed in by each animation, so a
		// dribble, a pass, a shot and a ball skipping out of bounds all get it
		// for free and all get it at the same rate - which is what makes it read
		// as one physical object instead of an effect applied to some plays.
		const placeBall = (gx: number, gy: number, h: number) => {
			const hh = h > 0 ? h : 0;
			const spin = spinRef.current;
			if (spin.has) {
				spin.deg = nextSpinDeg(spin.deg, spin, { x: gx, y: gy });
			}
			spin.x = gx;
			spin.y = gy;
			spin.has = true;

			const scale = 1 + hh * 0.03;
			const by = Math.max(-APRON + 0.3, gy - hh);
			ball.setAttribute(
				"transform",
				`translate(${gx} ${by}) rotate(${spin.deg.toFixed(1)}) scale(${scale.toFixed(3)})`,
			);

			// The trail: a few ghosts of where the ball just was, each older one
			// smaller and fainter. Only worth drawing while it is genuinely moving,
			// so a ball resting in someone's hands does not smear.
			const trail = trailRef.current;
			if (trail.length > 0) {
				const moving = trailPrev.length > 0;
				trailPrev.unshift({ x: gx, y: by });
				if (trailPrev.length > trail.length + 1) {
					trailPrev.pop();
				}
				for (const [i, node] of trail.entries()) {
					const pt = trailPrev[i + 1];
					if (!node) {
						continue;
					}
					const far = pt ? Math.hypot(pt.x - gx, pt.y - by) : 0;
					if (!moving || !pt || far < 0.35) {
						node.style.opacity = "0";
						continue;
					}
					const fade = 1 - i / trail.length;
					node.setAttribute("cx", String(pt.x));
					node.setAttribute("cy", String(pt.y));
					node.setAttribute("r", String(BALL_R * 0.78 * fade));
					node.style.opacity = String(0.3 * fade);
				}
			}

			if (ballShadow) {
				const ss = 1 / (1 + hh * 0.09);
				ballShadow.setAttribute("cx", String(gx));
				ballShadow.setAttribute("cy", String(gy));
				ballShadow.setAttribute("rx", String(BALL_R * 0.95 * ss));
				ballShadow.setAttribute("ry", String(BALL_R * 0.42 * ss));
				ballShadow.style.opacity = String(0.32 * ss);
			}
		};

		// The ball resting LIVE with its handler: a soft dribble bounce (the ball
		// hops a few inches off the floor, shadow pulsing beneath it). Bounded so a
		// paused game isn't running an animation loop forever - after a few seconds
		// the ball just sits in his hands.
		const restDribble = (x: number, y: number) => {
			ball.style.opacity = "1";
			placeBall(x, y, 0.5);
			const restStart = performance.now();
			const loop = (now: number) => {
				const t = (now - restStart) / 1000;
				if (t > 6) {
					placeBall(x, y, 0.35);
					return;
				}
				placeBall(x, y, 0.5 * Math.abs(Math.sin(t * 5.2)));
				rafRef.current = requestAnimationFrame(loop);
			};
			rafRef.current = requestAnimationFrame(loop);
		};

		// Write the rim's answer to the shot for this frame - see rimReaction.
		const rimReact = (t: 0 | 1, made: boolean, p: number) => {
			const g = rimRefs.current[t];
			if (!g) {
				return;
			}
			const rx = rimXFor(t);
			const r = rimReaction(made, p);
			g.style.opacity = String(r.opacity);
			g.setAttribute(
				"transform",
				`translate(${(rx + r.dx).toFixed(2)} ${(25 + r.dy).toFixed(2)}) scale(${r.scale.toFixed(3)})`,
			);
		};

		// Whichever rim was reacting last scene must stop.
		for (const g of rimRefs.current) {
			if (g) {
				g.style.opacity = "0";
			}
		}

		// A beat that sets its own length (a possession's setup/swing beats share
		// one budget) paces its ball to that, not to the playback interval.
		const beatMs = scene.ms ?? sceneMs;

		const main = scene.actors.find((a) => a.role === "main");
		const isShot =
			scene.kind === "make" || scene.kind === "miss" || scene.kind === "block";

		// A setup beat: bring the ball up the floor from the previous end to the
		// handler's spot in the new set, then let it rest live in his hands. The
		// five glide into formation on their own (the body glide), so by the time
		// the actual play fires next beat, everyone is already in position - the
		// possession develops instead of teleporting.
		if (scene.kind === "advance" && scene.ballFrom && scene.ballTo) {
			if (ring) {
				ring.style.opacity = "0";
			}
			const from = scene.ballFrom;
			const to = scene.ballTo;
			ball.style.opacity = "1";
			ball.setAttribute("cx", String(from.x));
			ball.setAttribute("cy", String(from.y));
			// Take most of the beat to bring it up, then settle - paced to the scene
			// so it fills the beat at any speed.
			const bringMs = Math.max(220, (beatMs ?? 1100) * 0.68);
			const start = performance.now();
			const step = (now: number) => {
				const p = Math.min(1, (now - start) / bringMs);
				// Dribble hops on the way up: low, repeated bounces off the floor.
				placeBall(
					from.x + (to.x - from.x) * p,
					from.y + (to.y - from.y) * p,
					0.6 * Math.abs(Math.sin(p * Math.PI * 4)),
				);
				if (p < 1) {
					rafRef.current = requestAnimationFrame(step);
				} else {
					restDribble(to.x, to.y);
				}
			};
			rafRef.current = requestAnimationFrame(step);
			return () => {
				if (rafRef.current !== undefined) {
					cancelAnimationFrame(rafRef.current);
				}
			};
		}

		// A swing: the ball is reversed to a teammate while the possession is still
		// being run. A flat, quick pass - not a dribble up the floor - and it stays
		// live in the new handler's hands, because the possession is not over.
		if (scene.kind === "swing" && scene.ballFrom && scene.ballTo) {
			if (ring) {
				ring.style.opacity = "0";
			}
			const from = scene.ballFrom;
			const to = scene.ballTo;
			ball.style.opacity = "1";
			// Leaves his hands a beat into the beat, so the pass reads as a decision
			// rather than the ball already being in the air when the beat opens.
			const holdMs = Math.max(60, (beatMs ?? 700) * 0.22);
			const passMs = Math.max(160, (beatMs ?? 700) * 0.48);
			const start = performance.now();
			const step = (now: number) => {
				const e = now - start;
				if (e < holdMs) {
					placeBall(from.x, from.y, 0.45 * Math.abs(Math.sin(e / 130)));
					rafRef.current = requestAnimationFrame(step);
					return;
				}
				const p = Math.min(1, (e - holdMs) / passMs);
				placeBall(
					from.x + (to.x - from.x) * p,
					from.y + (to.y - from.y) * p,
					1.5 * Math.sin(Math.PI * p),
				);
				if (p < 1) {
					rafRef.current = requestAnimationFrame(step);
				} else {
					restDribble(to.x, to.y);
				}
			};
			rafRef.current = requestAnimationFrame(step);
			return () => {
				if (rafRef.current !== undefined) {
					cancelAnimationFrame(rafRef.current);
				}
			};
		}

		// Rebound / opening tip: the ball travels from one spot to another (off
		// the rim to the rebounder, or tapped from center back behind the winner).
		if (
			(scene.kind === "reb" || scene.kind === "jump") &&
			scene.ballFrom &&
			scene.ballTo
		) {
			if (ring) {
				ring.style.opacity = "0";
			}
			const from = scene.ballFrom;
			const to = scene.ballTo;
			const isReb = scene.kind === "reb";
			ball.style.opacity = "1";
			const start = performance.now();
			const step = (now: number) => {
				const p = Math.min(1, (now - start) / 520);
				// The board caroms UP off the rim and comes down into his hands: a
				// real hop with air under it, not a dot sliding over.
				placeBall(
					from.x + (to.x - from.x) * p,
					from.y + (to.y - from.y) * p,
					2.6 * Math.sin(Math.PI * p),
				);
				// A rebound STAYS in the rebounder's hands (live ball); a tip fades.
				if (!isReb) {
					ball.style.opacity = p < 0.82 ? "1" : String(1 - (p - 0.82) / 0.18);
				}
				if (p < 1) {
					rafRef.current = requestAnimationFrame(step);
				} else if (isReb) {
					restDribble(to.x, to.y);
				} else {
					hideBall();
				}
			};
			rafRef.current = requestAnimationFrame(step);
			return () => {
				if (rafRef.current !== undefined) {
					cancelAnimationFrame(rafRef.current);
				}
			};
		}

		// A shot being lined up. The ball reaches the shooter exactly as HE does
		// (arriveMs = his glide), so it never beats him to the spot, then stays
		// live in his hands until the result scene takes over the flight.
		if (scene.kind === "attempt" && main) {
			if (ring) {
				ring.style.opacity = "0";
			}
			const to = { x: main.x, y: main.y };
			const arriveMs =
				scene.arriveMs && scene.arriveMs > 0 ? scene.arriveMs : 430;
			ball.style.opacity = "1";
			const start = performance.now();
			const cleanupAttempt = () => {
				if (rafRef.current !== undefined) {
					cancelAnimationFrame(rafRef.current);
				}
			};

			if (scene.passFrom) {
				// A pass sets up the shot: the passer holds it, then zips it to the
				// shooter just as he arrives, so the catch and his arrival line up.
				const from = scene.passFrom;
				const passMs = Math.min(PASS_MS, arriveMs);
				const holdMs = Math.max(0, arriveMs - passMs);
				placeBall(from.x, from.y, 0.4);
				const step = (now: number) => {
					const e = now - start;
					if (e < holdMs) {
						// Passer holds it, dribbling in place.
						placeBall(from.x, from.y, 0.4 * Math.abs(Math.sin(e / 130)));
						rafRef.current = requestAnimationFrame(step);
						return;
					}
					const p = Math.min(1, (e - holdMs) / passMs);
					// A flat, quick pass - a low arc, not a lob.
					placeBall(
						from.x + (to.x - from.x) * p,
						from.y + (to.y - from.y) * p,
						1.6 * Math.sin(Math.PI * p),
					);
					if (p < 1) {
						rafRef.current = requestAnimationFrame(step);
					} else {
						restDribble(to.x, to.y);
					}
				};
				rafRef.current = requestAnimationFrame(step);
				return cleanupAttempt;
			}

			// No pass: the ball comes up the floor WITH the handler from his last
			// spot (falling back to the backcourt if we don't know it), arriving as
			// he does.
			const dir = rimXFor(scene.t) < COURT_W / 2 ? 1 : -1;
			const from = scene.shooterFrom ?? {
				x: Math.min(90, Math.max(4, to.x + dir * 13)),
				y: to.y + (25 - to.y) * 0.4,
			};
			const step = (now: number) => {
				const p = Math.min(1, (now - start) / arriveMs);
				// Dribble hops on the way up the floor.
				placeBall(
					from.x + (to.x - from.x) * p,
					from.y + (to.y - from.y) * p,
					0.7 * Math.abs(Math.sin(p * Math.PI * 3)),
				);
				if (p < 1) {
					rafRef.current = requestAnimationFrame(step);
				} else {
					restDribble(to.x, to.y);
				}
			};
			rafRef.current = requestAnimationFrame(step);
			return cleanupAttempt;
		}

		// Out of bounds: the ball gets away and skips across the nearest line,
		// bouncing lower each time, then dies a step past it. The whole point of
		// the beat is the travel - a ball that simply vanished read as nothing
		// happening at all, which is how this play used to look.
		if (scene.kind === "oob" && scene.ballFrom && scene.ballTo) {
			const from = scene.ballFrom;
			const to = scene.ballTo;
			if (ring) {
				ring.setAttribute("stroke", "#f8f9fa");
				// The pulse marks where it crossed the line, not where it started.
				ring.setAttribute("cx", String(to.x));
				ring.setAttribute("cy", String(from.y < to.y ? COURT_H : 0));
			}
			ball.style.opacity = "1";
			const start = performance.now();
			const step = (now: number) => {
				const p = Math.min(1, (now - start) / 780);
				// Three bounces, each flatter than the last, as it rolls out.
				const hops = Math.abs(Math.sin(p * Math.PI * 3));
				placeBall(
					from.x + (to.x - from.x) * p,
					from.y + (to.y - from.y) * p,
					1.9 * hops * (1 - p * 0.7),
				);
				if (ring) {
					// The line flashes as the ball reaches it, not before.
					const rp = Math.max(0, (p - 0.55) / 0.45);
					ring.setAttribute("r", String(1 + 5 * rp));
					ring.style.opacity = String(0.7 * rp * (1 - rp));
				}
				// Dead the moment it is over the line.
				ball.style.opacity = p < 0.88 ? "1" : String(1 - (p - 0.88) / 0.12);
				if (p < 1) {
					rafRef.current = requestAnimationFrame(step);
				} else {
					hideBall();
				}
			};
			rafRef.current = requestAnimationFrame(step);
			return () => {
				if (rafRef.current !== undefined) {
					cancelAnimationFrame(rafRef.current);
				}
			};
		}

		// Play stopped. The ball is dead - it is handed to an official at the spot
		// and stays there - while the players walk off to their huddles (the body
		// glide moves them; nothing to animate here but the ball settling).
		if (scene.kind === "dead") {
			const at = scene.ballFrom ?? { x: COURT_W / 2, y: COURT_H / 2 };
			if (ring) {
				ring.style.opacity = "0";
			}
			ball.style.opacity = "1";
			const start = performance.now();
			const step = (now: number) => {
				const p = Math.min(1, (now - start) / 520);
				// One last settling bounce, then it just sits.
				placeBall(
					at.x,
					at.y,
					1.2 * Math.abs(Math.sin(p * Math.PI * 2)) * (1 - p),
				);
				if (p < 1) {
					rafRef.current = requestAnimationFrame(step);
				}
			};
			rafRef.current = requestAnimationFrame(step);
			return () => {
				if (rafRef.current !== undefined) {
					cancelAnimationFrame(rafRef.current);
				}
			};
		}

		// Non-shot scenes get punchy, readable feedback (the small pulse-only
		// version read as almost nothing).
		if (!isShot) {
			hideBall();
			const victim = scene.actors.find((a) => a.role === "victim");
			const cleanup = () => {
				if (rafRef.current !== undefined) {
					cancelAnimationFrame(rafRef.current);
				}
			};

			// A steal: the ball is knocked LOOSE from the victim and darts to the
			// stealer, red sparks bursting at the poke, a pulse on the stealer. (The
			// victim's face also recoils via CSS.)
			if (scene.kind === "stl") {
				const from =
					scene.ballFrom ??
					(victim ? { x: victim.x, y: victim.y } : { x: COURT_W / 2, y: 25 });
				const to = scene.ballTo ?? (main ? { x: main.x, y: main.y } : from);
				const pokeDir = to.x >= from.x ? 1 : -1;
				if (ring) {
					ring.setAttribute("stroke", "#dc3545");
					ring.setAttribute("cx", String(main?.x ?? from.x));
					ring.setAttribute("cy", String(main?.y ?? from.y));
				}
				if (burst) {
					burst.style.color = "#f04444";
				}
				ball.style.opacity = "1";
				const start = performance.now();
				const step = (now: number) => {
					const p = Math.min(1, (now - start) / 640);
					let bx: number;
					let by: number;
					let bh: number;
					if (p < 0.32) {
						// Knocked loose: the ball skitters low around the victim.
						const q = p / 0.32;
						bx = from.x + pokeDir * Math.sin(q * Math.PI * 3) * 1.6;
						by = from.y + Math.cos(q * Math.PI * 2.5) * 1.2;
						bh = 0.4 * Math.abs(Math.sin(q * Math.PI * 2));
					} else {
						// Then darts into the stealer's hands on a quick, low skip.
						const q = (p - 0.32) / 0.68;
						bx = from.x + (to.x - from.x) * q;
						by = from.y + (to.y - from.y) * q;
						bh = 1.1 * Math.sin(Math.PI * q);
					}
					// The ball stays LIVE in the stealer's hands (restDribble below).
					ball.style.opacity = "1";
					placeBall(bx, by, bh);
					if (burst) {
						const bp = Math.min(1, p / 0.42);
						burst.setAttribute(
							"transform",
							`translate(${from.x} ${from.y}) scale(${0.5 + 2.3 * bp})`,
						);
						burst.style.opacity = String(0.85 * (1 - bp));
					}
					if (ring) {
						ring.setAttribute("r", String(1.5 + 4 * p));
						ring.style.opacity = String(0.75 * (1 - p));
					}
					if (p < 1) {
						rafRef.current = requestAnimationFrame(step);
					} else {
						if (ring) {
							ring.style.opacity = "0";
						}
						if (burst) {
							burst.style.opacity = "0";
						}
						// The stolen ball stays live in the stealer's hands.
						restDribble(to.x, to.y);
					}
				};
				rafRef.current = requestAnimationFrame(step);
				return cleanup;
			}

			// A foul: an impact burst + pulse at the point of contact between the
			// fouler and the man he hit. (Their faces chop / recoil via CSS.)
			if (scene.kind === "foul") {
				const bx =
					victim && main ? (victim.x + main.x) / 2 : (main?.x ?? COURT_W / 2);
				const by = victim && main ? (victim.y + main.y) / 2 : (main?.y ?? 25);
				if (ring) {
					ring.setAttribute("stroke", "#f59e0b");
					ring.setAttribute("cx", String(bx));
					ring.setAttribute("cy", String(by));
				}
				if (burst) {
					burst.style.color = "#fbbf24";
				}
				const start = performance.now();
				const step = (now: number) => {
					const p = Math.min(1, (now - start) / 520);
					if (burst) {
						burst.setAttribute(
							"transform",
							`translate(${bx} ${by}) scale(${0.4 + 2.9 * p})`,
						);
						burst.style.opacity = String(0.95 * (1 - p));
					}
					if (ring) {
						ring.setAttribute("r", String(1.5 + 5 * p));
						ring.style.opacity = String(0.85 * (1 - p));
					}
					if (p < 1) {
						rafRef.current = requestAnimationFrame(step);
					} else {
						if (ring) {
							ring.style.opacity = "0";
						}
						if (burst) {
							burst.style.opacity = "0";
						}
					}
				};
				rafRef.current = requestAnimationFrame(step);
				return cleanup;
			}

			// A turnover with no steal credited: a quick red pulse at the culprit.
			if (ring && main && scene.kind === "tov") {
				ring.setAttribute("cx", String(main.x));
				ring.setAttribute("cy", String(main.y));
				ring.setAttribute("stroke", "#dc3545");
				const start = performance.now();
				const pulse = (now: number) => {
					const p = Math.min(1, (now - start) / 600);
					ring.setAttribute("r", String(1.5 + 4.5 * p));
					ring.style.opacity = String(0.9 * (1 - p));
					if (p < 1) {
						rafRef.current = requestAnimationFrame(pulse);
					}
				};
				rafRef.current = requestAnimationFrame(pulse);
			}
			return cleanup;
		}

		const from = scene.ballFrom ?? { x: COURT_W / 2, y: COURT_H / 2 };
		const rimX = scene.rimX ?? rimXFor(scene.t);
		const to = { x: rimX, y: COURT_H / 2 };
		const made = scene.kind === "make";
		const blocked = scene.kind === "block";
		// A stream of this scene's own, not the module one: this effect runs after
		// the event handler that seeded it, by which point the next play may
		// already have re-seeded the shared stream.
		const sceneRng = makeCourtRng(scene.seed ?? `k${scene.key}`);
		const sceneRand = (lo: number, hi: number) => lo + sceneRng() * (hi - lo);
		const bounce = {
			x: to.x + sceneRand(-4, 4),
			y: to.y + sceneRand(-6, 6),
		};
		// How high this shot arcs, from how far out it is: a deep jumper is a high,
		// rainbow arc; a close finish barely leaves the floor. This is the height
		// the ball climbs off its shadow mid-flight - the thing that makes a shot
		// look like a shot from above instead of a dot sliding to the rim.
		const shotDist = Math.hypot(to.x - from.x, to.y - from.y);
		const arcPeak = Math.min(7.5, Math.max(3, shotDist * 0.34));
		// A block sends the ball sharply BACKWARD - away from the rim, past the
		// shooter - not just to the side.
		const backward = from.x < to.x ? -1 : 1;
		const swat = {
			x: Math.min(90, Math.max(4, from.x + backward * sceneRand(10, 18))),
			y: Math.min(46, Math.max(4, from.y + sceneRand(-6, 6))),
		};

		if (ring) {
			ring.setAttribute("cx", String(to.x));
			ring.setAttribute("cy", String(to.y));
			ring.setAttribute("stroke", sceneColor);
			ring.style.opacity = "0";
		}
		ball.style.opacity = "1";

		// An assisted make first shows the PASS: a quick, flat zip from the
		// assister to the shooter, then the normal shot flight takes over.
		const passFrom = scene.passFrom;
		const passMs = passFrom && !blocked ? PASS_MS : 0;

		const start = performance.now();
		const step = (now: number) => {
			const rawElapsed = now - start;

			if (passMs > 0 && passFrom && rawElapsed <= passMs) {
				const p = rawElapsed / passMs;
				// A flat, quick feed - a low arc, not a lob.
				placeBall(
					passFrom.x + (from.x - passFrom.x) * p,
					passFrom.y + (from.y - passFrom.y) * p,
					1.5 * Math.sin(Math.PI * p),
				);
				rafRef.current = requestAnimationFrame(step);
				return;
			}

			const elapsed = rawElapsed - passMs;

			if (blocked) {
				const p = Math.min(1, elapsed / FLIGHT_MS);
				if (p < 0.35) {
					// The shot rises off the shooter's hand...
					const q = p / 0.35;
					placeBall(
						from.x + (to.x - from.x) * q * 0.3,
						from.y + (to.y - from.y) * q * 0.3,
						3 * q,
					);
				} else {
					// ...then it's SPIKED down and away, dropping to the floor as it goes.
					const q = (p - 0.35) / 0.65;
					const bx = from.x + (to.x - from.x) * 0.105;
					const by = from.y + (to.y - from.y) * 0.105;
					placeBall(
						bx + (swat.x - bx) * q,
						by + (swat.y - by) * q,
						3 * (1 - q),
					);
					ball.style.opacity = String(1 - 0.7 * q);
				}
				if (p < 1) {
					rafRef.current = requestAnimationFrame(step);
				} else {
					hideBall();
				}
				return;
			}

			if (elapsed <= FLIGHT_MS) {
				// The real arc: the ball climbs off its shadow to a peak mid-flight and
				// drops toward the rim - a genuine trajectory, seen from above.
				const p = elapsed / FLIGHT_MS;
				placeBall(
					from.x + (to.x - from.x) * p,
					from.y + (to.y - from.y) * p,
					arcPeak * Math.sin(Math.PI * p),
				);
				rafRef.current = requestAnimationFrame(step);
				return;
			}

			const p = Math.min(1, (elapsed - FLIGHT_MS) / OUTCOME_MS);
			rimReact(scene.t, made, p);
			if (made) {
				// Swish: drop straight through the rim, ring pulse, shadow gone.
				// Placed by transform like every other frame, so it keeps spinning
				// as it drops through instead of freezing mid-turn.
				const shrink = Math.max(0.06, 1 - p);
				ball.setAttribute(
					"transform",
					`translate(${to.x} ${to.y}) rotate(${spinRef.current.deg.toFixed(1)}) scale(${shrink.toFixed(3)})`,
				);
				ball.style.opacity = String(1 - p * 0.6);
				for (const node of trailRef.current) {
					if (node) {
						node.style.opacity = "0";
					}
				}
				if (ballShadow) {
					ballShadow.style.opacity = String(0.25 * (1 - p));
				}
				if (ring) {
					ring.setAttribute("r", String(1 + 3.5 * p));
					ring.style.opacity = String(0.9 * (1 - p));
				}
			} else {
				// Rim out: carom off the iron and fade, a low bounce as it drops.
				placeBall(
					to.x + (bounce.x - to.x) * p,
					to.y + (bounce.y - to.y) * p,
					1.6 * (1 - p),
				);
				ball.style.opacity = String(1 - 0.8 * p);
			}
			if (p < 1) {
				rafRef.current = requestAnimationFrame(step);
			} else {
				hideBall();
			}
		};
		rafRef.current = requestAnimationFrame(step);

		return () => {
			if (rafRef.current !== undefined) {
				cancelAnimationFrame(rafRef.current);
			}
		};
	}, [scene?.key]);

	// Court styling comes from the home team's custom court (Manage Teams →
	// Court), falling back to a neutral hardwood + the team's colors - a
	// school's in its color in the lane and round the edges, with the college
	// lines (see courtMarks.ts).
	const college = schoolSideSid(home) !== undefined || !!home?.collegeFloor;
	const marks = courtMarksFor(college);
	const marksKey = college ? "college" : "pro";
	// (A school's own floor picture is the whole floor: its lane is whatever
	// the picture has, never painted over in the school's color.)
	const schoolColors =
		college && !home?.court?.floorImageURL
			? schoolCourtColors(home?.colors)
			: undefined;
	const court = schoolColors
		? { ...schoolColors, ...home?.court }
		: home?.court;
	// A picture of the whole floor, laid down as it is (see CourtStyle).
	const floorImageURL = court?.floorImageURL || undefined;
	// (A wide one holds more of the apron: laid out past the frame, which
	// shows what of it fits - see isWideFloor.)
	const floorWide = useWideFloor(floorImageURL);
	const floorEnd = floorWide ? WIDE_END : RAIL_W;
	const floorSide = floorWide ? WIDE_SIDE : APRON;
	const panAm = !!panAmVenue && college && !home?.court && home?.region === "New Mexico State";
	const kohl = !!kohlVenue && college && !home?.court && home?.region === "Wisconsin";
	const mackey = !!mackeyVenue && college && !home?.court && home?.region === "Purdue";
	const rupp = !!ruppVenue && college && !home?.court && home?.region === "Kentucky";
	const nova = !!phillyVenue && college && !home?.court && home?.region === "Villanova";
	const ink = courtInkOf(kohl ? kohlLines : mackey ? mackeyLines : nova ? { lines: "#00205b" } : court);
	const inkKey = JSON.stringify(ink);
	const woodFill = court?.floor || "#c9a165";
	const floorPattern = court?.floorPattern ?? "hardwood";
	const paintColor = panAm ? undefined : kohl ? "#c5050c" : mackey ? "#111" : nova ? undefined : gardenVenue && college && !home?.court
		? "#1d428a"
		: court?.paint || undefined; // undefined = no painted key
	const paintTrim = court?.paintTrim || undefined;
	const insideFloor = court?.insideFloor || undefined;
	const centerCircle = court?.centerCircle || undefined;
	const lettering = court?.lettering ?? "block";
	const letters =
		LETTERING[lettering as keyof typeof LETTERING] ?? LETTERING.block;
	// (Drawn without, till it is in.)
	const artKit = useCourtArt(floorImageURL ? undefined : court) || undefined;
	const art = floorImageURL ? undefined : court?.art;
	const artKey = art ? JSON.stringify(art) : "";
	const railSize = floorImageURL ? undefined : court?.railSize;
	// (The game has no trophy of its own: the court's, or the league's from
	// Real Team Info, filled in for the finals - see homeCourtForGame.)
	const trophyURL = court?.trophyURL || undefined;
	// The finals: the championship trophy at center court, the home logo in
	// front of its base - on a floor picture too, laid over the picture's own
	// center court with the logo drawn again in front of the trophy, so it
	// reads the way a finals floor does (the court page's trophy and logo
	// sliders line the two up over the picture's own logo).
	const floorTrophy = finals && !!trophyURL;
	// (A floor picture has its own center court: outside the finals the team
	// logo goes on it only if asked for.)
	const capital = !!capitalVenue && schoolSideSid(home) !== undefined && !home?.court;
	const johnnies = !!gardenVenue && college && !home?.court && gardenMark(home?.region);
	const hoyas = capital && home?.region === "Georgetown";
	const fedex = !!fedexVenue && schoolSideSid(home) !== undefined && !home?.court;
	const fiserv = !!fiservVenue && schoolSideSid(home) !== undefined && !home?.court;
	const marquette = fiserv && home?.region === "Marquette";
	const barn = barnVenue !== false && barnCourt(home, schoolSideSid(home), season);
	// The built-in Minneapolis team keeps its own logo and team name.
	const barnFloor = barnFloorArt(barnVenue, barn, season, !!home?.court);
	// Both ticket plans show wordmarks about 30 px long (2026–27 scale)
	// beside a 70 px baseline. Keep the editor's full range on custom art.
	const barnLettering = barn && !home?.court;
	const centerLogoURL =
		court?.logoURL ||
		(floorImageURL && !floorTrophy ? undefined : home?.imgURL) ||
		(barn && !floorImageURL && !floorTrophy ? barnMark : undefined);
	const secondaryLogoURL = court?.secondaryLogoURL || undefined;
	const sidelineImageURL = court?.sidelineImageURL || undefined;
	const baselineImageURL = court?.baselineImageURL || undefined;
	const cornerLogoURL = court?.cornerLogoURL || undefined;
	const benchImageURL = court?.benchImageURL || undefined;
	const centerText = court?.centerText || undefined;
	const benchText = court?.benchText || undefined;
	const railImageURL = court?.railImageURL || undefined;
	// Compared by value, not identity: the editor hands back a fresh style
	// object on every keystroke, so depending on court.adjust directly would
	// repaint the floor constantly, and depending on nothing would leave a
	// slider doing nothing at all. It is a handful of numbers.
	const adjustKey = JSON.stringify(court?.adjust ?? null);
	// The league's decals for this game (see CourtDecal) and the court's own
	// version's pictures, laid on at center court and moved from there - one
	// on each half for a pair (see CourtPair).
	const decals = court?.decals;

	// WHERE AN IMAGE ACTUALLY LANDS, once the team has had its say.
	//
	// Each slot below states its designed box; this applies the team's scale,
	// nudge, rotation, opacity and fit on top. Scaling is about the box's
	// CENTER, so making a center-court logo bigger grows it outward from the
	// middle instead of dragging it toward one corner - which is what anyone
	// dragging a size slider expects.
	type Box = {
		x: number;
		y: number;
		width: number;
		height: number;
		opacity: number;
		fit?: "contain" | "fill";
	};
	// (A slot with a copy in each half, or each corner: the copy across
	// center court moved the other way - "toward half court" for both - and
	// turned the other way, as the floor is laid out.)
	const placed = (
		slot: CourtImageSlot,
		box: Box,
		mirror?: { x?: boolean; y?: boolean },
	) => {
		const adjust = court?.adjust?.[slot];
		if (!adjust || !mirror) {
			return placedBy(adjust, box);
		}
		return placedBy(
			{
				...adjust,
				...(mirror.x && adjust.dx !== undefined ? { dx: -adjust.dx } : {}),
				...(mirror.y && adjust.dy !== undefined ? { dy: -adjust.dy } : {}),
				...(!mirror.x !== !mirror.y && adjust.rotate !== undefined
					? { rotate: -adjust.rotate }
					: {}),
			},
			box,
		);
	};
	const placedBy = (adjust: CourtImageAdjust | undefined, box: Box) => {
		const scale = Math.min(Math.max(adjust?.scale ?? 1, 0.1), 6);
		const cx = box.x + box.width / 2 + (adjust?.dx ?? 0);
		const cy = box.y + box.height / 2 + (adjust?.dy ?? 0);
		const width = box.width * scale;
		const height = box.height * scale;
		const rotate = adjust?.rotate ?? 0;
		const fit = adjust?.fit ?? box.fit ?? "contain";
		return {
			x: cx - width / 2,
			y: cy - height / 2,
			width,
			height,
			opacity: Math.min(Math.max(adjust?.opacity ?? box.opacity, 0), 1),
			preserveAspectRatio: fit === "fill" ? "none" : "xMidYMid meet",
			transform: rotate ? `rotate(${rotate} ${cx} ${cy})` : undefined,
		};
	};

	// Namespaced ids for the floor's SVG defs (grain filter + clip paths), so
	// two courts on one page (e.g. the editor preview) don't collide.
	const floorUid = useId().replace(/[^a-zA-Z0-9_-]/g, "");
	const grainId = `${floorUid}-grain`;
	const clipId = `${floorUid}-clip`;
	const sheenId = `${floorUid}-sheen`;
	const vignetteId = `${floorUid}-vignette`;

	// The floor's boards (see floorBoards.ts), over more than the court, with
	// their grain: as they are laid, or turned and cut to it.
	const boardField = (laying: BoardLaying, fill = woodFill): ReactNode => {
		const x0 = -60;
		const y0 = -60;
		const w = COURT_W + 120;
		const h = COURT_H + 120;
		const id = `${floorUid}-${laying}${fill.replace(/\W/g, "")}`;
		const boards = boardsOf(laying);
		return (
			<g data-boards={laying}>
				<pattern
					id={id}
					patternUnits="userSpaceOnUse"
					// (Even about center court.)
					x={COURT_W / 2}
					y={COURT_H / 2}
					width={boards.w}
					height={boards.h}
				>
					<rect width={boards.w} height={boards.h} fill={fill} />
					{boards.shades.map(({ by, d }) =>
						by === 0 ? null : (
							<path key={by} d={d} fill={boardColor(fill, by)} />
						),
					)}
					{boards.seams ? (
						// (No more than a join between two boards: on a real floor the
						// panels are told apart by which way they run, not by a line.)
						<path d={boards.seams} fill={boardColor(fill, -1)} opacity={0.6} />
					) : null}
				</pattern>
				<rect x={x0} y={y0} width={w} height={h} fill={`url(#${id})`} />
				<rect
					x={x0}
					y={y0}
					width={w}
					height={h}
					filter={`url(#${grainId})`}
					opacity={0.3}
				/>
			</g>
		);
	};

	// The floor detail (grain/planks) for the chosen pattern, always clipped to
	// the court rectangle so it never paints over the rails/aprons.
	const cx = COURT_W / 2;
	const floorDetail = (fill = woodFill): ReactNode => {
		if (floorPattern === "solid") {
			return null;
		}
		if (floorPattern === "parquet") {
			return <g clipPath={`url(#${clipId})`}>{boardField("parquet", fill)}</g>;
		}
		if (floorPattern === "herringbone") {
			return (
				<g clipPath={`url(#${clipId})`}>{boardField("herringbone", fill)}</g>
			);
		}
		if (floorPattern === "diagonal") {
			return (
				<g clipPath={`url(#${clipId})`}>
					<g transform={`rotate(38 ${cx} 25)`}>{boardField("planks", fill)}</g>
				</g>
			);
		}
		if (floorPattern === "chevron") {
			// Two mirrored diagonal fields meeting at the center line -> a V weave.
			return (
				<>
					<g clipPath={`url(#${clipId}-l)`}>
						<g transform={`rotate(34 ${cx} 25)`}>
							{boardField("planks", fill)}
						</g>
					</g>
					<g clipPath={`url(#${clipId}-r)`}>
						<g transform={`rotate(-34 ${cx} 25)`}>
							{boardField("planks", fill)}
						</g>
					</g>
				</>
			);
		}
		return <g clipPath={`url(#${clipId})`}>{boardField("planks", fill)}</g>;
	};
	// Inside a three-point line, one end or the other.
	const cornerLen = cornerLength(marks, RIM_INSET);
	const cornerTop = 25 - marks.corner;
	const cornerBottom = 25 + marks.corner;
	const insideThree = (mirror: boolean) => (
		<path
			transform={mirror ? `translate(${COURT_W} 0) scale(-1 1)` : undefined}
			d={`M 0 ${cornerTop} L ${cornerLen} ${cornerTop} A ${marks.arc} ${marks.arc} 0 0 1 ${cornerLen} ${cornerBottom} L 0 ${cornerBottom} Z`}
		/>
	);
	const laneTop = 25 - marks.laneHalf;
	const laneW = marks.laneHalf * 2;

	// The painted key (NBA-style colored lane), drawn under the lines.
	const paintFor = (mirror: boolean, part: "fill" | "trim") => {
		if (part === "trim" && !paintTrim) {
			return null;
		}
		const tx = mirror ? `translate(${COURT_W} 0) scale(-1 1)` : undefined;
		return (
			<g transform={tx}>
				{part === "fill" ? (
					<>
						{paintColor ? (
							<rect
								x={0}
								y={laneTop}
								width={19}
								height={laneW}
								fill={paintColor}
							/>
						) : null}
						{court?.paintOuter && marks.laneHalf > 6
							? [laneTop, 31].map((y) => (
									<rect
										key={y}
										x={0}
										y={y}
										width={19}
										height={marks.laneHalf - 6}
										fill={court.paintOuter}
									/>
								))
							: null}
						{/* (Out to the far edge of its line.) */}
						{court?.paintCircle ? (
							<path
								d="M19 18.87A6.13 6.13 0 0 0 19 31.13Z"
								fill={court.paintCircle}
							/>
						) : null}
						{court?.paintTop ? (
							<path d="M19 19A6 6 0 0 1 19 31Z" fill={court.paintTop} />
						) : null}
					</>
				) : (
					<rect
						x={0.5}
						y={laneTop + 0.5}
						width={18}
						height={laneW - 1}
						fill="none"
						stroke={paintTrim}
						strokeWidth={1}
					/>
				)}
			</g>
		);
	};
	// What is stained into the wood, under the paint, or painted over it.
	const artOn = (over: boolean) => {
		const on = art?.filter((a) => isOverPaint(a) === over);
		if (!artKit || !on?.length) {
			return null;
		}
		return (
			<artKit.FloorArt
				art={on}
				marks={marks}
				uid={`${clipId}-${over ? "o" : "u"}`}
				logo={court?.logoURL || home?.imgURL}
				trimmed={!!paintTrim}
				circled={!!centerCircle}
			/>
		);
	};

	// One end's backboard and rim (the 3D court has the real ones).
	const basket = (mirror: boolean) => (
		<g
			transform={mirror ? `translate(${COURT_W} 0) scale(-1 1)` : undefined}
			stroke={courtInk(ink, "key")}
		>
			<line x1={4} y1={22} x2={4} y2={28} strokeWidth={0.4} />
			<circle cx={RIM_INSET} cy={25} r={0.95} />
		</g>
	);

	// The court belongs to the HOME team - both baselines and rails carry the
	// home branding, just like a real arena. Rail color/text come from the
	// custom court (apron) or the team colors.
	const homeRail = mackey && !floorImageURL ? "#111" : court?.apron || homeColor;
	const homeText = mackey && !floorImageURL ? "#cfb991" : court?.apronText || teamColor(home, 1, "#ffffff");
	const centerTextColor = court?.centerTextColor || homeRail;
	const benchTextColor = court?.benchTextColor || homeText;
	const railName = panAm ? "NEW MEXICO STATE" : kohl ? "WISCONSIN" : mackey ? mackeyFloor.baseline : rupp ? "KENTUCKY" : (home?.name || home?.region || home?.abbrev || "")
		.toUpperCase()
		.slice(0, 24);
	// [the left rail's, the right's]
	const railLabels = [
		(court?.railText ?? railName).slice(0, 24),
		(court?.railText2 ?? court?.railText ?? railName).slice(0, 24),
	] as const;
	const railLabel = railLabels.join("|");
	// THE STRIP BEHIND EACH BASELINE - the band with the team name on it, and
	// the first place anyone looks to put an image. Drawn along the rail and
	// rotated to run with it, so a wordmark reads the way the team name does.
	const railImage = (left: boolean) => {
		if (!railImageURL) {
			return null;
		}
		const cx = left ? -RAIL_W / 2 : COURT_W + RAIL_W / 2;
		// Laid out as if it were horizontal (length along the court's width),
		// then rotated onto the rail - so "wider" means longer along the rail.
		const spec = placed("rail", {
			x: cx - COURT_H / 2,
			y: 25 - RAIL_W / 2,
			width: COURT_H,
			height: RAIL_W,
			opacity: 0.97,
			fit: "fill",
		});
		return (
			<g transform={`rotate(${left ? -90 : 90} ${cx} 25)`}>
				<image href={railImageURL} {...spec} />
			</g>
		);
	};

	// Lettering on the floor, its middle at 0, 0: `high` a capital's height,
	// no longer than `widest`.
	const written = (
		text: string,
		high: number,
		widest: number,
		fill: string,
	): ReactNode => {
		const size = high / CAPITAL;
		const plain = (
			<text
				x={0}
				y={0}
				textAnchor="middle"
				dominantBaseline="central"
				fontSize={size}
				letterSpacing={size * 0.15}
				{...letters}
				{...squeezed(text, size, size * 0.15, widest)}
				fill={fill}
			>
				{text}
			</text>
		);
		return artKit ? (
			<artKit.FloorLetters
				lettering={lettering}
				text={text}
				high={high}
				widest={widest}
				fill={fill}
				fallback={plain}
			/>
		) : (
			plain
		);
	};

	const railText = (left: boolean) => {
		const label = railLabels[left ? 0 : 1];
		// An image on the rail takes it over; the name would print on top of it.
		if (capital || fedex || fiserv || !label || railImageURL || floorImageURL || court?.hideRailText) {
			return null;
		}
		const turn = left ? -90 : 90;
		if (kohl) {
			return (
				<text
					transform={`translate(${left ? -RAIL_W / 2 : COURT_W + RAIL_W / 2} 25) rotate(${turn})`}
					textAnchor="middle" y="1.45" fontSize="4" fontWeight="900"
					fontFamily="Arial, sans-serif" fill="#fff" stroke="#fff"
					strokeWidth="0.08" textLength="44" lengthAdjust="spacingAndGlyphs"
				>
					{label}
				</text>
			);
		}
		if (railSize) {
			// Not one of the two words a good deal bigger than the other.
			const high = court?.border ? BIG_HIGH - 0.4 : BIG_HIGH;
			const fits = railLabels.map((text) =>
				artKit
					? artKit.letterHeight(lettering, text, high, BIG_WORD)
					: Math.min(high, (BIG_WORD / text.length / 0.8) * CAPITAL),
			);
			const most = Math.min(...fits) * 1.3;
			// (Clear of a stripe round the court.)
			const deep = BIG_DEEP + (court?.border ? BORDER / 2 : 0);
			// (Which of them, and which way along the baseline from the basket.)
			const words =
				railSize === "near"
					? [left ? ([0, -1] as const) : ([1, 1] as const)]
					: ([
							[0, -1],
							[1, 1],
						] as const);
			return (
				<g
					transform={`translate(${left ? -deep : COURT_W + deep} 25) rotate(${turn})`}
				>
					{words.map(([i, way]) => (
						<g
							key={i}
							transform={`translate(${way * (BIG_GAP + BIG_WORD / 2)} 0)`}
						>
							{written(
								railLabels[i],
								Math.min(fits[i]!, most),
								BIG_WORD,
								homeText,
							)}
						</g>
					))}
				</g>
			);
		}
		return (
			<g
				transform={`translate(${left ? -RAIL_W / 2 : COURT_W + RAIL_W / 2} 25) rotate(${turn})`}
			>
				{written(label, 3.2 * CAPITAL, barnLettering ? 21 : mackey ? COURT_H - 6 : rupp ? 27.5 : COURT_H - 6, homeText)}
			</g>
		);
	};

	const actorAnim = (
		actor: CourtActor,
	): "shake" | "swipe" | "jump" | "dunk" | "layup" | "post" | undefined => {
		if (!scene) {
			return undefined;
		}
		if (scene.kind === "foul") {
			return actor.role === "main"
				? "swipe"
				: actor.role === "victim"
					? "shake"
					: undefined;
		}
		if (scene.kind === "stl" && actor.role === "victim") {
			return "shake";
		}
		// The shooter's motion MATCHES the shot: a set free throw doesn't jump; a
		// low-post shot is a grounded power move; a rim finish is a layup (soft, low)
		// or a dunk (explosive) by how tight to the rim it is; everything out is a
		// jump shot.
		if (scene.kind === "make" || scene.kind === "miss") {
			if (actor.role !== "main") {
				return undefined;
			}
			if (scene.zone === "ft") {
				return undefined; // a set shot at the line - no leap
			}
			if (scene.zone === "lowPost") {
				return "post";
			}
			if (scene.zone === "atRim") {
				const rimX = scene.rimX ?? rimXFor(scene.t);
				const distToRim = Math.hypot(actor.x - rimX, actor.y - COURT_H / 2);
				// Right on top of the rim + a make reads as a dunk; a step out is a layup.
				return scene.kind === "make" && distToRim < 2.4 ? "dunk" : "layup";
			}
			return "jump"; // mid-range / three
		}
		if (scene.kind === "block") {
			return actor.role === "defender"
				? "dunk"
				: actor.role === "main"
					? "jump"
					: undefined;
		}
		// The rebounder goes up to grab the board.
		if (scene.kind === "reb" && actor.role === "main") {
			return "jump";
		}
		return undefined;
	};

	const opposingColor = scene?.t === 0 ? homeColor : awayColor;

	// Give each actor's name tag a placement that avoids colliding with a nearby
	// player's tag: when two actors are within a few feet across the court, put
	// the main actor's tag below and the other's above.
	const nameAboveFor = (actor: CourtActor): boolean => {
		if (!scene) {
			return false;
		}
		// Only the play's actors have name tags, so only they can collide.
		const near = scene.actors.some(
			(o) => o !== actor && o.role !== "onCourt" && Math.abs(o.x - actor.x) < 9,
		);
		if (near) {
			return actor.role !== "main";
		}
		// Otherwise flip tags near the bottom edge so they stay on the court.
		return actor.y > COURT_H - 9;
	};

	// The play text sits BESIDE the action but must never cover a face. Anchor it
	// just past the edge of the whole actor cluster, on whichever side faces
	// center court, vertically centered on the cluster. Background 5-on-5 players
	// are excluded - the text hugs the ACTIVE play, not the whole floor.
	const actorsForText = (scene?.actors ?? []).filter(
		(a) => a.role !== "onCourt",
	);
	// Some plays credit nobody - the ball goes out off a scrum, a period ends -
	// so there is no cluster to hug. Those anchor on the ball instead, which IS
	// the action; only if there is no ball either does the text fall back to the
	// bottom of the floor.
	const ballAnchor =
		actorsForText.length === 0 ? (scene?.ballTo ?? scene?.ballFrom) : undefined;
	const clusterMinX = actorsForText.length
		? Math.min(...actorsForText.map((a) => a.x))
		: (ballAnchor?.x ?? COURT_W / 2);
	const clusterMaxX = actorsForText.length
		? Math.max(...actorsForText.map((a) => a.x))
		: (ballAnchor?.x ?? COURT_W / 2);
	const clusterMidX = (clusterMinX + clusterMaxX) / 2;
	const clusterMidY = actorsForText.length
		? actorsForText.reduce((s, a) => s + a.y, 0) / actorsForText.length
		: // Kept on the floor: the ball can die a couple of feet past the sideline,
			// and the text must not follow it off the court.
			Math.min(COURT_H - 6, Math.max(6, ballAnchor?.y ?? COURT_H - 6));
	const bubbleGoesRight = clusterMidX < COURT_W / 2;
	// Start past the last face on that side (+ a face-width gap) so nobody's
	// covered.
	const bubbleEdgeX = bubbleGoesRight ? clusterMaxX + 6 : clusterMinX - 6;
	const bubbleEdgePct = ((bubbleEdgeX + RAIL_W) / (COURT_W + 2 * RAIL_W)) * 100;
	const textTopPct = ((clusterMidY + APRON) / (COURT_H + 2 * APRON)) * 100;

	// The court BACKGROUND - floor grain, painted key, lines, rails, and center
	// branding - depends only on the home team's court style, not on the current
	// play. It is a good many
	// SVG nodes; rebuilding and reconciling them on EVERY play is what made the
	// live court lag, worst on mobile and on the fancy patterns. Memoizing it so
	// it's built once (and only rebuilt when the court style actually changes)
	// leaves only the ball, bodies, and text to update per play.
	const courtBackground = useMemo(
		() => (
			<>
				<defs>
					{/* Wood grain: fine dark streaks running along the plank length. */}
					<filter id={grainId} x="-5%" y="-5%" width="110%" height="110%">
						<feTurbulence
							type="fractalNoise"
							baseFrequency="0.07 2.4"
							numOctaves={3}
							seed={11}
							stitchTiles="stitch"
							result="n"
						/>
						<feColorMatrix
							in="n"
							type="matrix"
							values="0 0 0 0 0.36  0 0 0 0 0.2  0 0 0 0 0.06  1.6 0 0 0 -0.7"
						/>
					</filter>
					<clipPath id={clipId}>
						<rect x={0} y={0} width={COURT_W} height={COURT_H} />
					</clipPath>
					<clipPath id={`${clipId}-apron`}>
						<rect
							x={-RAIL_W}
							y={-APRON}
							width={COURT_W + 2 * RAIL_W}
							height={COURT_H + 2 * APRON}
							rx={1}
						/>
					</clipPath>
					<clipPath id={`${clipId}-l`}>
						<rect x={0} y={0} width={cx} height={COURT_H} />
					</clipPath>
					<clipPath id={`${clipId}-r`}>
						<rect x={cx} y={0} width={COURT_W - cx} height={COURT_H} />
					</clipPath>
					<clipPath id={`${clipId}-in`}>
						{insideThree(false)}
						{insideThree(true)}
					</clipPath>
					{/* Broadcast lighting: a soft overhead sheen down the middle of the
					    floor (the reflection of the light banks) and a gentle vignette
					    darkening the edges, so the hardwood reads as LIT and glossy
					    instead of flat-printed. */}
					<radialGradient id={sheenId} cx="50%" cy="42%" r="62%">
						<stop offset="0%" stopColor="#ffffff" stopOpacity="0.17" />
						<stop offset="45%" stopColor="#ffffff" stopOpacity="0.06" />
						<stop offset="100%" stopColor="#ffffff" stopOpacity="0" />
					</radialGradient>
					<radialGradient id={vignetteId} cx="50%" cy="50%" r="72%">
						<stop offset="0%" stopColor="#000000" stopOpacity="0" />
						<stop offset="72%" stopColor="#000000" stopOpacity="0" />
						<stop offset="100%" stopColor="#000000" stopOpacity="0.1" />
					</radialGradient>
				</defs>
				{floorImageURL ? (
					// The whole floor as pictured, apron and all. (Marked, so the 3D
					// court lays it down first, under everything else - see
					// courtTexture. Out of sight until its shape is known, not
					// shown squeezed.)
					<image
						data-floor="1"
						{...(floorTrophy
							? {
									"data-cover": [
										COURT_W / 2 + (court?.adjust?.cover?.dx ?? 0),
										25 + (court?.adjust?.cover?.dy ?? 0),
										FINALS_COVER.rx * (court?.adjust?.cover?.scale ?? 1),
										FINALS_COVER.ry * (court?.adjust?.cover?.scale ?? 1),
									].join(" "),
								}
							: {})}
						href={floorImageURL}
						{...placed("floor", {
							x: -floorEnd,
							y: -floorSide,
							width: COURT_W + 2 * floorEnd,
							height: COURT_H + 2 * floorSide,
							opacity: 1,
							fit: "fill",
						})}
						{...(floorWide === undefined ? { visibility: "hidden" } : {})}
					/>
				) : (
					<>
						{/* Colored apron frame (home team) around the whole floor -
						    baselines AND sidelines */}
						<rect
							x={-RAIL_W}
							y={-APRON}
							width={COURT_W + 2 * RAIL_W}
							height={COURT_H + 2 * APRON}
							rx={1}
							fill={court?.apronFloor || homeRail}
						/>
						{court?.apronFloor ? (
							<g clipPath={`url(#${clipId}-apron)`}>
								{boardField("planks", court.apronFloor)}
							</g>
						) : null}
						{court?.border ? (
							<rect
								x={-BORDER}
								y={-BORDER}
								width={COURT_W + 2 * BORDER}
								height={COURT_H + 2 * BORDER}
								fill={court.border}
							/>
						) : null}
						<rect
							x={0}
							y={0}
							width={COURT_W}
							height={COURT_H}
							fill={woodFill}
						/>
						{/* Floor grain/planks for the chosen wood pattern */}
						{floorDetail()}
						{/* A two-tone floor: inside the three-point lines its own
						    stain. */}
						{insideFloor ? (
							<g clipPath={`url(#${clipId}-in)`}>
								<rect
									x={0}
									y={0}
									width={COURT_W}
									height={COURT_H}
									fill={insideFloor}
								/>
								{floorDetail(insideFloor)}
							</g>
						) : null}
						{artOn(false)}
						{/* Overhead light sheen on the wood (under the court lines, so
						    they stay crisp). */}
						<rect
							x={0}
							y={0}
							width={COURT_W}
							height={COURT_H}
							fill={`url(#${sheenId})`}
							data-lit="1"
						/>
					</>
				)}
				{/* Sponsor images stretched lengthwise along each sideline apron */}
				{sidelineImageURL ? (
					<>
						<image
							href={sidelineImageURL}
							{...placed("sideline", {
								x: 0,
								y: -APRON,
								width: COURT_W,
								height: APRON,
								opacity: 0.97,
								fit: "fill",
							})}
						/>
						<image
							href={sidelineImageURL}
							{...placed("sideline", {
								x: 0,
								y: COURT_H,
								width: COURT_W,
								height: APRON,
								opacity: 0.97,
								fit: "fill",
							})}
						/>
					</>
				) : null}

				{/* Bench-side sponsor banner: a wide image along the BOTTOM sideline
				    apron only (the broadcast bench/scorer's-table side). */}
				{benchImageURL ? (
					<image
						href={benchImageURL}
						{...placed("bench", {
							x: 0,
							y: COURT_H,
							width: COURT_W,
							height: APRON,
							opacity: 0.97,
							fit: "fill",
						})}
					/>
				) : null}

				{/* Baseline branding: a logo/script in each backcourt behind the
				    baseline (e.g. the "THE FINALS" script). Drawn on the floor under
				    the lines so the key/arc stay visible on top. */}
				{baselineImageURL ? (
					<>
						<image
							href={baselineImageURL}
							{...placed("baseline", {
								x: COURT_W * 0.11 - 9,
								y: 25 - 6,
								width: 18,
								height: 12,
								opacity: 0.9,
							})}
						/>
						<image
							href={baselineImageURL}
							{...placed(
								"baseline",
								{
									x: COURT_W * 0.89 - 9,
									y: 25 - 6,
									width: 18,
									height: 12,
									opacity: 0.9,
								},
								{ x: true },
							)}
						/>
					</>
				) : null}

				{/* Quarter-court logos: one in each of the four quadrant corners. */}
				{cornerLogoURL
					? (
							[
								[COURT_W * 0.25, 10],
								[COURT_W * 0.25, COURT_H - 10],
								[COURT_W * 0.75, 10],
								[COURT_W * 0.75, COURT_H - 10],
							] as const
						).map(([qx, qy], i) => (
							<image
								key={`corner${i}`}
								href={cornerLogoURL}
								{...placed(
									"corner",
									{
										x: qx - 4.5,
										y: qy - 4.5,
										width: 9,
										height: 9,
										opacity: 0.8,
									},
									{ x: qx > COURT_W / 2, y: qy > COURT_H / 2 },
								)}
							/>
						))
					: null}

				{/* Painted key (drawn under the lines) */}
				{panAm && !floorImageURL && (
					<g fill="#fff">
						{[0, 180].map(angle => (
							<g key={angle} transform={`rotate(${angle} 47 25)`}>
								<g clipPath={`url(#${clipId}-in)`} opacity={0.49}>
									<path fillRule="evenodd" d="M0 0H47V50H0Z M0 19H19V31H0Z" />
								</g>
								<g transform={`translate(${panAmFloor.conferenceX} 25) rotate(-90) skewX(-12)`}>
									<text textAnchor="middle" y={1.15} fontSize={3.2} fontWeight={1000}
										textLength={10.8} lengthAdjust="spacingAndGlyphs">CUSA</text>
								</g>
								<g transform={`translate(${panAmFloor.sponsorX} ${panAmFloor.sponsorY})`}
									textAnchor="middle" fontWeight={700}>
									<path d="M-3 -1.25 Q-2 -2 -1 -1.65 T1 -1.75 Q2 -2.1 3 -1.25" fill="none" stroke="#fff" strokeWidth={0.17} />
									<text fontSize={1.25} textLength={12} lengthAdjust="spacingAndGlyphs">WHITE SANDS</text>
									<text y={1} fontSize={0.68} textLength={10} lengthAdjust="spacingAndGlyphs">FEDERAL CREDIT UNION</text>
								</g>
							</g>
						))}
					</g>
				)}
				{kohl && <g fill="#b06b17" opacity={0.2}>{insideThree(false)}{insideThree(true)}</g>}
				{paintFor(false, "fill")}
				{paintFor(true, "fill")}
				{capital ? (
					<g fill="#041e42" fontFamily="serif" fontWeight="900">
						{[0, 180].map(angle => (
							<g key={angle} transform={`rotate(${angle} 47 25)`}>
								<rect x={0} y={19} width={19} height={12} />
								<rect x={-5} y={-2.5} width={5} height={55} />
								<rect x={0} y={-2.5} width={94} height={2.5} />
								<text transform="translate(-1.35 25) rotate(-90)" textAnchor="middle" fill="white" fontSize={3.8} textLength={32} lengthAdjust="spacingAndGlyphs">
									{home?.region?.toUpperCase()}
								</text>
							</g>
						))}
						{hoyas ? (
							<g fontSize={2.1}>
								<text x={36} y={3.6}>JOHN</text>
								<text x={36} y={5.5} textLength={22} lengthAdjust="spacingAndGlyphs">THOMPSON JR.</text>
								<text x={49} y={7.4}>COURT</text>
								{!centerLogoURL && !floorTrophy ? (
									<path transform="translate(47 25)" stroke="#041e42" strokeWidth={0.55} fill="#a8adb4" d="M8 -10L8 -4Q-5 -11 -5 0Q-5 7 4 5V2H0L3 -2H11V10L8 8Q-11 14 -11 0Q-11 -12 6 -9Z" />
								) : null}
							</g>
						) : null}
					</g>
				) : null}
				{fedex ? (
					<g textAnchor="middle" fontFamily="sans-serif" fontWeight="900">
						{[0, 180].map(angle => (
							<g key={angle} transform={`rotate(${angle} 47 25)`}>
								<rect x={-5} y={-2.5} width={5} height={55} fill="#003087" />
								<rect x={0} y={-2.5} width={94} height={2.5} fill="#003087" />
								<text transform="translate(-1.15 25) rotate(-90)" fill="white" fontSize={4.5} textLength={angle ? 26 : 31} lengthAdjust="spacingAndGlyphs">
									{angle ? home?.name?.toUpperCase() : "MEMPHIS"}
								</text>
								<text x={47} y={5} fontSize={2.1} fill="#003087">
									Fed<tspan fill="#ff6600">Ex</tspan>Forum
								</text>
							</g>
						))}
					</g>
				) : null}
				{fiserv ? <FiservFloor real={marquette} team={home?.name ?? ""} word={home?.region ?? ""} center={marquette && !centerLogoURL && !floorTrophy} /> : null}
				{mackey || kohl ? (
					<g fill={kohl ? "#fff" : "#cfb991"} fillRule="evenodd">
						{kohl && kohlDedications.map(({ x, y, turn }) => (
							<text key={x} transform={`translate(${x} ${y}) rotate(${turn})`}
								textAnchor="middle" y="0.65" fontSize="1.8" fontWeight="bold"
								fontFamily="Arial, sans-serif" fill="#c5050c"
								textLength="18" lengthAdjust="spacingAndGlyphs">
								AB NICHOLAS COURT
							</text>
						))}
						{mackey && <text x="53.5" y="45" fill="#111" fontFamily="serif" fontWeight="bold"
							fontSize="1.2" textLength="10" lengthAdjust="spacingAndGlyphs">KEADY COURT</text>}
						{mackeyFloor.lanes.map(({ x, turn }) => (
							<g key={x} transform={`translate(${x} 25) rotate(${turn})`}>
								<path fill={kohl ? "#fff" : "#111"} stroke={kohl ? "#c5050c" : "#cfb991"} strokeWidth={0.16}
									d="M-4.6-2H-2.6Q-1.3-2-1.3-1Q-1.3-.3-1.9 0Q-1.2.2-1.2 1Q-1.2 2-2.6 2H-4.6Z M-3.4-1.15V-.42H-2.9Q-2.5-.42-2.5-.8T-2.9-1.15Z M-3.4.4V1.15H-2.8Q-2.4 1.15-2.4.78T-2.8.4Z" />
								<path d="M-1.6-.9L-.65-2H.65V2H-.7V-.9Z M4.65-.65H3.3V-1H2.1V1H3.3V.5H2.7V-.35H4.65V1Q4.65 2 3.55 2H1.85Q.75 2 .75 1V-1Q.75-2 1.85-2H3.55Q4.65-2 4.65-1Z" />
							</g>
						))}
					</g>
				) : null}
				{rupp ? <RuppFloor /> : null}
				{barnFloor ? <BarnFloor apron={APRON} /> : null}
				{centerCircle ? (
					<circle cx={COURT_W / 2} cy={25} r={6} fill={centerCircle} />
				) : null}
				{artOn(true)}
				{paintFor(false, "trim")}
				{paintFor(true, "trim")}

				{railImage(true)}
				{railImage(false)}
				{railText(true)}
				{railText(false)}
				{barnLettering ? (
					<g transform={`translate(${COURT_W / 2} ${-APRON / 2})`}>
						{written("MINNESOTA", APRON * 0.8, 21, homeText)}
					</g>
				) : null}
				{(mackey || kohl) && !floorImageURL && !sidelineImageURL && !benchImageURL ? (
					<g transform={`translate(${COURT_W / 2} ${COURT_H + APRON / 2})`}>
						{written(kohl ? "KOHL CENTER" : "MACKEY ARENA", SIDE_HIGH, 18, homeText)}
					</g>
				) : null}
				{court?.sideText && !floorImageURL ? (
					<g
						transform={`translate(${COURT_W / 2} ${COURT_H + (APRON + (court.border ? BORDER : 0)) / 2})`}
					>
						{written(
							court.sideText.slice(0, 40),
							court.border ? SIDE_HIGH - 0.2 : SIDE_HIGH,
							50,
							homeText,
						)}
					</g>
				) : null}

				{/* Court lines (all in one group, which the 3D court leaves out of
				    its floor - see courtTexture - having lines of its own) */}
				{ink.all ? (
					<g fill="none" strokeWidth={0.25} opacity={0.9}>
						{linePaths(college).map(([part, d]) => {
							const color = courtInk(ink, part);
							return color ? <path key={part} d={d} stroke={color} /> : null;
						})}
						{basket(false)}
						{basket(true)}
					</g>
				) : null}

				{/* Center-court branding OVER the lines. During a finals game a big
				    championship trophy dominates center court with the home logo in
				    front of its base; otherwise a large home logo. */}
				{floorTrophy ? (
					<image
						href={trophyURL}
						{...placed("trophy", {
							x: COURT_W / 2 - TROPHY_FT / 4,
							y: 25 - TROPHY_FT / 2,
							width: TROPHY_FT / 2,
							height: TROPHY_FT,
							opacity: 0.97,
						})}
					/>
				) : null}
				{centerLogoURL ? (
					<image
						href={centerLogoURL}
						{...(floorTrophy && !floorImageURL
							? // (In front of the trophy the logo is the trophy's size, not
								// whatever size it has at center court the rest of the year
								// - on a floor picture, sized to the picture's own.)
								placedBy(
									{ ...court?.adjust?.logo, scale: undefined },
									{
										x: COURT_W / 2 - FINALS_LOGO_FT / 2,
										y: 25 - FINALS_LOGO_FT / 2,
										width: FINALS_LOGO_FT,
										height: FINALS_LOGO_FT,
										opacity: 0.97,
									},
								)
							: placed("logo", {
									x: COURT_W / 2 - (floorTrophy ? FINALS_LOGO_FT / 2 : 15),
									y: 25 - (floorTrophy ? FINALS_LOGO_FT / 2 : 15),
									width: floorTrophy ? FINALS_LOGO_FT : 30,
									height: floorTrophy ? FINALS_LOGO_FT : 30,
									opacity: 0.97,
									...(panAm && !floorTrophy ? panAmFloor.logo : {}),
								}))}
					/>
				) : panAm && !floorTrophy && !floorImageURL ? (
					<g transform="translate(47 25) skewX(-10)">
						<rect x={-10.8} y={-2.3} width={21.6} height={4.6} fill="#101217" stroke="#fff" strokeWidth={0.25} />
						<text textAnchor="middle" y={1.55} fontSize={4.3} fontWeight={1000} fill="#fff"
							textLength={20.8} lengthAdjust="spacingAndGlyphs">NM STATE</text>
					</g>
				) : kohl && !floorTrophy && !floorImageURL ? (
					<g transform="translate(47 25)" fill="#c5050c">
						<path d={motionW} transform="translate(-.65 .7)" fill="#111" stroke="#111" strokeWidth={0.6} />
						<path d={motionW} stroke="#fff" strokeWidth={0.4} />
					</g>
				) : mackey && !floorTrophy && !floorImageURL ? (
					<path d={blockP} transform="translate(47 25)" fillRule="evenodd"
						fill="#cfb991" stroke="black" strokeWidth={0.7} />
				) : rupp && !floorTrophy && !floorImageURL ? (
					<g transform="translate(47 25) scale(1.23 1.1)" stroke="#fff" strokeWidth={0.4} fill="#0033a0">
						{ruppPaths.map(d => <path key={d} d={d} />)}
					</g>
				) : nova && !floorTrophy && !floorImageURL ? (
					<g transform="translate(47 25)" strokeLinejoin="miter">
						{novaEdges.map(([stroke, width]) => (
							<path key={stroke} fill="#00205b" stroke={stroke}
								strokeWidth={width}
								d={novaPath} />
						))}
					</g>
				) : johnnies && !floorTrophy && !floorImageURL ? (
					<g transform="translate(47 25)">
						<circle r={11.5} fill="#151416" />
						<g transform="scale(.25) skewX(-9) translate(-50 -50)"
							fill="#ba0c2f" stroke="#fff" strokeWidth={3.2}>
							{gardenLetters.map(d => <path key={d} d={d} />)}
						</g>
					</g>
				) : !hoyas && !marquette && !floorTrophy && !floorImageURL ? (
					<text
						x={COURT_W / 2}
						y={28}
						textAnchor="middle"
						fontSize={10}
						fontWeight={800}
						fill={homeColor}
						opacity={0.9}
					>
						{home?.abbrev ?? ""}
					</text>
				) : null}

				{decals?.flatMap((d, k) => {
					if (d.at) {
						// (In a place of its own - a school's conference mark:
						// see CourtConfSlot.)
						const { x, y, w, h, rot } = d.at;
						return [
							<image
								key={k}
								href={d.href}
								x={x - w / 2}
								y={y - h / 2}
								width={w}
								height={h}
								{...(rot ? { transform: `rotate(${rot} ${x} ${y})` } : {})}
							/>,
						];
					}
					const box = {
						x: COURT_W / 2 - 10,
						y: 25 - 10,
						width: 20,
						height: 20,
						opacity: 0.92,
					};
					const one = (
						<image key={k} href={d.href} {...placedBy(d.adjust, box)} />
					);
					if (!d.pair) {
						return [one];
					}
					return [
						one,
						<image
							key={`${k}m`}
							href={d.href}
							{...placedBy(pairedAdjust(d.adjust, d.pair), box)}
						/>,
					];
				})}

				{/* Center-court script text (e.g. "The Finals"), above the center
				    logo near the top sideline so it stays clear of the logo. */}
				{centerText ? (
					<g transform={`translate(${COURT_W / 2} 6)`} opacity={0.95}>
						<g transform={artKit ? undefined : "skewX(-10)"}>
							{written(
								centerText.slice(0, 24),
								3.4 * CAPITAL,
								40,
								centerTextColor,
							)}
						</g>
					</g>
				) : null}

				{/* Bench-side sponsor text (e.g. "celtics.com"), running along the
				    bottom sideline just inside the court. */}
				{benchText ? (
					<g
						transform={`translate(${COURT_W / 2} ${COURT_H - 1.9})`}
						opacity={0.95}
					>
						{written(benchText.slice(0, 30), 2.4 * CAPITAL, 60, benchTextColor)}
					</g>
				) : null}

				{/* Secondary logo, shown in each half-court (backcourt branding) */}
				{secondaryLogoURL ? (
					<>
						<image
							href={secondaryLogoURL}
							{...placed("secondary", {
								x: COURT_W * 0.27 - 6.5,
								y: 25 - 6.5,
								width: 13,
								height: 13,
								opacity: 0.82,
							})}
						/>
						<image
							href={secondaryLogoURL}
							{...placed(
								"secondary",
								{
									x: COURT_W * 0.73 - 6.5,
									y: 25 - 6.5,
									width: 13,
									height: 13,
									opacity: 0.82,
								},
								{ x: true, y: court?.secondaryPair === "diagonal" },
							)}
						/>
					</>
				) : null}

				{/* Edge vignette (over everything on the floor), so the lit center
				    falls off into shadow at the sidelines - depth, like a real arena.
				    A floor picture is shown as it is. */}
				{floorImageURL ? null : (
					<rect
						x={0}
						y={0}
						width={COURT_W}
						height={COURT_H}
						fill={`url(#${vignetteId})`}
						pointerEvents="none"
						data-lit="1"
					/>
				)}
			</>
		),
		// Rebuild only when the court styling actually changes - never per play.
		// The floorDetail/paintFor/halfMarkings/railText closures read exactly
		// these values, so they're covered.
		// eslint-disable-next-line react-hooks/exhaustive-deps
		[
			grainId,
			clipId,
			sheenId,
			vignetteId,
			cx,
			homeRail,
			woodFill,
			inkKey,
			paintColor,
			court?.paintOuter,
			court?.paintCircle,
			court?.paintTop,
			court?.apronFloor,
			court?.border,
			court?.sideText,
			court?.secondaryPair,
			marksKey,
			floorPattern,
			sidelineImageURL,
			secondaryLogoURL,
			baselineImageURL,
			cornerLogoURL,
			benchImageURL,
			railImageURL,
			floorImageURL,
			floorWide,
			adjustKey,
			decals,
			court?.hideRailText,
			paintTrim,
			insideFloor,
			centerCircle,
			lettering,
			artKit,
			artKey,
			railSize,
			home?.imgURL,
			centerText,
			centerTextColor,
			benchText,
			benchTextColor,
			capital,
			panAm,
			kohl,
			mackey,
			rupp,
			nova,
			johnnies,
			hoyas,
			fedex,
			fiserv,
			marquette,
			barnFloor,
			barnLettering,
			season,
			home?.court,
			centerLogoURL,
			trophyURL,
			floorTrophy,
			railLabel,
			homeText,
			homeColor,
			finals,
			home?.abbrev,
		],
	);

	return (
		<div
			ref={containerRef}
			className="mb-3 position-relative"
			data-court-scene={scene?.kind ?? "none"}
			data-court-key={scene?.key ?? 0}
			style={{
				userSelect: "none",
				containerType: "inline-size",
				// Own stacking context pinned at the base level, so real dropdown
				// menus (Play menu, fast-forward) always paint ABOVE the court's
				// absolutely-positioned faces/text instead of under them.
				isolation: "isolate",
				zIndex: 0,
			}}
		>
			<style>{FACE_ANIM_CSS}</style>
			{/* The court is TWO stacked same-viewBox SVGs, not one. The ball is
			    animated by mutating attributes every animation frame, and when it
			    lived in the same SVG as the grain-filtered floor, every frame
			    repainted the whole filtered surface - unusably slow on mobile.
			    Splitting the layers means a ball frame repaints only its own tiny
			    overlay. */}
			<svg viewBox={VIEW} style={{ width: "100%", display: "block" }}>
				{/* Static court (floor, lines, branding) - memoized, see above */}
				{courtBackground}
			</svg>

			{/* Pulse ring (swish / turnover / foul) + the ball, on their own
			    compositor layer (willChange) so per-frame mutation stays cheap. */}
			<svg
				viewBox={VIEW}
				style={{
					position: "absolute",
					inset: 0,
					width: "100%",
					height: "100%",
					pointerEvents: "none",
					willChange: "transform",
				}}
			>
				<circle
					ref={ringRef}
					cx={0}
					cy={0}
					r={1}
					fill="none"
					stroke={sceneColor}
					strokeWidth={0.4}
					style={{ opacity: 0, pointerEvents: "none" }}
				/>
				{/* Impact burst: short lines radiating from a point (a steal poke, a
				    foul collision), driven per-frame via its transform attribute so it
				    expands and fades. Lines use currentColor so the effect is recolored
				    per scene by setting the group's `color`. */}
				{/* THE RIMS' REACTION, one per basket: rings that flare and settle on
				    a make, and rattle sideways on a miss. Idle at zero opacity, so an
				    untouched rim costs nothing. In the overlay layer rather than the
				    memoized floor, because this is the only part of the basket that
				    ever moves. */}
				{([0, 1] as const).map((t) => (
					<g
						key={`rim${t}`}
						ref={(node) => {
							rimRefs.current[t] = node;
						}}
						transform={`translate(${rimXFor(t)} 25)`}
						style={{ opacity: 0, pointerEvents: "none" }}
					>
						<circle
							r={0.95}
							fill="none"
							stroke="#fff"
							strokeWidth={0.3}
							opacity={0.95}
						/>
						<circle
							r={1.5}
							fill="none"
							stroke="#fff"
							strokeWidth={0.16}
							opacity={0.5}
						/>
					</g>
				))}
				<g ref={burstRef} style={{ opacity: 0, pointerEvents: "none" }}>
					{Array.from({ length: 8 }, (_, i) => {
						const a = (i / 8) * 2 * Math.PI;
						return (
							<line
								key={i}
								x1={Math.cos(a) * 0.6}
								y1={Math.sin(a) * 0.6}
								x2={Math.cos(a) * 2.4}
								y2={Math.sin(a) * 2.4}
								stroke="currentColor"
								strokeWidth={0.4}
								strokeLinecap="round"
							/>
						);
					})}
				</g>
				{/* The ball's motion trail: ghosts of the last few positions, oldest
				    faintest. Drawn BEFORE the shadow and ball so both paint over it. */}
				{Array.from({ length: 5 }, (_, i) => (
					<circle
						key={`trail${i}`}
						ref={(node) => {
							trailRef.current[i] = node;
						}}
						cx={0}
						cy={0}
						r={0.5}
						fill="#e8772e"
						style={{ opacity: 0, pointerEvents: "none" }}
					/>
				))}
				{/* The ball's floor shadow. It stays pinned to the ball's GROUND
				    position while the ball itself is drawn raised above it (see
				    placeBall) - the gap between the two is what reads as height, so a
				    shot/pass/lob shows a real arc off the hardwood instead of a flat
				    dot. Drawn before the ball so the ball paints on top. */}
				<ellipse
					ref={ballShadowRef}
					cx={0}
					cy={0}
					rx={0.8}
					ry={0.4}
					fill="rgba(0,0,0,0.35)"
					style={{ opacity: 0, pointerEvents: "none" }}
				/>
				{/* THE BALL, drawn at the origin and placed by a transform - which is
				    what lets it rotate. Seams are the giveaway that it is spinning:
				    a plain disc could turn all day and look identical. */}
				<g
					ref={ballRef}
					style={{ opacity: 0, pointerEvents: "none" }}
					transform="translate(0 0)"
				>
					<circle r={0.85} fill="#e8772e" stroke="#7a3a12" strokeWidth={0.14} />
					{/* The two straight seams, and the two curved ones that wrap the
					    sides - the classic eight-panel pattern, flattened to a disc. */}
					<g fill="none" stroke="#7a3a12" strokeWidth={0.12}>
						<line x1={-0.85} y1={0} x2={0.85} y2={0} />
						<line x1={0} y1={-0.85} x2={0} y2={0.85} />
						<path d="M -0.62 -0.58 A 0.85 0.85 0 0 0 -0.62 0.58" />
						<path d="M 0.62 -0.58 A 0.85 0.85 0 0 1 0.62 0.58" />
					</g>
					{/* A soft highlight, so it reads as a sphere rather than a sticker. */}
					<circle
						cx={-0.26}
						cy={-0.28}
						r={0.26}
						fill="rgba(255,255,255,0.28)"
					/>
				</g>
			</svg>

			{/* Everyone on the floor, centered on their spot and ALWAYS keyed by
			    PLAYER (never by scene or role). A background teammate renders as a
			    small jersey CHIP; the moment he's featured in a play he becomes a
			    FACE - but because the key is his pid either way, React reuses the
			    same element, so he simply glides to his action spot (and the face's
			    facesjs SVG isn't torn down and regenerated every play, a big mobile
			    cost). The pid key is also what killed the old duplicate-face/teleport
			    glitch: a foul/steal actor keeps his element instead of unmounting
			    under a scene-specific key and popping up elsewhere. The recoil
			    animation retriggers via animKey inside BodyOnCourt. */}
			{scene
				? // ...AND ALWAYS IN THE SAME DOM ORDER, which is what keeps the glide
					// alive across a scene change. See bodyRenderOrder.
					bodyRenderOrder(scene.actors).map((actor) => {
						const background = actor.role === "onCourt";
						// Background teammates are colored by their OWN team; the play's
						// actors by the scene team (or the opposing team for a
						// defender/victim).
						const anim = background ? undefined : actorAnim(actor);
						const color = background
							? actor.t === 0
								? awayColor
								: homeColor
							: actor.role === "defender" || actor.role === "victim"
								? opposingColor
								: sceneColor;
						return (
							<BodyOnCourt
								key={actor.pid}
								actor={actor}
								season={season}
								lid={lid}
								color={color}
								background={background}
								anim={anim}
								animKey={anim ? scene.key : undefined}
								nameAbove={background ? undefined : nameAboveFor(actor)}
								size={size}
								sceneMs={scene.ms ?? sceneMs}
							/>
						);
					})
				: null}

			{/* The play line, beside the action - placed past the edge of the whole
			    player cluster so it never covers a face. Skipped entirely on a
			    textless beat that develops a possession (kinds "advance" and
			    "swing"), which shows movement only. */}
			{scene && scene.text ? (
				<div
					className="position-absolute"
					style={{
						top: `${textTopPct}%`,
						...(bubbleGoesRight
							? { left: `${bubbleEdgePct}%` }
							: { right: `${100 - bubbleEdgePct}%` }),
						transform: "translateY(-50%)",
						maxWidth: "40%",
						background: "rgba(0,0,0,0.82)",
						color: "#fff",
						borderLeft: `3px solid ${sceneColor}`,
						borderRadius: 3,
						padding: "2px 8px",
						fontSize: "clamp(10px, 2cqw, 15px)",
						fontWeight: 500,
						lineHeight: 1.25,
						pointerEvents: "none",
						zIndex: 3,
					}}
				>
					{scene.text}
					{scene.score ? (
						<div style={{ marginTop: 2, textAlign: "center" }}>
							{scene.score}
						</div>
					) : null}
				</div>
			) : null}
		</div>
	);
};

export default LiveCourt;
