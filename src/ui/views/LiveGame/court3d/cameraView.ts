import {
	type Camera,
	cameraAt,
	depthOf,
	type Framing,
	project,
	type SeatHere,
	type Shot,
} from "./camera.ts";
import {
	CAMERA_BACK,
	type CameraSettings,
	type CameraSpot,
} from "./cameraSetting.ts";
import type { Seats } from "./seatMap.ts";
import { COURT_H, COURT_W, type Pt3 } from "./geometry.ts";

// THE CAMERA WHEREVER WHOEVER IS WATCHING PUTS IT (see cameraSetting.ts):
// up over the floor, down at courtside, behind a basket, in a corner,
// straight overhead - each a real camera in true perspective, stood
// somewhere in the building, panning and zooming after the play, or in
// close on one man wherever he goes. (The one called Broadcast, the game's
// first, is camera.ts's MAIN_RIG.)
//
// Where one stands, round the floor (see standAt):
// - `around` (degrees): which way from the middle of the floor - 0 the near
//   sideline, where the broadcast's camera is; 90 the right end, -90 the
//   left; 180 the far side, the benches'.
// - `back` (feet): how far out from the edge of the floor that way - into
//   the stands; less than none, out over the floor.
// - `height` (feet) off the floor.
// - `slide`: how far it goes along its side with what it follows (0 not at
//   all, a fixed camera panning; 1 all the way, on a rail).
// - `width` (feet): how wide a slice it shows where it looks - the
//   operator zooming to keep it so, near or far.
// - `ends`: round to whichever end the ball is at (`around` on that end's
//   side), and back when it goes up the floor - a cut, the way a broadcast
//   cuts from one end's camera to the other's.
// - `tv`: his shot framed the way the man on a broadcast's game camera has
//   it (see tvCamera.ts) - `width` with the offense set, wider or in closer
//   as the play goes.
// - `over`: stood over what it follows, `back` off straight over it, not
//   round the floor (a camera on wires).
export type Stand = {
	around: number;
	back: number;
	height: number;
	slide: number;
	width: number;
	ends?: true;
	over?: true;
	tv?: true;
	seat?: Sat;
};
// - `seat`: sat in one, in the stands (see seatStand): which, and how wide he sees (degrees, across a picture as wide as a TV's).
export type Sat = { seat: SeatHere; wide: number };

export const SPOT_STANDS: Record<
	Exclude<CameraSpot, "broadcast" | "seat">,
	Stand
> = {
	// The game's own unless another is picked (see cameraSetting.ts): a real
	// broadcast's game camera, never moving from midcourt: between
	// where NBA arenas have theirs, solved from the painted lines of their
	// floors on film (the Clippers 74 ft back from the near sideline and 34 up,
	// the Warriors 90 and 34, the Lakers 105 and 38; each within a few feet of
	// midcourt) - looking down on the floor as steeply as the highest of them,
	// the Clippers', does: the five men a side easiest told apart.
	tv: { around: 0, back: 95, height: 42, slide: 0, width: 50, tv: true },
	// Up over the near side, looking down on the whole set - the way a
	// coach's film is shot (under the scoreboard's height, not looking
	// down through it).
	high: { around: 0, back: 22, height: 48, slide: 0.85, width: 64 },
	// Down in the front row, at the eyes of a fan sat courtside, a phone held
	// up and in on the play (as real courtside phone clips have it: eyes level
	// with the men's chests, players filling the picture, a man stepping out
	// of bounds right in front of it).
	courtside: { around: 0, back: 5.5, height: 4.8, slide: 1, width: 32 },
	// Down low behind the baseline at the ball's end, beside the basket's
	// stanchion on the near side (clear of it, and of the photographers along
	// the baseline), a man's height off the floor, the play coming at it - the
	// way a broadcast's baseline camera has it.
	baseline: {
		around: 85,
		back: 6,
		height: 6,
		slide: 0,
		width: 28,
		ends: true,
	},
	// Up in the lower stands on the near side toward the ball's end, across
	// at the basket and the men round it (a broadcast's "slash" camera).
	corner: {
		around: 40,
		back: 18,
		height: 18,
		slide: 0.15,
		width: 44,
		ends: true,
	},
	// Up behind the far basket, off to the near side of it (its backboard and
	// shot clock out of the picture), looking the length of the floor at the
	// play - the other end's, round again when the ball comes back.
	end: {
		around: -75,
		back: 20,
		height: 26,
		slide: 0.2,
		width: 50,
		ends: true,
	},
	// On wires over the play (down under the scoreboard over the middle of
	// the floor).
	overhead: {
		around: 0,
		back: 9,
		height: 46,
		slide: 1,
		width: 54,
		over: true,
	},
};

export const SPOT_NAMES: Record<CameraSpot, string> = {
	broadcast: "Broadcast",
	tv: "TV",
	high: "High",
	courtside: "Courtside",
	baseline: "Baseline",
	corner: "Corner",
	end: "End",
	overhead: "Overhead",
	seat: "Seat",
};

// How far back one may be stood, that way round the floor: out where the
// broadcast's cameras are on the near side, whose stands are not drawn for a
// camera up in them (see bowlGl.ts nearShown) - to the front of the upper
// deck anywhere else.
const NEAR_AROUND = 20;
const DECK_FRONT = 70;
export const backMost = (around: number): number =>
	Math.abs(around) <= NEAR_AROUND ? CAMERA_BACK.max : DECK_FRONT;

// A spot as whoever is watching has moved it (see CameraSettings.tweaks),
// and how far in it is.
export const standOf = (settings: CameraSettings): Stand | undefined => {
	if (settings.spot === "broadcast") {
		return undefined;
	}
	// (In a building with no seats of its own yet: the game's own.)
	if (settings.spot === "seat") {
		return SPOT_STANDS.tv;
	}
	const t = settings.tweaks[settings.spot] ?? {};
	const st: Stand = { ...SPOT_STANDS[settings.spot] };
	if (t.around !== undefined) {
		st.around = t.around;
	}
	if (t.back !== undefined) {
		st.back = t.back;
	}
	st.back = Math.min(st.back, backMost(st.around));
	if (t.height !== undefined) {
		st.height = t.height;
	}
	if (t.ends === true) {
		st.ends = true;
	} else if (t.ends === false) {
		delete st.ends;
	}
	return st;
};
export const lensOf = (settings: CameraSettings): number =>
	settings.spot === "broadcast"
		? settings.zoom
		: (settings.tweaks[settings.spot]?.lens ?? 1);

// FROM A SEAT, as whoever is sat in it has it: his eyes this far up from the
// pan of it (a tall man sat up straight: over the heads in the next few rows
// down to the floor) and out in front of its back, what he sees as wide as looks
// natural on a screen - in closer with his lens, as with a pair of
// binoculars.
const EYES_UP = 3.3;
const EYES_OUT = 0.35;
const SEES = 58;
export const seatStand = (
	{ seat, unit }: Seats,
	at: number,
	lens: number,
	// (So much higher, for a sight of the court: see sightLine.ts.)
	up = 0,
): Stand => {
	const a = (seat[at * 4 + 3]! / 32767) * Math.PI;
	const face = { x: Math.cos(a), y: Math.sin(a) };
	const his = {
		x: seat[at * 4]! * unit,
		y: seat[at * 4 + 1]! * unit,
		z: seat[at * 4 + 2]! * unit,
	};
	const eye = {
		x: his.x + face.x * EYES_OUT,
		y: his.y + face.y * EYES_OUT,
		z: his.z + EYES_UP + up,
	};
	return {
		around: 0,
		back: 0,
		height: eye.z,
		slide: 0,
		width: 40,
		seat: { seat: { at: his, face, eye }, wide: across(SEES, 1 / lens) },
	};
};
// (He turns his head to the play, not all the way after it.)
const HEAD_X = 0.85;
const HEAD_Y = 0.6;

const MID_X = COURT_W / 2;
const MID_Y = COURT_H / 2;
const RAD = Math.PI / 180;
// An angle (degrees) `k` times as wide across the picture.
const across = (deg: number, k: number) =>
	(2 * Math.atan(Math.tan((deg / 2) * RAD) * k)) / RAD;
// (On a picture taller than a TV's, not so wide, but more of it than its
// width has it.)
const TV_ASPECT = 16 / 9;

// How far from the middle of the floor its edge is, the way `a` (radians)
// goes: out to a sideline, a baseline, or a corner.
const edgeOf = (a: number): number => {
	const s = Math.abs(Math.sin(a));
	const c = Math.abs(Math.cos(a));
	return Math.min(
		s > 1e-6 ? MID_X / s : Infinity,
		c > 1e-6 ? MID_Y / c : Infinity,
	);
};

// WHERE IN THE BUILDING A CAMERA MAY BE: in the air, not in the seats, nor
// among the men on the floor (one going by would be blown up over the whole
// picture), nor in a basket's stanchion, nor up in the scoreboard over the
// middle of the floor.
//
// The stands' front is this far (feet) out from the floor's edge, and they
// rise so much a foot further back - a fan's head this far over his seat,
// with room to spare. Over the floor, over the men's heads (and the rims);
// out of bounds, coming down to courtside height.
const STANDS_OUT = 12;
// (The lower stands go back so far; behind them a floor of suites, where the
// broadcast's cameras are.)
const STANDS_BACK = 64;
const STANDS_RISE = 0.5;
const STANDS_FIRST = 3;
const OVER_FANS = 6;
const OVER_MEN = 13;
const COURTSIDE_LOW = 4;
// Clear of the men run out of bounds (feet out - they go no further than
// 3.9: see stepper.ts), and down to courtside height so much further out.
const OUT_CLEAR = 4.2;
const OUT_DOWN = 0.8;
// The scoreboard's footprint over the floor (feet: the widest of them),
// how high its bottom is, and how fast a camera may rise again outside it.
const BOARD = { x0: 18, x1: 76, y0: 6, y1: 44, under: 21, rise: 2.5 };
// The roof, near enough.
const HIGHEST = 100;

// The basket's stanchion behind each baseline (see stanchionModel.ts): from
// the backboard, so far in over the floor, to its base, so far back; so
// wide either side of the basket (with room to spare); and over its top,
// coming down to nothing so far out to its side.
const STANCHION_CLEAR = {
	inside: 5,
	back: 12.6,
	half: 3.6,
	over: 14.5,
	ramp: 1,
};

const lowestOff = (x: number, y: number): number => {
	const dx = Math.max(0, x - COURT_W, -x);
	const dy = Math.max(0, y - COURT_H, -y);
	const out = Math.hypot(dx, dy);
	if (out <= OUT_CLEAR) {
		return OVER_MEN;
	}
	if (out <= OUT_CLEAR + OUT_DOWN) {
		const u = (out - OUT_CLEAR) / OUT_DOWN;
		return OVER_MEN + (COURTSIDE_LOW - OVER_MEN) * u;
	}
	if (out <= STANDS_OUT) {
		return COURTSIDE_LOW;
	}
	return Math.max(
		COURTSIDE_LOW,
		STANDS_FIRST +
			OVER_FANS +
			(Math.min(out, STANDS_BACK) - STANDS_OUT) * STANDS_RISE,
	);
};
export const lowestAt = (x: number, y: number): number => {
	const low = lowestOff(x, y);
	const behind = Math.max(x - COURT_W, -x);
	const side = Math.abs(y - MID_Y) - STANCHION_CLEAR.half;
	if (
		behind > -STANCHION_CLEAR.inside &&
		behind < STANCHION_CLEAR.back &&
		side < STANCHION_CLEAR.ramp
	) {
		return Math.max(
			low,
			STANCHION_CLEAR.over * (1 - Math.max(0, side) / STANCHION_CLEAR.ramp),
		);
	}
	return low;
};
export const highestAt = (x: number, y: number): number => {
	const bx = Math.max(0, BOARD.x0 - x, x - BOARD.x1);
	const by = Math.max(0, BOARD.y0 - y, y - BOARD.y1);
	return Math.min(HIGHEST, BOARD.under + Math.hypot(bx, by) * BOARD.rise);
};
export const inTheAir = (p: Pt3): Pt3 => {
	const lo = lowestAt(p.x, p.y);
	const hi = highestAt(p.x, p.y);
	return { ...p, z: Math.max(lo, Math.min(hi, p.z)) };
};

// Never looking straight down: at least this far off over its own height
// from straight over what it looks at, out its own way (`around`).
const LEAST_OFF = 0.18;

// Where a camera stood so stands, looking at `look` - `end` the end the ball
// is at (1 the right, -1 the left), for one that goes round to it.
export const standAt = (
	st: Stand,
	look: { x: number; y: number },
	end: number,
): Pt3 => {
	if (st.seat) {
		return st.seat.seat.eye;
	}
	const a = (st.ends && end < 0 ? -st.around : st.around) * RAD;
	// Out its way, and along its side (to its right, looking in).
	const ux = Math.sin(a);
	const uy = Math.cos(a);
	const vx = Math.cos(a);
	const vy = -Math.sin(a);
	let x: number;
	let y: number;
	if (st.over) {
		x = look.x + ux * st.back;
		y = look.y + uy * st.back;
	} else {
		const out = edgeOf(a) + st.back;
		const along = st.slide * ((look.x - MID_X) * vx + (look.y - MID_Y) * vy);
		x = MID_X + ux * out + vx * along;
		y = MID_Y + uy * out + vy * along;
	}
	// (Never round on the far side of what it looks at, the picture turned
	// over; nor straight over it.)
	const off = (x - look.x) * ux + (y - look.y) * uy;
	const least = Math.max(2, LEAST_OFF * st.height);
	if (off < least) {
		x += ux * (least - off);
		y += uy * (least - off);
	}
	return inTheAir({ x, y, z: st.height });
};

// The lens: never wider than this across (degrees), nor narrower - however
// near or far what it looks at is.
const WIDEST = 80;
const NARROWEST = 8;
// Where what it looks at goes down the picture: a little below the middle,
// for the rim and the men's heads over the floor they stand on.
export const OWN_FRAMING: Framing = { narrow: 0.52, wide: 0.55 };

// THE FLOOR AS A CAMERA THAT STAYS WHERE IT IS STOOD HAS IT: where it is,
// and any point as so far `along` to its right and `out` in front of it
// (feet, on the flat) - and back again. The middle of the floor is `mid`
// out from it, the edge nearest it `edge`.
export const standFrame = (st: Stand, end: number) => {
	const pos = standAt(st, { x: MID_X, y: MID_Y }, end);
	const a = (st.ends && end < 0 ? -st.around : st.around) * RAD;
	const ux = Math.sin(a);
	const uy = Math.cos(a);
	const mid = (pos.x - MID_X) * ux + (pos.y - MID_Y) * uy;
	return {
		pos,
		mid,
		edge: Math.max(1, mid - edgeOf(a)),
		along: (x: number, y: number) => (x - pos.x) * uy - (y - pos.y) * ux,
		out: (x: number, y: number) => (pos.x - x) * ux + (pos.y - y) * uy,
		at: (along: number, out: number) => ({
			x: pos.x + along * uy - out * ux,
			y: pos.y - along * ux - out * uy,
		}),
	};
};

// The camera itself: stood where `st` has it, looking where the operator
// has it looking (`op`), as wide there as it has it.
export const standCamera = (
	st: Stand,
	op: { camX: number; camY: number; camZ: number; camW: number },
	end: number,
	viewW: number,
	viewH: number,
): Camera => {
	const look = { x: op.camX, y: op.camY, z: op.camZ };
	const pos = standAt(st, look, end);
	const depth = Math.hypot(look.x - pos.x, look.y - pos.y, look.z - pos.z);
	const wide = st.seat
		? 2 *
			depth *
			Math.tan((st.seat.wide / 2) * RAD) *
			Math.min(1.1, Math.sqrt(viewW / viewH / TV_ASPECT))
		: op.camW;
	const width = Math.min(
		2 * depth * Math.tan((WIDEST / 2) * RAD),
		Math.max(2 * depth * Math.tan((NARROWEST / 2) * RAD), wide),
	);
	const cam = cameraAt(
		pos,
		{ x: look.x, y: look.y, z: look.z, width },
		viewW,
		viewH,
		false,
		OWN_FRAMING,
	);
	if (st.seat) {
		cam.seat = st.seat.seat;
	}
	return cam;
};

// Which end the ball is at, for a camera that goes round to it: the one it
// was at until what it follows is well over half court.
const END_OVER = 4;
export const endFor = (was: number, x: number): number =>
	x > MID_X + END_OVER ? 1 : x < MID_X - END_OVER ? -1 : was < 0 ? -1 : 1;

// WHAT IT FOLLOWS: the play - the ball and the men round it, on ahead to
// where the ball is going (`ahead`: where it will be along the floor) - or
// one man, in close on him, while he is on the floor.
export type Followed = {
	x: number;
	y: number;
	z: number;
	// On one man (his pid), not the play.
	pid?: number;
};
// How wide a slice of the floor in close on one man is, and how high up
// him it looks; how much of the play is the ball's (the rest the men's).
export const ON_HIM_WIDTH = 22;
const ON_HIM_Z = 4.2;
const BALL_SHARE_X = 0.62;
const BALL_SHARE_Y = 0.55;
const PLAY_Z = 3;
// On toward where the ball is going (see aimFor's LEAD_*).
const LEAD_FROM = 6;
const LEAD_K = 0.6;
export const followedAt = (
	players: readonly { pid: number; x: number; y: number; z: number }[],
	ball: { x: number; y: number },
	pid: number | undefined,
	ahead?: number,
	// How much it is on the ball (0 to 1): none once the game is over, on
	// the men alone (see scene.ts onBall).
	onBall = 1,
): Followed => {
	if (pid !== undefined) {
		const him = players.find((p) => p.pid === pid);
		if (
			him &&
			him.x > -6 &&
			him.x < COURT_W + 6 &&
			him.y > -1.5 &&
			him.y < COURT_H + 6
		) {
			return { x: him.x, y: him.y, z: ON_HIM_Z + him.z * 0.5, pid };
		}
	}
	let sx = 0;
	let sy = 0;
	let n = 0;
	for (const p of players) {
		if (p.y > -1.5 && p.y < COURT_H + 1.5) {
			sx += p.x;
			sy += p.y;
			n += 1;
		}
	}
	// (Nobody left on the floor once it is over: its middle.)
	const mx = n > 0 ? sx / n : onBall > 0 ? ball.x : COURT_W / 2;
	const my = n > 0 ? sy / n : onBall > 0 ? ball.y : COURT_H / 2;
	const bx = BALL_SHARE_X * onBall;
	const by = BALL_SHARE_Y * onBall;
	let x = ball.x * bx + mx * (1 - bx);
	if (ahead !== undefined) {
		const d = ahead - ball.x;
		x += Math.sign(d) * Math.max(0, Math.abs(d) - LEAD_FROM) * LEAD_K * onBall;
	}
	return {
		x,
		y: ball.y * by + my * (1 - by),
		z: PLAY_Z,
	};
};

// What the operator is asked to look at, and how wide.
export const ownShot = (
	f: Followed,
	st: Stand | undefined,
	lens: number,
): Shot => {
	const width = f.pid === undefined ? (st?.width ?? 0) : ON_HIM_WIDTH;
	const turns = st?.seat && f.pid === undefined;
	return {
		x: turns ? MID_X + (f.x - MID_X) * HEAD_X : f.x,
		y: turns ? MID_Y + (f.y - MID_Y) * HEAD_Y : f.y,
		z: f.z,
		width: width / lens,
		loose: true,
	};
};

// How quickly the operator goes after what it follows (a second): the play
// as the broadcast's does (camera.ts CAM_PAN); one man in close quicker, or
// he is gone out of the picture before it catches up.
export const FOLLOW_RATES = {
	play: { pan: 5.6, across: 4.2 },
	him: { pan: 8, across: 8 },
	// (The man on the broadcast's camera, who zooms once and holds it: see
	// tvCamera.ts.)
	tv: { pan: 5.6, across: 4.2, zoom: 2.2 },
	// (A head turning, not a camera on its mount.)
	seat: { pan: 3.4, across: 3 },
} as const;

// WHETHER THE NEAR SIDE OF THE BUILDING IS IN THE PICTURE (the stands
// behind the broadcast's camera, which it never sees): any of it in front of
// a camera stood anywhere but up in them - for the stands drawn without the
// graphics card, which leave them out unless asked.
const NEAR_SEEN: { y: number; z: number }[] = [
	{ y: COURT_H + 14, z: 6 },
	{ y: COURT_H + 40, z: 22 },
];
const NEAR_ALONG = [-12, 20, MID_X, COURT_W - 20, COURT_W + 12];
export const nearInSight = (cam: Camera): boolean => {
	if (cam.upright) {
		return false;
	}
	for (const { y, z } of NEAR_SEEN) {
		for (const x of NEAR_ALONG) {
			const p = { x, y, z };
			if (depthOf(cam, p) < 1) {
				continue;
			}
			const q = project(cam, p);
			if (
				q.x > -0.1 * cam.viewW &&
				q.x < 1.1 * cam.viewW &&
				q.y > -0.1 * cam.viewH &&
				q.y < 1.1 * cam.viewH
			) {
				return true;
			}
		}
	}
	return false;
};
