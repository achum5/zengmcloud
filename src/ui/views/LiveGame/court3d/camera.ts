import type { Moment } from "./scene.ts";
import { COURT_H, COURT_W, type Pt, type Pt3 } from "./geometry.ts";

// THE CAMERA.
//
// A broadcast camera high above the near sideline, panning and zooming to
// follow the play - a real perspective camera, so the far sideline is narrower
// than the near one, the rims rise above their spots on the floor, and a
// player running toward the camera grows.
//
// World units are feet: x along the court (0 at the left baseline), y across
// it (0 at the far sideline, 50 at the near one), z up off the floor.

export type SeatHere = { at: Pt3; face: Pt; eye: Pt3 };
export type Camera = {
	pos: Pt3;
	right: Pt3;
	up: Pt3;
	fwd: Pt3;
	// Focal length, in screen px.
	f: number;
	cx: number;
	cy: number;
	viewW: number;
	viewH: number;
	// Upright: the floor is seen in perspective, but everything standing on it
	// rises straight up the screen at its full height (see project).
	upright: boolean;
	// How far off what it looks at is (feet, straight out from it).
	to?: number;
	// How far out past the near sideline its picture ever comes (feet: see
	// tvCamera.ts tvFoot), if it is known.
	foot?: number;
	// Sat in a seat of the building - where it is, the way it faces: all that
	// is in front of it is in the picture.
	seat?: SeatHere;
};

const sub = (a: Pt3, b: Pt3): Pt3 => ({
	x: a.x - b.x,
	y: a.y - b.y,
	z: a.z - b.z,
});
const dot = (a: Pt3, b: Pt3) => a.x * b.x + a.y * b.y + a.z * b.z;
const norm = (a: Pt3): Pt3 => {
	const l = Math.hypot(a.x, a.y, a.z) || 1;
	return { x: a.x / l, y: a.y / l, z: a.z / l };
};

// Where the camera stands: the main camera high above the near sideline,
// looking down on the half court the way an arcade game does, or the replay
// camera courtside - up in the first rows, high enough to see the play over
// the men on the near side of the floor (lower, they stood in front of it).
// `slide` is how far it tracks along the sideline with the play (the rest
// it pans). The main camera slides all the way, never turning - straight
// across the floor, like an arcade game's - which also lets the floor and
// the stands be drawn a row at a time (see planes.ts). It is upright: from that high, true perspective would squash
// every player into the floor, so the floor alone keeps it and the players,
// the ball and the baskets stand up on it at their full height - the way a
// cartoon court is drawn.
export type Rig = {
	back: number;
	high: number;
	slide: number;
	upright: boolean;
	// Or stood just there, wherever the shot is (a camera that does not
	// track along the sideline: down on the baseline, say).
	at?: Pt3;
};
export const MAIN_RIG: Rig = { back: 70, high: 62, slide: 1, upright: true };
export const REPLAY_RIG: Rig = {
	back: 24,
	high: 14,
	slide: 0.92,
	upright: false,
};
// The replay's second angle, a dunk's slam: from behind the baseline, off
// the near side of the basket and up over the heads of the men under it -
// looking up the lane at the rim, the backboard square over him. (It slides
// past the rim it looks at: round the end, not along the side. Lower and
// out in the corner, the men nearest it stood in front of him.)
export const BASELINE_RIG: Rig = {
	back: -8,
	high: 14,
	slide: 1.6,
	upright: false,
};

// Where the camera looks: a point on the court (x), how wide a slice of the
// floor fits across the screen there (feet), how far across the court the
// middle of the picture is (y), and how high (z, the floor if unset).
export type Shot = {
	x: number;
	width: number;
	y: number;
	z?: number;
	// Following the play in closer than the whole floor (see zoomedOn): it
	// looks across the floor where this says, not where the whole floor
	// would have it.
	loose?: true;
	// Where the point it looks at sits down the picture (a share of its
	// height) - its own framing (see Framing): what it is on kept clear of a
	// graphic along the foot of it.
	sit?: number;
};

// Where the point it looks at sits down the picture (a share of its
// height), on a squarer (phone) picture and on a wider one: a little below
// the middle, leaving room above for the rims and the stands - less so on a
// squarer picture, which would otherwise be mostly crowd. (Each sport frames
// its own: see field3d/camera.ts.)
export type Framing = { narrow: number; wide: number };
// (From this many times as wide as it is high, a wide one.)
export const WIDE_FROM = 1.5;
export const COURT_FRAMING: Framing = { narrow: 0.47, wide: 0.56 };

// A camera stood at `pos`, looking at `shot` - any sport's, from anywhere.
export const cameraAt = (
	pos: Pt3,
	shot: Shot,
	viewW: number,
	viewH: number,
	upright: boolean,
	framing: Framing = COURT_FRAMING,
): Camera => {
	// Upright, the camera aims at the floor under the point it looks at, and
	// the picture is moved down to bring the point itself to the middle.
	const lift = shot.z ?? 2;
	const target = { x: shot.x, y: shot.y, z: upright ? 0 : lift };
	const fwd = norm(sub(target, pos));
	// Level: right is horizontal, up is square to both.
	const right = norm({ x: -fwd.y, y: fwd.x, z: 0 });
	let up = {
		x: fwd.y * right.z - fwd.z * right.y,
		y: fwd.z * right.x - fwd.x * right.z,
		z: fwd.x * right.y - fwd.y * right.x,
	};
	if (up.z < 0) {
		up = { x: -up.x, y: -up.y, z: -up.z };
	}
	const depth = dot(sub(target, pos), fwd);
	const f = (viewW * depth) / shot.width;
	return {
		pos,
		right,
		up: norm(up),
		fwd,
		f,
		cx: viewW / 2,
		cy:
			viewH *
				(shot.sit ??
					(viewW / viewH < WIDE_FROM ? framing.narrow : framing.wide)) +
			(upright ? (lift * f) / depth : 0),
		viewW,
		viewH,
		upright,
		to: depth,
	};
};

export const makeCamera = (
	shot: Shot,
	viewW: number,
	viewH: number,
	rig: Rig = MAIN_RIG,
): Camera =>
	cameraAt(
		// It slides along the sideline as well as panning, so the far end of
		// the floor is never seen at too steep an angle.
		rig.at ?? {
			x: COURT_W / 2 + (shot.x - COURT_W / 2) * rig.slide,
			y: COURT_H + rig.back,
			z: rig.high,
		},
		shot,
		viewW,
		viewH,
		rig.upright,
	);

// The same camera for a picture `w` x `h` drawn of what it sees (one of a
// size of its own - see gpu/focus.ts): everything where it was on the
// picture, at that size. (Every point worked out on the picture is in the
// camera's own pixels - see project - so a picture drawn at any other size
// has to have its camera made for that size.)
export const cameraSized = (cam: Camera, w: number, h: number): Camera => {
	const k = w / cam.viewW;
	return {
		...cam,
		f: cam.f * k,
		cx: cam.cx * k,
		cy: cam.cy * (h / cam.viewH),
		viewW: w,
		viewH: h,
	};
};

export type Projected = {
	x: number;
	y: number;
	depth: number;
	// Screen px per foot, at that depth.
	k: number;
};

// (The way to it from the camera as three plain numbers, not a point made
// and thrown away: asked many thousands of times a frame.)
export const project = (cam: Camera, p: Pt3): Projected =>
	projectTo(cam, p.x, p.y, p.z, { x: 0, y: 0, depth: 0, k: 0 });
// The same, of a point as three plain numbers, into `out` - for those asked
// over and over every frame that keep none of it: on a phone the page's
// own time goes on clearing away what each frame made and threw away.
export const projectTo = (
	cam: Camera,
	px: number,
	py: number,
	pz: number,
	out: Projected,
): Projected => {
	const { pos, fwd, right, up } = cam;
	const dx = px - pos.x;
	const dy = py - pos.y;
	if (cam.upright) {
		// The spot on the floor beneath it, in perspective; then straight up
		// the screen by its height, at the floor's scale there.
		const dz = -pos.z;
		const depth = Math.max(0.5, dx * fwd.x + dy * fwd.y + dz * fwd.z);
		const k = cam.f / depth;
		out.x = cam.cx + (dx * right.x + dy * right.y + dz * right.z) * k;
		out.y = cam.cy - (dx * up.x + dy * up.y + dz * up.z + pz) * k;
		out.depth = depth;
		out.k = k;
		return out;
	}
	const dz = pz - pos.z;
	const depth = Math.max(0.5, dx * fwd.x + dy * fwd.y + dz * fwd.z);
	const k = cam.f / depth;
	out.x = cam.cx + (dx * right.x + dy * right.y + dz * right.z) * k;
	out.y = cam.cy - (dx * up.x + dy * up.y + dz * up.z) * k;
	out.depth = depth;
	out.k = k;
	return out;
};

// How far in front of the camera a point is (negative: behind it) - upright,
// the spot on the floor beneath it, so what stands nearer is drawn over.
export const depthOf = (cam: Camera, p: Pt3): number =>
	depthAt(cam, p.x, p.y, p.z);
// (The same, of three plain numbers.)
export const depthAt = (
	cam: Camera,
	px: number,
	py: number,
	pz: number,
): number => {
	const { pos, fwd } = cam;
	const dz = cam.upright ? -pos.z : pz - pos.z;
	return (px - pos.x) * fwd.x + (py - pos.y) * fwd.y + dz * fwd.z;
};

// THE TOP OF WHAT IS STOOD UP, HOW FAR OFF. A picture stood up in the world,
// its foot `foot` from the camera (see depthOf) and drawn `h` px tall from
// `y` down: where the line of sight through its top meets it, stood upright
// as a man is. From above his head is nearer than his feet, from below
// further - not as far off as his feet, which leans him back flat to the
// lens and puts his head through the wall behind him. One over it goes
// evenly up the picture, so a card given the two ends has it all between.
// (From straight over him no line of sight meets him: his head no nearer
// than he is tall, and no further.) Upright, all of him is where his feet are (see
// project).
export const topDepth = (
	cam: Camera,
	foot: number,
	y: number,
	h: number,
): number => {
	if (cam.upright) {
		return foot;
	}
	const { fwd, up } = cam;
	const flat = Math.hypot(fwd.x, fwd.y);
	const lean = flat > 0 ? (up.x * fwd.x + up.y * fwd.y) / flat : 0;
	const head = flat + ((cam.cy - y) / cam.f) * lean;
	const feet = flat + ((cam.cy - y - h) / cam.f) * lean;
	const tall = (foot * h) / cam.f;
	const top =
		head > 0 && feet > 0 ? (foot * feet) / head : fwd.z < 0 ? 0 : Infinity;
	return Math.max(0.5, Math.min(foot + tall, Math.max(foot - tall, top)));
};

// THE WHOLE FLOOR IN THE PICTURE.
//
// However the main camera follows the play, it never goes so tight that a
// sideline leaves the picture: the near sideline sits just above the bottom
// edge, and the far one, with the heads of the players on it, below the top.
// For a picture of a given shape (width over height) that sets the narrowest
// shot across the floor there can be, and - for any shot at least that wide -
// the line across the floor to aim at. (In tighter than that - a free throw,
// when nothing is going on out by the sidelines - it zooms in on the middle
// of the floor: the line down the middle of it kept where the whole floor
// has it.)
const FIT_TOP = 0.05;
const FIT_BOTTOM = 0.985;

const edgesAt = (aspect: number, width: number, y: number) => {
	const cam = makeCamera({ x: COURT_W / 2, width, y }, aspect * 100, 100);
	return {
		top: project(cam, { x: COURT_W / 2, y: -0.5, z: 7 }).y / 100,
		bottom: project(cam, { x: COURT_W / 2, y: COURT_H + 0.5, z: 0 }).y / 100,
	};
};

// Aiming nearer the camera moves the floor up the picture: the aim that
// puts the near sideline right at the bottom.
const aimY = (aspect: number, width: number): number => {
	let lo = -10;
	let hi = COURT_H + 10;
	for (let i = 0; i < 28; i++) {
		const mid = (lo + hi) / 2;
		if (edgesAt(aspect, width, mid).bottom > FIT_BOTTOM) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	return (lo + hi) / 2;
};

// In tighter than the whole floor: the aim that keeps the line down the
// middle of the floor `at` (a share of the way down the picture) - where
// the whole floor has it, and up to TIGHT_LOWER of the picture lower by a
// shot TIGHT_OVER of the whole floor's width tighter.
const TIGHT_LOWER = 0.085;
const TIGHT_OVER = 0.33;
const tightY = (aspect: number, width: number, at: number): number => {
	let lo = -10;
	let hi = COURT_H + 10;
	for (let i = 0; i < 28; i++) {
		const mid = (lo + hi) / 2;
		const cam = makeCamera(
			{ x: COURT_W / 2, width, y: mid },
			aspect * 100,
			100,
		);
		if (project(cam, { x: COURT_W / 2, y: COURT_H / 2, z: 0 }).y / 100 > at) {
			lo = mid;
		} else {
			hi = mid;
		}
	}
	return (lo + hi) / 2;
};

export type CourtFit = {
	min: number;
	y: (width: number) => number;
	// The picture's shape (width over height).
	aspect?: number;
};
const fits = new Map<number, CourtFit>();
export const courtFit = (aspect: number): CourtFit => {
	const key = Math.round(aspect * 100);
	let fit = fits.get(key);
	if (!fit) {
		const a = key / 100;
		// Wider shows the far side's heads lower in the picture.
		let lo = 10;
		let hi = 200;
		for (let i = 0; i < 28; i++) {
			const mid = (lo + hi) / 2;
			if (edgesAt(a, mid, aimY(a, mid)).top < FIT_TOP) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		const min = hi;
		const ys = new Map<number, number>();
		const tight = new Map<number, number>();
		let middle: number | undefined;
		fit = {
			min,
			aspect: a,
			y: (width) => {
				if (width >= min) {
					const w = Math.round(width * 4) / 4;
					let y = ys.get(w);
					if (y === undefined) {
						y = aimY(a, Math.max(min, w));
						ys.set(w, y);
					}
					return y;
				}
				if (middle === undefined) {
					const cam = makeCamera(
						{ x: COURT_W / 2, width: min, y: aimY(a, min) },
						a * 100,
						100,
					);
					middle =
						project(cam, { x: COURT_W / 2, y: COURT_H / 2, z: 0 }).y / 100;
				}
				const w = Math.round(width * 4) / 4;
				let y = tight.get(w);
				if (y === undefined) {
					// (In closer, the middle of the floor a little lower in the
					// picture, for room over the rim.)
					const k = Math.min(1, Math.max(0, (min - w) / (min * TIGHT_OVER)));
					y = tightY(a, Math.min(min, w), middle + TIGHT_LOWER * k);
					tight.set(w, y);
				}
				return y;
			},
		};
		fits.set(key, fit);
	}
	return fit;
};

// THE OPERATOR: where the camera is looking, moving on toward where it is
// asked to look (a Shot) a frame at a time - an operator's pan and zoom,
// eased into and out of, never a lurch when what it is following jumps -
// or, at a cut, straight there.
//
// How quickly it pans and zooms after what it follows (per second): as
// quick as a first look's lag would be, but getting going and pulling up
// smoothly.
export const CAM_PAN = 5.6;
export const CAM_ZOOM = 3.2;
// How far (a share of the width of the shot) the play may wander off the
// middle of it before the main camera pans after it (see operate's hold).
export const CAM_HOLD = 0.045;
// Critically damped: from where it is and how fast it is going (`v`), on
// toward `to` over `secs` - exact, however long the step.
export const follow = (
	x: number,
	v: number,
	to: number,
	w: number,
	secs: number,
): [number, number] => {
	const y = x - to;
	const e = Math.exp(-w * secs);
	const k = (v + w * y) * secs;
	return [to + (y + k) * e, (v - w * k) * e];
};
// THE SAME AT ANY FRAME RATE. Asked each frame where to look, the camera
// went on toward it as if it had been there the whole frame - a frame of a
// phone's 30 a second is four of a 120 Hz screen's, so the two followed the
// same play inches apart (most of a foot on a fast break). Toward where it
// was asked to look last frame (`from`) sliding steadily on to where it is
// asked now, it follows the same play the same way at any frame rate (to
// within a third of an inch: see camera.test.ts). Exact, however long the
// step.
export const followOn = (
	x: number,
	v: number,
	from: number,
	to: number,
	w: number,
	secs: number,
): [number, number] => {
	if (!(secs > 0)) {
		return [x, v];
	}
	// (Lagging a target moving steadily at `b` by 2b/w, once settled.)
	const b = (to - from) / secs;
	const z = x - from + (2 * b) / w;
	const u = v - b;
	const e = Math.exp(-w * secs);
	const k = u + w * z;
	return [to - (2 * b) / w + (z + k * secs) * e, b + (u - w * k * secs) * e];
};

// On the dribble, follow the runner more than the bouncing ball.
// The actual ball still controls the edges of the picture.
export const broadcastFocus = ({ ball, players }: Moment) => {
	if (ball.holder !== undefined) {
		for (const st of players) {
			if (st.pid === ball.holder && st.dribble !== undefined) {
				return {
					x: st.x + (ball.x - st.x) * 0.25,
					y: st.y + (ball.y - st.y) * 0.25,
				};
			}
		}
	}
	return ball;
};

// Where it looks along the floor, how wide, across the floor and how high,
// and how fast each is changing (a second).
export type Operator = {
	camX: number;
	camW: number;
	camY: number;
	camZ: number;
	camVX: number;
	camVW: number;
	camVY: number;
	camVZ: number;
	// (Where it was asked to look the step before: see followOn.)
	aimX?: number;
	aimW?: number;
	aimY?: number;
	aimZ?: number;
};

// On toward `aim` over `secs` (straight there on a cut). Following the play
// (`fit` given), the whole floor stays in the picture - never tighter than
// it but for a shot that asks to be (a free throw), never further past
// either end than the stands behind it, and aimed across the floor as the
// whole floor needs. A look round the building and a replay go where they
// ask, up and down and across the floor too.
// HOLDING THE SHOT. An operator does not chase every move the play makes -
// a crossover, a jab step, a man shifting his feet: his shot holds while
// the play stays well in it, and he pans only once it goes on somewhere.
// `hold` (feet along the floor): how far the play may wander off the
// middle of the shot before he goes after it - eased, not a jolt when it
// does (see operate).
export const operate = (
	op: Operator,
	aim: Shot,
	fit: CourtFit | undefined,
	secs: number,
	cut: boolean,
	hold = 0,
	// (How quickly it goes after it along the floor, and across and up and
	// down it - a second: the broadcast's own, unless asked. `zoom`: in and
	// out.)
	rates: { pan: number; across: number; zoom?: number } = {
		pan: CAM_PAN,
		across: CAM_ZOOM,
	},
) => {
	if (cut) {
		op.camX = aim.x;
		op.camW = aim.width;
		op.camY = aim.y;
		op.camZ = aim.z ?? 2;
		op.camVX = 0;
		op.camVW = 0;
		op.camVY = 0;
		op.camVZ = 0;
	} else {
		// (Within `hold` of where it looks, nowhere to go; past it, only the
		// rest of the way.)
		const d = aim.x - op.camX;
		const toX =
			hold > 0
				? op.camX + Math.sign(d) * Math.max(0, Math.abs(d) - hold)
				: aim.x;
		const toZ = aim.z ?? 2;
		[op.camX, op.camVX] = followOn(
			op.camX,
			op.camVX,
			op.aimX ?? toX,
			toX,
			rates.pan,
			secs,
		);
		[op.camW, op.camVW] = followOn(
			op.camW,
			op.camVW,
			op.aimW ?? aim.width,
			aim.width,
			rates.zoom ?? CAM_ZOOM,
			secs,
		);
		[op.camY, op.camVY] = followOn(
			op.camY,
			op.camVY,
			op.aimY ?? aim.y,
			aim.y,
			rates.across,
			secs,
		);
		[op.camZ, op.camVZ] = followOn(
			op.camZ,
			op.camVZ,
			op.aimZ ?? toZ,
			toZ,
			rates.across,
			secs,
		);
		op.aimX = toX;
	}
	if (cut) {
		op.aimX = aim.x;
	}
	op.aimW = aim.width;
	op.aimY = aim.y;
	op.aimZ = aim.z ?? 2;
	if (fit) {
		// Drop only the velocity pushing into a framing limit. Otherwise
		// a pan can keep fighting the next possession after a reversal.
		const minWidth = Math.min(fit.min, aim.width);
		if (op.camW <= minWidth && op.camVW < 0) {
			op.camVW = 0;
		}
		op.camW = Math.max(op.camW, minWidth);
		const before = op.camX;
		op.camX = Math.min(
			COURT_W + 12 - op.camW / 2,
			Math.max(op.camW / 2 - 12, op.camX),
		);
		if ((before - op.camX) * op.camVX > 0) {
			op.camVX = 0;
			op.aimX = op.camX;
		}
		op.camZ = aim.z ?? 2;
		op.camVZ = 0;
		if (!aim.loose) {
			// (Where the whole floor has it look, for whatever comes next
			// without a cut to start from.)
			op.camY = fit.y(op.camW);
			op.camVY = 0;
		}
	}
};

// IN CLOSER ON THE PLAY, as whoever is watching has asked (see
// cameraSetting.ts): `zoom` times in on what the camera would show (`shot`,
// the whole floor's depth in it). That much of the floor no longer fits, so
// it is framed the way the man on the game camera frames it:
//
// - The ball coming up the floor, it goes with it - ahead of it, toward the
//   basket it is going at (as `shot` has it: see aimFor).
// - The offense set up at its basket (`attack`, that basket's spot along
//   the floor), it holds that end the way a broadcast frames a set: the
//   basket well inside the picture - its board, its stand and the baseline
//   behind it all in it, not cut off at the edge - and the play out in
//   front of it. Too far in to have both the basket and the ball out at the
//   top of the key, it goes out wider for them (never wider than it would
//   be without the zoom) rather than leave the basket out. Not the basket
//   nearest the ball: coming up the floor that is the one behind him.
// - From the one to the other as the ball comes over half court and on into
//   the set, a little at a time - never a swing from end to end as it
//   crosses the line.
//
// Across the floor it looks toward the ball and the men (`mid`, where the
// middle of them is across it) - as far off the middle of the floor as it
// has lost sight of the floor's edges, and the ball never out of the
// picture. A shot already in close (a free throw, the tip), or framed its
// own way (the handshake line after a college game), is left be.
const ZOOM_NARROWEST = 26;
const ZOOM_EDGE = 6;
// In a set, how far in from the edge of the picture the rim is (a share of
// the picture across, and never less than this many feet): the board, the
// stand and the baseline behind it all in it.
const RIM_IN_SHARE = 0.22;
const RIM_IN_LEAST = 9;
const rimIn = (width: number) => Math.max(RIM_IN_LEAST, RIM_IN_SHARE * width);
// The picture wide enough (feet across) for the rim that far in from its
// edge and the ball `apart` feet out from it, ZOOM_EDGE in from the other.
const bothIn = (apart: number) =>
	Math.max(
		apart + RIM_IN_LEAST + ZOOM_EDGE,
		(apart + ZOOM_EDGE) / (1 - RIM_IN_SHARE),
	);
// Past half court (feet) the ball starts to bring the shot round to the
// basket, and how much further on it is all the way there.
const SET_FROM = 0;
const SET_OVER = 14;
export const zoomedOn = (
	shot: Shot,
	zoom: number,
	fit: CourtFit | undefined,
	ball: { x: number; y: number },
	mid: number,
	attack?: number,
	focus = ball,
): Shot => {
	if (!fit || !(zoom > 1.001) || shot.width < fit.min * 0.98 || shot.loose) {
		return shot;
	}
	let width = Math.max(ZOOM_NARROWEST, shot.width / zoom);
	const dir = attack !== undefined && attack > COURT_W / 2 ? 1 : -1;
	// How far into the half it attacks the ball is: how set the play is.
	const u =
		attack === undefined
			? 0
			: Math.min(
					1,
					Math.max(0, ((ball.x - COURT_W / 2) * dir - SET_FROM) / SET_OVER),
				);
	const set = u * u * (3 - 2 * u);
	if (attack !== undefined && set > 0) {
		// Wide enough for the basket and the ball both.
		const need = Math.min(shot.width, bothIn(Math.abs(attack - ball.x)));
		width += Math.max(0, need - width) * set;
	}
	const framed = (width: number): Shot => {
		const room = Math.max(2, width / 2 - ZOOM_EDGE);
		const keep = (x: number) =>
			Math.min(ball.x + room, Math.max(ball.x - room, x));
		let along = keep(shot.x);
		if (attack !== undefined && set > 0) {
			// The end held: the basket well in from the edge of the picture.
			const held = attack - dir * (width / 2 - rimIn(width));
			along = along * (1 - set) + keep(held) * set;
		}
		const x = Math.min(
			COURT_W + 12 - width / 2,
			Math.max(width / 2 - 12, along),
		);
		// How much of the floor's depth is out of the picture, and so how far
		// it may look off the middle of it.
		const lost = Math.max(0, 1 - width / fit.min);
		const want = focus.y * 0.55 + mid * 0.45;
		const half = (COURT_H / 2 + 5) * (width / fit.min);
		const off = Math.min(
			ball.y - COURT_H / 2 + Math.max(2, half - 5),
			Math.max(
				ball.y - COURT_H / 2 - Math.max(2, half - 5),
				(want - COURT_H / 2) * Math.min(1, lost * 1.7),
			),
		);
		return { x, width, y: fit.y(width) + off, loose: true };
	};
	let out = framed(width);
	if (attack === undefined || set <= 0 || fit.aspect === undefined) {
		return out;
	}
	// And up and down: tilted no further toward the near side than leaves
	// the top of the board in the picture - out wider, if that is what it
	// takes to have it and the man with the ball both.
	const aspect = fit.aspect;
	const board = {
		x: attack + dir * BOARD_BEHIND,
		y: COURT_H / 2,
		z: BOARD_TOP,
	};
	const tilts = (s: Shot) => tiltsFor(s, aspect, board, ball);
	let can = tilts(out);
	if (!can) {
		let lo = out.width;
		let hi = Math.max(out.width, shot.width);
		if (tilts(framed(hi))) {
			for (let i = 0; i < 7; i++) {
				const w = (lo + hi) / 2;
				if (tilts(framed(w))) {
					hi = w;
				} else {
					lo = w;
				}
			}
			out = framed(out.width + (hi - out.width) * set);
			can = tilts(out);
		}
	}
	if (can) {
		const [lo, hi] = can;
		const y = Math.min(hi, Math.max(lo, out.y));
		out = { ...out, y: out.y + (y - out.y) * set };
	}
	return out;
};

// The backboard: how far behind the rim (feet, toward the baseline) and how
// high its top (feet) - and how near the top of the picture that may be (a
// share of its height). The man with the ball: his feet no nearer the
// bottom than this, his head no nearer the top.
const BOARD_BEHIND = 1.25;
const BOARD_TOP = 13;
const BOARD_ROOM = 0.1;
const FEET_ROOM = 0.95;
const HEAD_ROOM = 0.03;
// The aims across the floor (`y`) a shot can take and still have the top of
// the board and the man with the ball in the picture, if there are any.
const tiltsFor = (
	s: Shot,
	aspect: number,
	board: { x: number; y: number; z: number },
	ball: { x: number; y: number },
): [number, number] | undefined => {
	// (Aimed nearer the camera, everything is higher in the picture.)
	const down = (y: number, at: { x: number; y: number; z: number }) =>
		project(makeCamera({ ...s, y }, aspect * 100, 100), at).y / 100;
	const edge = (
		at: { x: number; y: number; z: number },
		share: number,
		above: boolean,
	): number => {
		let lo = -30;
		let hi = COURT_H + 30;
		for (let i = 0; i < 12; i++) {
			const mid = (lo + hi) / 2;
			if (down(mid, at) > share) {
				lo = mid;
			} else {
				hi = mid;
			}
		}
		// Where `at` sits at `share` down the picture: below that aim it is
		// lower in the picture, beyond it higher.
		return above ? lo : hi;
	};
	const hi = Math.min(
		edge(board, BOARD_ROOM, true),
		edge({ ...ball, z: 7 }, HEAD_ROOM, true),
	);
	const lo = edge({ ...ball, z: 0 }, FEET_ROOM, false);
	return lo <= hi ? [lo, hi] : undefined;
};

// THE SCORE BUG IN THE WAY: its box as shares of the picture (its left and
// right edges, and its top; it goes on down to the foot of the picture),
// and how far (feet, + to the right) the camera pans for the man with the
// ball to stand clear of it - never so far that the basket at his end
// leaves the picture, and the way it went last (`side`: -1 left, 1 right, 0
// neither) kept to unless the other way is much better.
export type Cover = { x0: number; x1: number; y0: number };
const DODGE_MAX = 20;
// (Nor so far the basket goes nearer either edge of the picture than this
// share of it.)
const RIM_KEPT = 0.15;
export const dodgeFor = (
	cam: Camera,
	at: { x: number; y: number },
	box: Cover,
	side: number,
): [number, number] => {
	const p = project(cam, { x: at.x, y: at.y, z: 3 });
	// Eased in as he goes down behind its top edge.
	const under = Math.min(1, Math.max(0, (p.y / cam.viewH - box.y0) / 0.07 + 1));
	const m = 0.02 + (1.5 * p.k) / cam.viewW;
	const fx = p.x / cam.viewW;
	// How far across the picture he would go to come out its left side, or
	// its right.
	const left = fx - (box.x0 - m);
	const right = box.x1 + m - fx;
	if (under <= 0 || left <= 0 || right <= 0) {
		return [0, 0];
	}
	// The camera moved d feet takes everything d * k across the other way.
	const rim = project(cam, {
		x: at.x < COURT_W / 2 ? 5.25 : COURT_W - 5.25,
		y: COURT_H / 2,
		z: 10,
	});
	const rimX = rim.x / cam.viewW;
	const per = cam.viewW / rim.k;
	const lo = Math.min(0, Math.max(-DODGE_MAX, (rimX - (1 - RIM_KEPT)) * per));
	const hi = Math.max(0, Math.min(DODGE_MAX, (rimX - RIM_KEPT) * per));
	let best = 0;
	let bestScore = Infinity;
	for (const go of [-1, 1]) {
		if (go < 0 ? box.x0 - m < 0.06 : box.x1 + m > 0.94) {
			continue;
		}
		const need = (((go < 0 ? left : right) * cam.viewW) / p.k) * under;
		const d = go < 0 ? Math.min(hi, need) : Math.max(lo, -need);
		// Mostly how much of him is left behind it; then how far it pans.
		const score =
			3 * (need - Math.abs(d)) + Math.abs(d) - (go === side ? 6 : 0);
		if (score < bestScore) {
			bestScore = score;
			best = go;
		}
	}
	if (best === 0) {
		return [0, 0];
	}
	const need = (((best < 0 ? left : right) * cam.viewW) / p.k) * under;
	return [best < 0 ? Math.min(hi, need) : Math.max(lo, -need), best];
};
