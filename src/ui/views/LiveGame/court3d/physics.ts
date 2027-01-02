import {
	attackDir,
	COURT_H,
	COURT_W,
	endX,
	RIM_R,
	RIM_Z,
	rimX,
	type Pt,
	type Pt3,
	type Side,
} from "./geometry.ts";

// THE BALL AT THE RIM.
//
// A shot's last few feet - off the iron, off the glass, down through the net
// - worked out the way a ball really moves: falling under gravity, and coming
// off whatever it hits with some of its speed, the way it came in mirrored
// about the surface. Nothing here is drawn from chance: given where and how
// fast it comes in, the bounces are what they are. (And nothing but adding,
// multiplying, dividing and square roots, which every device does to the
// same last bit - so every device sees the same bounces.)
//
// Which bounces a shot gets is a matter of where it was aimed, and the sim
// has already said how it ends - in or out, rimmed out or bricked, and who
// comes down with the rebound. So a shot is tried a few dozen ways, each a
// shade off the last, and the one that plays out the way the sim says is the
// one that is shown (see findShot).

export const GRAVITY = 32.2;
// A basketball is 9.4 inches across.
export const BALL_R = 0.39;
// The step the ball is moved on by (seconds), and how often where it is gets
// written down (ms).
const STEP = 0.002;
export const SAMPLE_MS = 10;
// The rim: a ring of steel bar, five-eighths of an inch thick, round the
// eighteen inches of the hoop.
const BAR = 0.026;
export const RING = RIM_R + BAR;
export const TOUCH = BALL_R + BAR;
// How much of its speed into the rim (or the glass) it keeps coming off it.
// (Coming in slower than SETTLE, it doesn't bounce at all: it stays on the
// iron and rolls along it - no hopping on the spot.)
//
// THE IRON IS NOT AS STIFF ALL ROUND. It is bolted to the glass at the back
// and hangs out over the floor from there: right in front of the bracket it
// hardly gives and the ball comes off it hard, out at the front it dips and
// takes the pace off it. RIM_BACK is how much more it keeps right at the back
// than at the sides, and how much less at the front. Long rebounds are that:
// NBA misses from three (SportVU 2015-16, 81 games, 3,900 jumpers) come down
// through 8.5 ft past 12 ft from the rim 12% of the time off a shot from
// straight on, into the back of it, and 1% from the corner. With the iron the
// same all round (0.66) ours did 2% and 0%, and dropped short less often too.
// Fitted, with the spin and the grips, to where, when, how high and how fast
// those misses come off, shots thrown as those were.
const RIM_BOUNCE = 0.64;
const RIM_BACK = 0.14;
const BOARD_BOUNCE = 0.62;
const SETTLE = 1.2;
// The grip of the leather on the iron (and, smoother, the glass): it drags
// at the ball's skin where it touches, slowing it there and turning its spin
// over, as far as it can - till the ball rolls on the iron rather than
// slides.
const GRIP = 0.6;
const GLASS_GRIP = 0.3;
// A basketball is a hollow shell: its spin weighs this much of what its
// mass at its skin would (2/3 for a thin shell).
const SHELL = 2 / 3;
// Turns a second of backspin off a shooter's fingers (evaluate.ts BACKSPIN):
// about three, a real jump shot's.
const SHOT_SPIN = 3;
// The glass: its face fifteen inches behind the middle of the hoop, six feet
// across and from nine and a half feet up to thirteen.
export const BOARD_BACK = 1.25;
export const BOARD_HALF = 3;
export const BOARD_LOW = 9.5;
const BOARD_HIGH = 13;

// Closest point on the finite glass. The shot search and the collision
// solver must agree about how much of the ball clears an edge or corner.
const boardY = (y: number) =>
	Math.max(COURT_H / 2 - BOARD_HALF, Math.min(COURT_H / 2 + BOARD_HALF, y));
const boardZ = (z: number) => Math.max(BOARD_LOW, Math.min(BOARD_HIGH, z));
// The net hangs a foot and a half, narrowing to about a foot across, and
// slows whatever goes down through it: the faster it comes, the harder it is
// held (NET_HOLD, a foot of it), so that a three from way up drops out of the
// bottom hardly quicker than a layup. (NBA tracking, 2,100 baskets: at five feet
// up, .3 s after it goes through, falling at 15 ft/s, on the floor at .55. Slowed
// as a share of its pace and no more, a three was down there at .4.)
export const NET_DEPTH = 1.55;
const NET_LOW_R = RIM_R * 0.6;
const NET_DRAG = 7;
const NET_HOLD = 0.75;

// Round the rim: the ball's middle within this far of the middle of the
// hoop (feet), from a quarter of a foot under the iron to a foot over it.
// NBA tracking has a missed jumper there 0.18 s on average, and never 0.6 s
// (21 SportVU games): a miss doesn't sit up there (see LINGER).
const AROUND = 1.35;
const LINGER = 450;
const LINGER_MAX = 750;
// What a miss that hangs round the rim costs it (see findShot): nothing,
// off it soon.
export const lingerCost = (play: ShotPlay): number =>
	Math.max(0, play.lingers - LINGER) / 200 +
	(play.lingers > LINGER_MAX ? 3 : 0);

export type Touch = { t: number; at: Pt3; rim: boolean; hard: number };
// What a touch is heard as (see the clank effect in director.ts): the iron or
// the glass, and how hard it went into it (feet a second).
export const touchHeard = (h: Touch): { glass?: true; hard: number } =>
	h.rim ? { hard: h.hard } : { glass: true, hard: h.hard };

// How far the ball is from touching the rim or the glass (feet; less than
// nothing, into it).
const CLEAR = 0.15;
// (Of a ball at x, y, z: nothing made for each point of a flight looked
// along - see the shots' search.)
const gapAt = (side: Side, x: number, y: number, z: number): number => {
	const cx = rimX(side);
	const cy = COURT_H / 2;
	const hx = x - cx;
	const hy = y - cy;
	const dr = Math.sqrt(hx * hx + hy * hy) - RING;
	const dz = z - RIM_Z;
	const rim = Math.sqrt(dr * dr + dz * dz) - TOUCH;
	const dx = x - (cx + attackDir(side) * BOARD_BACK);
	const dy = y - boardY(y);
	const height = z - boardZ(z);
	return Math.min(rim, Math.sqrt(dx * dx + dy * dy + height * height) - BALL_R);
};

// How far a ball there is into the iron or the glass of the basket nearest it (feet;
// less than nothing, clear of them).
export const intoRim = (p: Pt3): number => nearIron(p).into;
// (And the way out of it: level across the floor, and up.)
const nearIron = ({ x, y, z }: Pt3): { into: number; out: Pt3 } => {
	const end = x < COURT_W / 2 ? 0 : 1;
	const hx = x - endX(end);
	const hy = y - COURT_H / 2;
	const rho = Math.sqrt(hx * hx + hy * hy) || 1e-9;
	const dr = rho - RING;
	const dz = z - RIM_Z;
	const rim = Math.sqrt(dr * dr + dz * dz);
	const dx = hx + (end === 0 ? BOARD_BACK : -BOARD_BACK);
	const dy = y - boardY(y);
	const height = z - boardZ(z);
	const glass = Math.sqrt(dx * dx + dy * dy + height * height);
	return TOUCH - rim > BALL_R - glass
		? {
				into: TOUCH - rim,
				out: {
					x: (hx / rho) * (dr / (rim || 1)),
					y: (hy / rho) * (dr / (rim || 1)),
					z: rim > 0 ? dz / rim : 1,
				},
			}
		: {
				into: BALL_R - glass,
				out: {
					x: glass > 0 ? dx / glass : end === 0 ? 1 : -1,
					y: dy / (glass || 1),
					z: height / (glass || 1),
				},
			};
};
// A ball sent onto the iron or the glass, or as near them as this (feet): where it is
// as it touches them. (Not near them: none.)
const ONTO = 0.2;
export const ontoRim = (p: Pt3): Pt3 | undefined => {
	const { into, out } = nearIron(p);
	return into < -ONTO
		? undefined
		: { x: p.x + out.x * into, y: p.y + out.y * into, z: p.z + out.z * into };
};
// NOTHING GOES UP THROUGH THE HOOP: whether a ball there, going up so fast, is on its way
// up through the net and the ring.
export const upTheNet = ({ x, y, z }: Pt3, vz: number): boolean =>
	vz > 0 &&
	z > RIM_Z - NET_DEPTH &&
	z < RIM_Z + BALL_R &&
	Math.hypot(x - endX(x < COURT_W / 2 ? 0 : 1), y - COURT_H / 2) < RING;

export type ShotPlay = {
	// Where it is every SAMPLE_MS from the start: x, y, z, x, y, z, ...
	pts: number[];
	// Ball centers at contacts between samples, packed as ms, x, y, z.
	impacts?: number[];
	// How it spins at each of `pts` (radians a second, about the axis it
	// points along, the right-hand way: x, y, z, ...) - as the iron and the
	// glass leave it. (For the picture: see turnsOf.)
	ws: number[];
	// Step index and angular velocity immediately after each impulse.
	spinChanges?: number[];
	// How long it stayed on the iron, rolling along it (ms).
	onIron: number;
	// The longest it stayed round the rim, over it or in among the iron
	// (ms; see AROUND).
	lingers: number;
	made: boolean;
	// When it is decided (ms from the start): down through the hoop, or off
	// the rim for good.
	decided: number;
	// When, and how hard (feet a second into it), it hit the rim or the glass.
	touches: Touch[];
	// When it was last against either (a roll along the iron is one touch).
	last?: number;
	// Up into the net from under the hoop: never a way a shot is played.
	underNet: boolean;
	// Where it is, how fast it is going and how it spins at the end: off
	// the rim for good, or - in - as it gets to the floor.
	end: { t: number; p: Pt3; v: Pt3; w: Pt3 };
};

// WHERE A SHOT TRIED GOES AND HOW IT SPINS, SET DOWN HERE AS IT IS PLAYED
// (see ShotPlay pts and ws): in lists of its own only once it is kept (see
// setDown). One is looked for among dozens tried (see shotTries), nearly all
// let go of as soon as they are seen to miss when they are to go in, or the
// other way about - and lists grown a point at a time for every one of them
// were a tenth of all the memory a game's staging went through.
let trail = new Float64Array(0);
let spins = new Float64Array(0);
let trailed = 0;
const listOf = (from: Float64Array): number[] => {
	const out = new Array<number>(trailed);
	for (let k = 0; k < trailed; k++) {
		out[k] = from[k]!;
	}
	return out;
};
// (The one played last, only.)
const setDown = (play: ShotPlay): ShotPlay => {
	play.pts = listOf(trail);
	play.ws = listOf(spins);
	return play;
};
const NOT_SET_DOWN: number[] = [];
// The one picked of those tried (see shotTries), where it goes set down:
// played out once more for it, the same.
export const picked = (side: Side, f: FoundShot): FoundShot => {
	if (f.play.pts === NOT_SET_DOWN) {
		playOut(side, f.p, f.v);
		setDown(f.play);
	}
	return f;
};

// The ball from p0, going v0 (feet, feet a second), until it is decided -
// and, if it goes in, on down through the net to the floor.
export const playShot = (
	side: Side,
	p0: Pt3,
	v0: Pt3,
	maxMs?: number,
	spin0?: number,
): ShotPlay => setDown(playOut(side, p0, v0, maxMs, spin0));
// (The same, where it went only in `trail` and `spins`: see setDown.)
const playOut = (
	side: Side,
	p0: Pt3,
	v0: Pt3,
	maxMs = 2600,
	// Its spin coming in (radians a second, topspin positive) about the
	// level axis square to the way it goes: backspin off his fingers.
	spin0 = -Math.PI * 2 * SHOT_SPIN,
): ShotPlay => {
	const cx = rimX(side);
	const cy = COURT_H / 2;
	const dir = attackDir(side);
	// The glass, and which way off it is the court.
	const bx = cx + dir * BOARD_BACK;
	const away = -dir;
	let x = p0.x;
	let y = p0.y;
	let z = p0.z;
	let vx = v0.x;
	let vy = v0.y;
	let vz = v0.z;
	// How it spins (radians a second, about x, y and z): about the level
	// axis square to the way it comes in, (ax, ay, 0), to begin with.
	const hv = Math.sqrt(v0.x * v0.x + v0.y * v0.y);
	const ax = hv > 1e-9 ? -v0.y / hv : 0;
	const ay = hv > 1e-9 ? v0.x / hv : 1;
	let wx = ax * spin0;
	let wy = ay * spin0;
	let wz = 0;
	const steps = Math.ceil(maxMs / (STEP * 1000));
	const every = Math.round(SAMPLE_MS / (STEP * 1000));
	const room = 3 * (Math.floor(steps / every) + 1);
	if (trail.length < room) {
		trail = new Float64Array(room);
		spins = new Float64Array(room);
	}
	const pts = trail;
	const ws = spins;
	pts[0] = x;
	pts[1] = y;
	pts[2] = z;
	ws[0] = wx;
	ws[1] = wy;
	ws[2] = wz;
	let set = 3;
	let spinChanges: number[] | undefined;
	// The ball against something at its skin, pushed off it along n (into
	// it at vn): bounced, unless it is slow into it, and dragged along it
	// by the grip there, its spin turned over by the drag.
	const contact = (
		nx: number,
		ny: number,
		nz: number,
		vn: number,
		e: number,
		grip: number,
	) => {
		const jn = -vn * (1 + (-vn > SETTLE ? e : 0));
		// Its skin where it touches, -BALL_R along n: how fast that slides.
		const rx = -nx * BALL_R;
		const ry = -ny * BALL_R;
		const rz = -nz * BALL_R;
		let ux = vx + (wy * rz - wz * ry);
		let uy = vy + (wz * rx - wx * rz);
		let uz = vz + (wx * ry - wy * rx);
		const un = ux * nx + uy * ny + uz * nz;
		ux -= un * nx;
		uy -= un * ny;
		uz -= un * nz;
		const slide = Math.sqrt(ux * ux + uy * uy + uz * uz);
		vx += jn * nx;
		vy += jn * ny;
		vz += jn * nz;
		if (slide > 1e-9) {
			// (As much as stops it sliding, or as much as the grip gives.)
			const jt = Math.min(grip * jn, (slide * SHELL) / (1 + SHELL)) / slide;
			const jx = -ux * jt;
			const jy = -uy * jt;
			const jz = -uz * jt;
			vx += jx;
			vy += jy;
			vz += jz;
			const k = 1 / (SHELL * BALL_R * BALL_R);
			wx += (ry * jz - rz * jy) * k;
			wy += (rz * jx - rx * jz) * k;
			wz += (rx * jy - ry * jx) * k;
		}
	};
	const touches: Touch[] = [];
	let impacts: number[] | undefined;
	let made = false;
	// A basket comes down through the ring from above it. One that comes up
	// under the iron and drops back, or up through the hoop from below, is
	// no basket, however it falls after.
	// (Taken up already part way down through it - its middle inside the
	// ring and less than its own size under it - it is on its way in.)
	let cameDown =
		Math.hypot(p0.x - cx, p0.y - cy) < RING &&
		p0.z < RIM_Z &&
		p0.z > RIM_Z - BALL_R &&
		v0.z < 0;
	let upThrough = false;
	let underNet = false;
	let decided: number | undefined;
	let lastTouch = -Infinity;
	let last: number | undefined;
	let onIron = 0;
	let near = 0;
	let lingers = 0;
	let landed: Pt3 | undefined;
	let k = 0;
	for (k = 1; k <= steps; k++) {
		const t = k * STEP * 1000;
		const priorTouches = touches.length;
		const oldX = wx;
		const oldY = wy;
		const oldZ = wz;
		vz -= GRAVITY * STEP;
		x += vx * STEP;
		y += vy * STEP;
		const zWas = z;
		z += vz * STEP;
		// The rim: the nearest point of the ring to the ball's middle.
		const hx = x - cx;
		const hy = y - cy;
		const rho = Math.sqrt(hx * hx + hy * hy);
		if (rho < RING) {
			if (zWas >= RIM_Z && z < RIM_Z) {
				cameDown = true;
			} else if (zWas < RIM_Z && z >= RIM_Z) {
				upThrough = true;
			}
		}
		if (!cameDown && rho < RIM_R - 0.1 && z < RIM_Z && z > RIM_Z - 1.5) {
			underNet = true;
		}
		const qx = rho > 1e-9 ? cx + (hx / rho) * RING : cx + RING;
		const qy = rho > 1e-9 ? cy + (hy / rho) * RING : cy;
		const dx = x - qx;
		const dy = y - qy;
		const dz = z - RIM_Z;
		const d = Math.sqrt(dx * dx + dy * dy + dz * dz);
		if (d < TOUCH && d > 1e-9) {
			const nx = dx / d;
			const ny = dy / d;
			const nz = dz / d;
			const vn = vx * nx + vy * ny + vz * nz;
			if (vn < 0) {
				// Off it: the speed into it turned round (and some of it lost),
				// dragged along it by the grip, its spin with it - or, slow
				// into it, held on it rolling.
				// (How near the bracket it is hit: 1 right at the back, -1 out at
				// the front.)
				const back = (dir * (qx - cx)) / RING;
				contact(nx, ny, nz, vn, RIM_BOUNCE + RIM_BACK * back, GRIP);
				if (t - lastTouch > 30) {
					touches.push({
						t,
						at: { x: qx, y: qy, z: RIM_Z },
						rim: true,
						hard: -vn,
					});
				}
				if (t - lastTouch <= 30) {
					onIron += t - lastTouch;
				}
				lastTouch = t;
				last = t;
			}
			x = qx + nx * TOUCH;
			y = qy + ny * TOUCH;
			z = RIM_Z + nz * TOUCH;
		}
		// The glass. At an edge the normal points from the actual point
		// of contact to the center of the ball. A graze can therefore
		// redirect it sideways or down instead of straight back out.
		const glassX = x - bx;
		if (Math.abs(glassX) < BALL_R) {
			const edgeY = boardY(y);
			const edgeZ = boardZ(z);
			const glassY = y - edgeY;
			const glassZ = z - edgeZ;
			const d2 = glassX * glassX + glassY * glassY + glassZ * glassZ;
			if (d2 < BALL_R * BALL_R) {
				// (Its face is the court's side of it: a ball whose middle is
				// in the glass's square, even a little through it, comes
				// back out the front - only off an edge does it go round.)
				const face = glassY === 0 && glassZ === 0;
				const distance = Math.sqrt(d2);
				const nx = face || distance === 0 ? away : glassX / distance;
				const ny = face || distance === 0 ? 0 : glassY / distance;
				const nz = face || distance === 0 ? 0 : glassZ / distance;
				const vn = vx * nx + vy * ny + vz * nz;
				if (vn < 0) {
					contact(nx, ny, nz, vn, BOARD_BOUNCE, GLASS_GRIP);
					touches.push({
						t,
						at: { x: bx, y: edgeY, z: edgeZ },
						rim: false,
						hard: -vn,
					});
					last = t;
				}
				x = bx + nx * BALL_R;
				y = edgeY + ny * BALL_R;
				z = edgeZ + nz * BALL_R;
			}
		}
		if (wx !== oldX || wy !== oldY || wz !== oldZ) {
			(spinChanges ??= []).push(k, wx, wy, wz);
		}
		if (touches.length !== priorTouches && k % every !== 0) {
			(impacts ??= []).push(t, x, y, z);
		}
		// The net: inside the hoop and below it, it gives a little and slows
		// the ball - and keeps it from going out sideways.
		const depth = RIM_Z - z;
		if (depth > 0 && depth < NET_DEPTH && rho < RING) {
			const room =
				RIM_R - (RIM_R - NET_LOW_R) * (depth / NET_DEPTH) - BALL_R * 0.55;
			if (rho > room && rho > 1e-9) {
				const ux = hx / rho;
				const uy = hy / rho;
				const out = vx * ux + vy * uy;
				if (out > 0) {
					vx -= out * ux * 1.3;
					vy -= out * uy * 1.3;
				}
			}
			const k2 = 1 - NET_DRAG * STEP;
			wx *= k2;
			wy *= k2;
			wz *= k2;
			vx *= k2;
			vy *= k2;
			vz = vz < 0 ? vz * (1 + vz * NET_HOLD * STEP) : vz * k2;
		}
		// In, it drops on through the net to the floor - and how fast it is
		// going as it gets there is how high it bounces.
		if (made && z <= BALL_R) {
			landed ??= { x: vx, y: vy, z: vz };
			z = BALL_R;
			vz = 0;
		}
		if (decided === undefined) {
			// (Hugging the inside of the ring on its way down counts: with its
			// middle inside the iron and that far under it, it has gone through
			// - there is nothing down there to come back out off.)
			if (rho < RIM_R && z < RIM_Z - 0.45 && vz < 0 && cameDown && !upThrough) {
				// Down through the hoop.
				made = true;
				decided = t;
			} else if (
				(z < RIM_Z - 1.1 && rho > RING) ||
				(rho > 4 && z < RIM_Z + 0.5 && vz < 0)
			) {
				// Off the rim, below it and away.
				decided = t;
			}
		}
		// (However it goes, never on down through the floor: down on it, off
		// the rim, it is done - the bounce takes it from there.)
		if (!made && z <= BALL_R) {
			z = BALL_R;
			decided ??= t;
		}
		// Written down on the beat - and done once it is off the rim for good,
		// or in and on the floor.
		// (Round the rim: over it, or in among the iron.)
		near =
			rho < AROUND && z > RIM_Z - 0.25 && z < RIM_Z + 1
				? near + STEP * 1000
				: 0;
		lingers = Math.max(lingers, near);
		if (k % every === 0) {
			pts[set] = x;
			pts[set + 1] = y;
			pts[set + 2] = z;
			ws[set] = wx;
			ws[set + 1] = wy;
			ws[set + 2] = wz;
			set += 3;
			if ((decided !== undefined && !made) || landed) {
				break;
			}
		}
	}
	trailed = set;
	const t = Math.min(k, steps) * STEP * 1000;
	return {
		pts: NOT_SET_DOWN,
		ws: NOT_SET_DOWN,
		onIron,
		lingers,
		made,
		decided: decided ?? t,
		touches,
		...(last === undefined ? {} : { last }),
		...(spinChanges ? { spinChanges } : {}),
		...(impacts ? { impacts } : {}),
		underNet,
		end: {
			t,
			p: { x, y, z },
			v: landed ?? { x: vx, y: vy, z: vz },
			w: { x: wx, y: wy, z: wz },
		},
	};
};

// Bracket playback time with the nearest regular or contact samples.
// Position and orientation share a clock, with different packed widths.
const sampleInterval = (
	values: number[],
	width: number,
	ms: number,
	contacts?: readonly number[],
) => {
	const n = values.length / width;
	const f = Math.max(0, Math.min(n - 1, ms / SAMPLE_MS));
	const i = Math.min(n - 2, Math.floor(f));
	if (i < 0) {
		return { left: values, right: values, a: 0, b: 0, u: 0 };
	}
	let start = i * SAMPLE_MS;
	let end = start + SAMPLE_MS;
	let a = i * width;
	let b = a + width;
	let left: readonly number[] = values;
	let right: readonly number[] = values;
	if (contacts && ms > start && ms < end) {
		for (let j = 0; j < contacts.length; j += width + 1) {
			const t = contacts[j]!;
			if (t >= end) {
				break;
			}
			if (t > ms) {
				right = contacts;
				b = j + 1;
				end = t;
				break;
			}
			if (t > start) {
				left = contacts;
				a = j + 1;
				start = t;
			}
		}
	}
	const u =
		left === values && right === values ? f - i : (ms - start) / (end - start);
	return { left, right, a, b, u };
};

// Where the ball is `ms` into a play.
export const playAt = (
	pts: number[],
	ms: number,
	impacts?: readonly number[],
): Pt3 => {
	const { left, right, a, b, u } = sampleInterval(pts, 3, ms, impacts);
	return {
		x: left[a]! + (right[b]! - left[a]!) * u,
		y: left[a + 1]! + (right[b + 1]! - left[a + 1]!) * u,
		z: left[a + 2]! + (right[b + 2]! - left[a + 2]!) * u,
	};
};

// How a shot came out, the way the play-by-play might put it.
export type ShotKind =
	// In: clean, off the iron, off the glass.
	| "swish"
	| "rim"
	| "bank"
	// Out: never touched anything, rimmed out, rolled round and out, bricked,
	// or just off.
	| "air"
	| "rimOut"
	| "rollOut"
	| "brick"
	| "off";

export const kindOf = (p: ShotPlay): ShotKind => {
	const hits = p.touches.filter((h) => h.t <= p.decided + 1);
	if (p.made) {
		return hits.length === 0 ? "swish" : hits[0]!.rim ? "rim" : "bank";
	}
	if (hits.length === 0) {
		return "air";
	}
	const speed = Math.sqrt(
		p.end.v.x * p.end.v.x + p.end.v.y * p.end.v.y + p.end.v.z * p.end.v.z,
	);
	const onRim = hits.at(-1)!.t - hits[0]!.t;
	if ((hits.length >= 3 || p.onIron >= 150) && speed < 9) {
		return "rollOut";
	}
	if (hits.length >= 2 && onRim >= 120) {
		return "rimOut";
	}
	if (hits.length === 1 && hits[0]!.hard >= 13) {
		return "brick";
	}
	return "off";
};

// About as high as a man going up for a rebound takes it.
const REACH = 7.4;
// A make goes down within this long of getting to the rim (ms): the odd one
// rolls round it a moment, never for seconds.
const MAKE_MS = 900;

// What the sim says has to happen to a shot.
export type ShotWant = {
	made: boolean;
	// What it should look like, if it matters: tried for first.
	kinds?: ShotKind[];
	// Off the rim, toward whom (where the rebound is caught).
	toward?: Pt;
	// Off the rim, how well it comes off (less is better, about 0 to 2):
	// instead of `toward` - from the shot, and where it comes down through a
	// rebounder's reach (see fallsAt).
	rate?: (f: FoundShot, down: Pt) => number;
	// A miss that has to leave the rim with the ball still over the floor -
	// somebody gets a hand to it before it goes anywhere.
	inPlay?: boolean;
	// How a miss misses, if it matters (see missStyleOf): tried for along
	// with the kind.
	miss?: MissStyle;
	// It is tipped back up off there: played as far as it comes off the iron, and
	// no further (see tipIn.ts).
	tipped?: true;
};

// Where a miss first meets the rim, along the line of the shot: short off
// the front of it, long off the back, off the side of it - or nothing at all
// (an air ball), or the glass first.
export type MissStyle = "short" | "long" | "side" | "air" | "glass";
export const missStyleOf = (side: Side, from: Pt3, p: ShotPlay): MissStyle => {
	const first = p.touches[0];
	if (!first) {
		return "air";
	}
	if (!first.rim) {
		return "glass";
	}
	const cx = rimX(side);
	const cy = COURT_H / 2;
	const hx = cx - from.x;
	const hy = cy - from.y;
	const far = Math.sqrt(hx * hx + hy * hy) || 1;
	const along = ((first.at.x - cx) * hx + (first.at.y - cy) * hy) / far;
	const across = Math.abs(
		((first.at.x - cx) * -hy + (first.at.y - cy) * hx) / far,
	);
	return across > Math.abs(along) ? "side" : along < 0 ? "short" : "long";
};

export type FoundShot = {
	// Where it was aimed (the middle of the ball as it comes level with the
	// rim, `flight` ms after the release).
	aim: Pt3;
	flight: number;
	// When (ms after the release) and where it is handed over to the play
	// at the rim, and how fast it is going then.
	handoff: number;
	p: Pt3;
	v: Pt3;
	play: ShotPlay;
	kind: ShotKind;
};

// A miss in the net: the ball in among it under the rim - in through its
// side, not down through the hoop - or dropped down the middle under it.
// (The one just played out: see setDown.)
const inTheNet = (side: Side): boolean => {
	const cx = rimX(side);
	const cy = COURT_H / 2;
	for (let k = 0; k < trailed; k += 3) {
		const rho = Math.hypot(trail[k]! - cx, trail[k + 1]! - cy);
		const z = trail[k + 2]!;
		if (
			(z < RIM_Z - 0.4 &&
				z > RIM_Z - NET_DEPTH &&
				rho < RIM_R + BALL_R - 0.25) ||
			(z < RIM_Z - 0.5 && rho < 0.63)
		) {
			return true;
		}
	}
	return false;
};

// HOW HIGH A JUMP SHOT GOES UP. In NBA tracking (21 SportVU games of
// 2015-16, 2,400 shots) the ball's top over the floor rises with how far
// out the shot was from, near enough on a line: 12.3 ft from 9 ft out, 13.6
// from 15, 14.5 from 19, 15.6 from 25, 16.0 from 27. However high his
// fingers were when he let it go (`z`), a shot goes up that high: one let
// go of lower is put up harder, not flatter. (A flight of a set time for so
// far out - 620 ms and 22 a foot - had ours 1.2 to 1.6 ft under that from 14
// ft out on, a line drive: up off fingers lower than a real man's, it went
// up only as far as theirs.)
const SHOT_TOP_AT = 10.42;
const SHOT_TOP_PER_FT = 0.207;
// (Never one that hardly gets up over the iron, or up off his fingers.)
const SHOT_TOP_LEAST = RIM_Z + 1;
const SHOT_TOP_OVER = 0.5;
// How long (ms) a jump shot takes from his fingers, `z` feet up, to the rim
// `d` feet out across the floor: up to its top under gravity alone, and
// down from there onto the ring.
export const shotFlightMs = (z: number, d: number): number => {
	const top = Math.max(
		SHOT_TOP_LEAST,
		z + SHOT_TOP_OVER,
		SHOT_TOP_AT + SHOT_TOP_PER_FT * d,
	);
	return (
		1000 *
		(Math.sqrt((2 * (top - z)) / GRAVITY) +
			Math.sqrt((2 * (top - RIM_Z)) / GRAVITY))
	);
};

// A shot from `from`, released and getting to the rim between `flight[0]`
// and `flight[1]` ms later (the longer, the higher the arc): tried aimed a
// shade differently each time (offsets from `rand`) until one plays out the
// way `want` says - the first that is the right kind, or, off the rim, the
// one that comes off most toward the man who gets the rebound. Undefined if
// none does.
export const findShot = (
	side: Side,
	from: Pt3,
	flight: [number, number],
	want: ShotWant,
	rand: () => number,
	tries = 48,
): FoundShot | undefined => {
	let best: { f: FoundShot; score: number } | undefined;
	let fallback: FoundShot | undefined;
	for (const f of shotTries(side, from, flight, want, rand, tries)) {
		const { play, kind } = f;
		fallback ??= f;
		const right = !want.kinds || want.kinds.includes(kind);
		if (want.made) {
			if (right && play.decided <= MAKE_MS) {
				return picked(side, f);
			}
			// (Round and round the rim before it drops - or not the look asked
			// for: only if nothing better goes in, and the quickest of them.)
			const score = (right ? 0 : 1) + play.decided / 1000;
			if (!best || score < best.score) {
				best = { f, score };
			}
			continue;
		}
		// Off the rim: toward the rebound - coming down near the man who gets
		// it, as it falls into a rebounder's reach - and decided soon enough.
		// (Missed the way it was to miss, first.) Or as `rate` has it.
		let score =
			(right ? 0 : 2) +
			(want.miss && missStyleOf(side, from, play) !== want.miss ? 1.5 : 0);
		if (want.rate) {
			score += want.rate(f, fallsAt(play, REACH));
		} else if (want.toward) {
			const down = fallsAt(play, REACH);
			const dx = down.x - want.toward.x;
			const dy = down.y - want.toward.y;
			score += Math.min(2, Math.sqrt(dx * dx + dy * dy) / 6);
		}
		score += Math.max(0, play.decided - 1600) / 2000;
		// (Off the rim soon, the way a real miss is: one that hangs round it
		// only if there is nothing else.)
		score += lingerCost(play);
		// (Near enough is good enough.)
		if (score < 1) {
			return picked(side, f);
		}
		if (!best || score < best.score) {
			best = { f, score };
		}
	}
	const f = best?.f ?? fallback;
	return f && picked(side, f);
};

// Where a ball off the rim comes down through `z` feet up, on the floor
// (as it leaves the play at the rim, under gravity).
export const fallsAt = (play: ShotPlay, z: number): Pt => {
	const e = play.end;
	const drop = Math.max(0, e.p.z - z);
	const tau =
		(e.v.z + Math.sqrt(Math.max(0, e.v.z * e.v.z + 2 * GRAVITY * drop))) /
		GRAVITY;
	return { x: e.p.x + e.v.x * tau, y: e.p.y + e.v.y * tau };
};

// Each of `tries` shots tried (see findShot) that plays out at the rim the
// way `want` says it has to - made or missed, not in the net, an air ball
// only when it is to be one, in play when it has to be - in the order tried.
// (Where each goes, step by step, not set down with it: see picked.) `like`:
// aimed a shade off that one instead, if there is one - a miss goes a little
// farther out, or a little later, for a little of aim.
const LIKE_AIM = 0.16;
const LIKE_FLIGHT = 0.03;
export function* shotTries(
	side: Side,
	from: Pt3,
	flight: [number, number],
	want: ShotWant,
	rand: () => number,
	tries = 48,
	like?: () => FoundShot | undefined,
): Generator<FoundShot> {
	const cx = rimX(side);
	const cy = COURT_H / 2;
	const dir = attackDir(side);
	const hx = cx - from.x;
	const hy = cy - from.y;
	const far = Math.sqrt(hx * hx + hy * hy) || 1;
	// Along the shot, and across it.
	const ax = hx / far;
	const ay = hy / far;
	for (let k = 0; k < tries; k++) {
		// Tight round the middle at first, wider as it goes - wide of it to
		// miss. Sometimes off the glass: aimed at the square above the rim.
		const spread = want.made
			? 0.25 + (k / tries) * 0.4
			: 0.55 + (k / tries) * 0.5;
		const u1 = rand() * 2 - 1;
		const u2 = rand() * 2 - 1;
		const style = want.made ? undefined : want.miss;
		const glass =
			style === "glass" ||
			(style === undefined && rand() < (want.made ? 0.18 : 0.08) && far < 20);
		let ms = flight[0] + (flight[1] - flight[0]) * rand();
		const near = like?.();
		if (near) {
			ms = Math.max(
				flight[0],
				Math.min(flight[1], near.flight * (1 + (rand() * 2 - 1) * LIKE_FLIGHT)),
			);
		}
		const T = ms / 1000;
		let along = u1 * spread;
		let across = u2 * spread * 0.7;
		if (!want.made && Math.abs(along) < 0.3 && Math.abs(across) < 0.25) {
			along = (along < 0 ? -1 : 1) * (0.3 + Math.abs(along));
		}
		// (Aimed the way it is to miss: short of the middle, past it, off to
		// a side of it - or well short or wide of all of it.)
		if (style === "short" || style === "long") {
			along = (style === "short" ? -1 : 1) * (0.32 + Math.abs(u1) * spread);
			across *= 0.6;
		} else if (style === "side") {
			across = (u2 < 0 ? -1 : 1) * (0.5 + Math.abs(u2) * spread * 0.6);
			along *= 0.35;
		} else if (style === "air") {
			if (u1 < 0.2) {
				along = -(1.7 + Math.abs(u2) * 1.3);
			} else {
				across = (u2 < 0 ? -1 : 1) * (1.6 + Math.abs(u1) * 1.0);
			}
		}
		let aim = {
			x: cx + ax * along - ay * across,
			y: cy + ay * along + ax * across,
			z: RIM_Z,
		};
		if (near) {
			aim = {
				x: near.aim.x + u1 * LIKE_AIM,
				y: near.aim.y + u2 * LIKE_AIM,
				z: near.aim.z + (rand() * 2 - 1) * LIKE_AIM,
			};
		} else if (glass) {
			// Off the glass: at the point on it in line with the rim's mirror
			// image behind it - as far again behind it as the glass takes the
			// pace off the ball - a little either side, and high on the square
			// (its backspin drags it down off the glass).
			const mx = cx + dir * BOARD_BACK * (1 + 1 / BOARD_BOUNCE);
			const bx = cx + dir * BOARD_BACK;
			const k2 = (bx - from.x) / (mx - from.x);
			aim = {
				x: bx - dir * (BALL_R + 0.02),
				y: from.y + (cy - from.y) * k2 + u2 * 0.3,
				z: RIM_Z + 1.6 + rand() * 0.7,
			};
		}
		// The flight there: straight on across the floor, up and down under
		// gravity.
		const vx = (aim.x - from.x) / T;
		const vy = (aim.y - from.y) / T;
		const vz0 = (aim.z - from.z) / T + 0.5 * GRAVITY * T;
		// Handed over a couple of feet out from the rim - sooner, if by then it
		// would be any nearer the iron or the glass than a few inches, so the
		// play at the rim starts with nothing touching. (Not a shot that
		// starts out that close.)
		// (How near the iron or the glass it is s in: nothing made for each
		// point looked at.)
		const gapIn = (s: number): number =>
			gapAt(
				side,
				from.x + vx * s,
				from.y + vy * s,
				from.z + vz0 * s - 0.5 * GRAVITY * s * s,
			);
		if (gapIn(0) < CLEAR) {
			continue;
		}
		const speedH = Math.sqrt(vx * vx + vy * vy) || 1;
		const lead = Math.min(T * 0.6, Math.max(0.06, 2.6 / speedH));
		const until = Math.max(0, T - lead);
		let tau = 0;
		for (let s = SAMPLE_MS / 1000; tau < until; s += SAMPLE_MS / 1000) {
			const q = Math.min(s, until);
			if (gapIn(q) < CLEAR) {
				break;
			}
			tau = q;
		}
		// (Out of his hands some of the way, at least: right by the iron, its first
		// moment, so long as that is clear of it at all.)
		if (tau === 0) {
			tau = SAMPLE_MS / 1000;
			if (gapIn(tau) <= 0) {
				continue;
			}
		}
		const p: Pt3 = {
			x: from.x + vx * tau,
			y: from.y + vy * tau,
			z: from.z + vz0 * tau - 0.5 * GRAVITY * tau * tau,
		};
		const v = { x: vx, y: vy, z: vz0 - GRAVITY * tau };
		// (Not from behind the glass.)
		if ((p.x - (cx + dir * BOARD_BACK)) * -dir < BALL_R) {
			continue;
		}
		const play = playOut(side, p, v);
		if (
			play.made !== want.made ||
			play.underNet ||
			(!want.made && inTheNet(side))
		) {
			continue;
		}
		const kind = kindOf(play);
		// A miss that touches nothing is an air ball - only when it was one.
		if (!want.made && kind === "air" && !want.kinds?.includes("air")) {
			continue;
		}
		const e0 = play.end.p;
		if (want.inPlay) {
			// (Not behind the glass, either - and still over the floor as it
			// comes down to where a man can get a hand to it.)
			const ev = play.end.v;
			const drop = Math.max(0, e0.z - REACH);
			const fall =
				(ev.z + Math.sqrt(Math.max(0, ev.z * ev.z + 2 * GRAVITY * drop))) /
				GRAVITY;
			const down = { x: e0.x + ev.x * fall, y: e0.y + ev.y * fall };
			if (
				[e0, down].some(
					(q) =>
						q.x < 1 ||
						q.x > COURT_W - 1 ||
						q.y < 1 ||
						q.y > COURT_H - 1 ||
						(q.x - (cx + dir * BOARD_BACK)) * -dir < BALL_R,
				)
			) {
				continue;
			}
		}
		const f: FoundShot = {
			aim,
			flight: ms,
			handoff: tau * 1000,
			p,
			v,
			play,
			kind,
		};
		yield f;
	}
}

// How far the ball has turned, from the start of a play, at each of its
// points (see ShotPlay ws): a turn as a unit quaternion (w, x, y, z, ...)
// about axes fixed on the floor - for the picture only.
export const shotTurns = (play: ShotPlay) => {
	const impactTurns: number[] = [];
	const turns = turnsOf(play.ws, play.spinChanges, impactTurns);
	return impactTurns.length ? { turns, impactTurns } : { turns };
};
// A play at the rim as the ball has it, from `t0` on: where it goes, where it is
// as it hits the iron or the glass between two of those points, and how it turns
// (one play's, all of it - never one's points with another's hits).
export const ballInPlay = (play: ShotPlay, t0: number) => ({
	kind: "path" as const,
	t0,
	t1: t0 + (play.pts.length / 3 - 1) * SAMPLE_MS,
	pts: play.pts,
	impacts: play.impacts,
	...shotTurns(play),
	w1: play.end.w,
});

export const turnsOf = (
	ws: number[],
	changes?: readonly number[],
	impactTurns?: number[],
): number[] => {
	const out: number[] = [1, 0, 0, 0];
	let qw = 1;
	let qx = 0;
	let qy = 0;
	let qz = 0;
	const SUB = Math.round(SAMPLE_MS / (1000 * STEP));
	let next = 0;
	let step = 0;
	const h = SAMPLE_MS / 1000 / SUB;
	for (let k = 3; k < ws.length; k += 3) {
		// A collision changes the spin only after the step that reaches it.
		// Leave the regular samples in place for drag and floor playback.
		const start =
			changes && next < changes.length && changes[next]! <= step + SUB
				? k - 3
				: k;
		let ax = ws[start]!;
		let ay = ws[start + 1]!;
		let az = ws[start + 2]!;
		for (let s = 0; s < SUB; s++) {
			// dq = 1/2 (0, w) q.
			const dw = -0.5 * (ax * qx + ay * qy + az * qz);
			const dx = 0.5 * (ax * qw + ay * qz - az * qy);
			const dy = 0.5 * (ay * qw + az * qx - ax * qz);
			const dz = 0.5 * (az * qw + ax * qy - ay * qx);
			qw += dw * h;
			qx += dx * h;
			qy += dy * h;
			qz += dz * h;
			const l = Math.sqrt(qw * qw + qx * qx + qy * qy + qz * qz);
			qw /= l;
			qx /= l;
			qy /= l;
			qz /= l;
			step++;
			if (changes && changes[next] === step) {
				if (step % SUB !== 0) {
					impactTurns?.push(step * STEP * 1000, qw, qx, qy, qz);
				}
				ax = changes[next + 1]!;
				ay = changes[next + 2]!;
				az = changes[next + 3]!;
				next += 4;
			}
		}
		out.push(qw, qx, qy, qz);
	}
	return out;
};

// TURNS, for the picture: unit quaternions (w, x, y, z) of how the ball has
// turned, about axes fixed on the floor.
export type Quat = [number, number, number, number];
export const NO_TURN: Quat = [1, 0, 0, 0];
// a then b: b turned on by a.
export const qMul = (a: Quat, b: Quat): Quat => [
	a[0] * b[0] - a[1] * b[1] - a[2] * b[2] - a[3] * b[3],
	a[0] * b[1] + a[1] * b[0] + a[2] * b[3] - a[3] * b[2],
	a[0] * b[2] - a[1] * b[3] + a[2] * b[0] + a[3] * b[1],
	a[0] * b[3] + a[1] * b[2] - a[2] * b[1] + a[3] * b[0],
];
// So far about the unit axis (x, y, z), the right-hand way.
export const qAbout = (
	x: number,
	y: number,
	z: number,
	angle: number,
): Quat => {
	const s = Math.sin(angle / 2);
	return [Math.cos(angle / 2), x * s, y * s, z * s];
};
// Spinning `w` (radians a second) for `s` seconds.
export const qSpun = (w: Pt3, s: number): Quat => {
	const m = Math.sqrt(w.x * w.x + w.y * w.y + w.z * w.z);
	return m < 1e-9 ? NO_TURN : qAbout(w.x / m, w.y / m, w.z / m, m * s);
};
// Rolled on `roll` (radians, forward) going `way` across the floor: about
// the level axis square to it.
export const qRolled = (roll: number, way: number): Quat =>
	qAbout(-Math.sin(way), Math.cos(way), 0, roll);
// u of the way from a to b, at an even pace, the short way round.
export const qBlend = (a: Quat, b: Quat, u: number): Quat => {
	let d = a[0] * b[0] + a[1] * b[1] + a[2] * b[2] + a[3] * b[3];
	const s = d < 0 ? -1 : 1;
	d *= s;
	let ka = 1 - u;
	let kb = u;
	if (d < 0.9995) {
		const th = Math.acos(d);
		const sn = Math.sin(th);
		ka = Math.sin((1 - u) * th) / sn;
		kb = Math.sin(u * th) / sn;
	}
	const q: Quat = [
		a[0] * ka + s * b[0] * kb,
		a[1] * ka + s * b[1] * kb,
		a[2] * ka + s * b[2] * kb,
		a[3] * ka + s * b[3] * kb,
	];
	const l = Math.hypot(q[0], q[1], q[2], q[3]) || 1;
	return [q[0] / l, q[1] / l, q[2] / l, q[3] / l];
};
// The least turn that brings `q` back square (to no turn at all): the
// other way from it, the short way round.
export const qBack = (q: Quat): Quat =>
	q[0] < 0 ? [-q[0], q[1], q[2], q[3]] : [q[0], -q[1], -q[2], -q[3]];
// u of the turn q (from none at u = 0 to all of it at 1), about its own
// axis.
export const qPart = (q: Quat, u: number): Quat => {
	const half = Math.acos(Math.min(1, Math.max(-1, q[0])));
	const sn = Math.sin(half);
	return sn < 1e-9
		? NO_TURN
		: qAbout(q[1] / sn, q[2] / sn, q[3] / sn, 2 * half * u);
};
// A vector turned so.
export const qTurn = (
	q: Quat,
	x: number,
	y: number,
	z: number,
): [number, number, number] => {
	const [w, a, b, c] = q;
	// v + 2 w (u x v) + 2 u x (u x v)
	const tx = 2 * (b * z - c * y);
	const ty = 2 * (c * x - a * z);
	const tz = 2 * (a * y - b * x);
	return [
		x + w * tx + (b * tz - c * ty),
		y + w * ty + (c * tx - a * tz),
		z + w * tz + (a * ty - b * tx),
	];
};
// The turn at `ms` into a play's turns (see turnsOf).
export const turnAt = (
	turns: number[],
	ms: number,
	impactTurns?: readonly number[],
): Quat => {
	if (turns.length <= 4) {
		return [turns[0]!, turns[1]!, turns[2]!, turns[3]!];
	}
	const { left, right, a, b, u } = sampleInterval(turns, 4, ms, impactTurns);
	return qBlend(
		[left[a]!, left[a + 1]!, left[a + 2]!, left[a + 3]!],
		[right[b]!, right[b + 1]!, right[b + 2]!, right[b + 3]!],
		u,
	);
};
// Coming down on the floor going v, spinning w: how it spins as it comes
// off it - the hardwood's grip dragging at its skin as the iron's does (see
// playShot's contact), till it rolls or as far as the grip gives.
const FLOOR_BOUNCE = 0.76;
const FLOOR_GRIP = 0.5;
export const spinOffFloor = (v: Pt3, w: Pt3): Pt3 => {
	if (v.z >= 0) {
		return w;
	}
	const jn = -v.z * (1 + FLOOR_BOUNCE);
	// (Its skin at the bottom: r = (0, 0, -BALL_R).)
	const ux = v.x - w.y * BALL_R;
	const uy = v.y + w.x * BALL_R;
	const slide = Math.sqrt(ux * ux + uy * uy);
	if (slide < 1e-9) {
		return w;
	}
	const jt = Math.min(FLOOR_GRIP * jn, (slide * SHELL) / (1 + SHELL)) / slide;
	const jx = -ux * jt;
	const jy = -uy * jt;
	const k = 1 / (SHELL * BALL_R * BALL_R);
	// (r x j: (BALL_R jy, -BALL_R jx, 0).)
	return {
		x: w.x + BALL_R * jy * k,
		y: w.y - BALL_R * jx * k,
		z: w.z,
	};
};
// Drawn along a stretch of air and floor (where its middle is every
// SAMPLE_MS: x, y, z, ...), spinning w0 as it begins: how it spins at each
// point (ShotPlay ws's way). In the air nothing turns its spin. Down on the
// floor, the hardwood pushes up on it as hard as it takes to turn its fall
// round (or, rolling, to hold it up) - and its grip on the ball's skin, up
// to FLOOR_GRIP of that push, drags the spin round till the skin stops
// skidding over the floor: a skid into a roll, as a ball does.
export const spinAlong = (pts: number[], w0: Pt3): number[] => {
	const ws: number[] = [w0.x, w0.y, w0.z];
	let wx = w0.x;
	let wy = w0.y;
	const wz = w0.z;
	const dt = SAMPLE_MS / 1000;
	const n = pts.length / 3;
	const k = 1 / (SHELL * BALL_R * BALL_R);
	let vz0 = n > 1 ? (pts[5]! - pts[2]!) / dt : 0;
	for (let i = 1; i < n; i++) {
		const a = (i - 1) * 3;
		const b = i * 3;
		const vx = (pts[b]! - pts[a]!) / dt;
		const vy = (pts[b + 1]! - pts[a + 1]!) / dt;
		const vz = (pts[b + 2]! - pts[a + 2]!) / dt;
		if (Math.min(pts[a + 2]!, pts[b + 2]!) < BALL_R + 0.03) {
			const jn = Math.max(0, vz - vz0 + GRAVITY * dt);
			// (Its skin at the bottom: r = (0, 0, -BALL_R).)
			const ux = vx - wy * BALL_R;
			const uy = vy + wx * BALL_R;
			const slide = Math.sqrt(ux * ux + uy * uy);
			if (slide > 1e-9 && jn > 0) {
				// (Where it goes is drawn already: only the spin gives - the
				// most, a roll.)
				const jt = Math.min(FLOOR_GRIP * jn, slide * SHELL) / slide;
				wx += -BALL_R * uy * jt * k;
				wy -= -BALL_R * ux * jt * k;
			}
		}
		vz0 = vz;
		ws.push(wx, wy, wz);
	}
	return ws;
};
