// Symmetric motion windows around the current frame, in milliseconds.
// The center sample is at index TIP_HS.length.
export const TIP_HS = [200, 300, 400] as const;
const TIP_SHARE = 0.42;
// (Film has men pushing hardest 12 to 17 degrees over their feet. Much past
// this, though, and his legs don't reach: more feet pulled along the floor.)
const TIP_MOST = 13;
const TIP_STEP = 0.45;

const clamp = (u: number) => Math.max(0, Math.min(1, u));
const ease = (x: number) => {
	const u = clamp(x);
	return u * u * (3 - 2 * u);
};

// HOW HARD HE IS PUSHING OFF THE FLOOR, along the floor, and how fast he
// goes - the one load every lean of his is worked out from (tipOf: all of
// him over his feet; chestOn: his chest on his hips). [ax, ay] in gravities,
// [vx, vy] in feet a second, and how much of it is so, 0 to 1: eased out to
// none as a cut comes within the shortest window.
export type Load = [
	ax: number,
	ay: number,
	vx: number,
	vy: number,
	share: number,
];
export const loadFromSamples = (
	xs: Float64Array,
	ys: Float64Array,
	near: number,
	gravity: number,
): Load | undefined => {
	const n = TIP_HS.length;
	const first = TIP_HS[0];
	if (near <= first) {
		return undefined;
	}
	let ax = 0;
	let ay = 0;
	let total = 0;
	// Only include windows entirely on this side of a discontinuity.
	// Bring each longer estimate in over 100 ms so changing the number
	// of usable windows cannot abruptly change the direction of lean.
	for (let j = 0; j < n; j++) {
		const h = TIP_HS[j]!;
		if (near <= h) {
			break;
		}
		const weight = j === 0 ? 1 : ease((near - h) / 100);
		const a = n - 1 - j;
		const b = n + 1 + j;
		const seconds = h / 1000;
		const scale = weight / (seconds * seconds);
		ax += (xs[a]! + xs[b]! - 2 * xs[n]!) * scale;
		ay += (ys[a]! + ys[b]! - 2 * ys[n]!) * scale;
		total += weight;
	}
	const seconds = (2 * first) / 1000;
	return [
		ax / total / gravity,
		ay / total / gravity,
		(xs[n + 1]! - xs[n - 1]!) / seconds,
		(ys[n + 1]! - ys[n - 1]!) / seconds,
		ease((near - first) / (TIP_HS[n - 1]! - first)),
	];
};

// ALL OF HIM OVER HIS FEET: degrees, the way he is pushing.
export const tipOf = (load: Load): [number, number] | undefined => {
	const [ax, ay, vx, vy, share] = load;
	const pace = Math.hypot(vx, vy);
	const effort = TIP_STEP + (1 - TIP_STEP) * clamp((pace - 4) / 6);
	const push = Math.hypot(ax, ay);
	const angle =
		effort *
		share *
		Math.min(TIP_MOST, (TIP_SHARE * Math.atan(push) * 180) / Math.PI);
	if (angle <= 0.3) {
		return undefined;
	}
	// Ease away from the noise floor without changing full-strength lean.
	const scale = (angle * ease((angle - 0.3) / 0.3)) / push;
	return [ax * scale, ay * scale];
};

// HIS CHEST, GOING AND STOPPING. A man on the run throws his chest on out
// over his feet to get going and brings it up over them to stop, a good deal
// further than the rest of him tips: up to CHEST_GO degrees on, CHEST_STOP
// back, three quarters of it by CHEST_PUSH gravities. At a step it goes only
// as all of him does. (Off broadcast film, the camera solved off the painted
// lines, at 11 feet a second and up: bent 8 to 18 degrees running on, 26 to
// 40 getting going, 6 at the most pulling up; at 3 to 7, 12 at the most.
// These have the men of three games, measured the same way, at 18, 26 to 31
// and 2 to 11: short of film on the hardest starts, where it has a handful.)
const CHEST_GO = 48;
const CHEST_STOP = 21;
const CHEST_PUSH = 0.3;
const CHEST_FROM = 4;
const CHEST_BY = 8;
// How hard, of all it can be, the way he pushes: 0 to 1.
export const pushOf = (load: Load): [number, number] => {
	const [ax, ay] = load;
	const push = Math.hypot(ax, ay);
	const k = push > 0 ? Math.tanh(push / CHEST_PUSH) / push : 0;
	return [ax * k, ay * k];
};
// (`push`, `pace` and `tip` the way he faces: going back or sideways, his
// chest goes only as all of him does.)
export const chestOn = (push: number, pace: number, tip: number): number => {
	const w = clamp((pace - CHEST_FROM) / (CHEST_BY - CHEST_FROM));
	return tip + ((push > 0 ? CHEST_GO : CHEST_STOP) * push - tip) * w;
};
// (No further over than a man bends: all of what is asked up to CHEST_BEND
// degrees, less and less of it past that, CHEST_BEND_MOST at the very most -
// one man in ten on film is past 48 getting going. How far on from `at` a
// chest goes that would go `on` more.)
const CHEST_BEND = 36;
const CHEST_BEND_MOST = 54;
const bent = (x: number): number => {
	const span = CHEST_BEND_MOST - CHEST_BEND;
	return x <= CHEST_BEND
		? x
		: CHEST_BEND + span * Math.tanh((x - CHEST_BEND) / span);
};
export const chestOut = (at: number, on: number): number =>
	on > 0 ? bent(at + on) - bent(at) : on;
// AND ONCE HE IS GOING, HE COMES UP. The run's pictures lean as far as men
// do getting going (see GAITS.run); running on at a steady pace, film has
// them CHEST_UP degrees nearer upright by CHEST_UP_BY feet a second.
const CHEST_UP = 12;
const CHEST_UP_FROM = 8;
const CHEST_UP_BY = 13;
export const chestUp = (pace: number): number =>
	CHEST_UP * ease((pace - CHEST_UP_FROM) / (CHEST_UP_BY - CHEST_UP_FROM));
