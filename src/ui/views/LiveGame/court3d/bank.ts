import type { Pt } from "./geometry.ts";

// HOW HARD HE IS TURNING on the run (see PlayerState's bank): a man coming
// round a corner at speed is pushed out of it, and leans into it to stay on
// his feet - the faster and the tighter, the further. As hard as his way
// has come round over the last BANK_MS at the speed he is going (feet a
// second, a second, sideways) against all a man's feet will hold - round to
// his left positive - a moment behind, as his lean into a start is, and
// nothing to speak of left out: the wobble of a stride is not a turn.
const BANK_FULL = 34;
const BANK_MIN = 0.12;
const BANK_MS = 130;
const BANK_LAGS = [0, 65, 130];
// (Slower than this, feet a second, he is not running through a turn - he
// is stepping round.)
const BANK_PACE = 5;
// Transfer from stepping to running through the bend over the same
// speed range as a slow jog. Zero slope at each end keeps the shoulders
// from snapping when a player brakes through this range.
const BANK_RUN = 7;
export const bankFrom = (
	spot: (t: number) => Pt,
	t: number,
	ms = BANK_MS,
	lags = BANK_LAGS,
): number => bankBy(spotBy, spot, t, ms, lags);
// (The same, where he is `spot(of, t, out)` written into `out` - nothing
// made to ask it: every man, every frame.)
const bankA = { x: 0, y: 0 };
const bankB = { x: 0, y: 0 };
const bankC = { x: 0, y: 0 };
const bankD = { x: 0, y: 0 };
const bankE = { x: 0, y: 0 };
export const bankBy = <C>(
	spot: (of: C, t: number, out: Pt) => void,
	of: C,
	t: number,
	ms = BANK_MS,
	lags = BANK_LAGS,
): number => {
	if (ms <= 0 || lags.length === 0) {
		return 0;
	}
	const dt = ms / 1000;
	const shared = lags === BANK_LAGS && ms === BANK_MS;
	let sum = 0;
	for (let i = 0; i < lags.length; i++) {
		const lag = lags[i]!;
		// At a full window of lag, B and C are the first window's A
		// and B. Keep both intact while sampling the half-window.
		const reuse = shared && i === 2;
		const a = shared && i !== 0 ? bankD : bankA;
		const b = reuse ? bankA : shared && i === 1 ? bankE : bankB;
		const c = reuse ? bankB : bankC;
		spot(of, t - lag - 2 * ms, a);
		if (!reuse) {
			spot(of, t - lag - ms, b);
			spot(of, t - lag, c);
		}
		const ux = (b.x - a.x) / dt;
		const uy = (b.y - a.y) / dt;
		const vx = (c.x - b.x) / dt;
		const vy = (c.y - b.y) / dt;
		const pace = (Math.hypot(ux, uy) + Math.hypot(vx, vy)) / 2;
		if (pace <= BANK_PACE) {
			continue;
		}
		// (His left is (sin, -cos) of the way he goes: sideways to it, the
		// change in his way.)
		const left = -(ux * vy - uy * vx) / pace / dt;
		const u = Math.min(1, (pace - BANK_PACE) / (BANK_RUN - BANK_PACE));
		const running = u * u * (3 - 2 * u);
		sum += running * Math.max(-1, Math.min(1, left / BANK_FULL));
	}
	const d = sum / lags.length;
	return (
		(Math.sign(d) * Math.max(0, Math.abs(d) - BANK_MIN)) / (1 - BANK_MIN) || 0
	);
};
const spotBy = (spot: (t: number) => Pt, t: number, out: Pt) => {
	const p = spot(t);
	out.x = p.x;
	out.y = p.y;
};
