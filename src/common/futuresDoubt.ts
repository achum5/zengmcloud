import { mulberry32 } from "./sportsbookOdds.ts";

// THE WORLDS A PLAYOFF BOARD IS AVERAGED OVER. Two things a real book never
// knows about a playoff team, each drawn per team and per world, and the
// bracket worked out exactly in every world (sportsbookFutures.ts):
//
//   - How good it really is (its miss): the engine measurement's own normal
//     error plus the real book's doubt, a Student-t - a book is not just
//     unsure of a team by a point or two, it is now and then badly wrong
//     about one, and its prices carry that (see BOOK_DOUBT in getLines.ts,
//     fitted to real title boards).
//   - Who gets hurt: each of its men can be hurt in any playoff game he
//     plays, at the engine's own injury rate, for as long as the engine's
//     injury table keeps him out (HurtRisk). A favourite whose star goes
//     down for three weeks is a different team for them, and real boards
//     price that chance into every longshot.
//
// Every one of those draws is stratified (Latin hypercube): over the worlds,
// each team's miss runs through every 1/n-quantile of its distribution
// exactly once, and each man's injury day through every 1/n-quantile of his.
// So a team's own tail - a 1-in-200 world where it is far better than the
// book thinks, or where the favourite's star is out - is in the average at
// exactly its weight, not at whatever a random draw happened to give it: the
// longshots' prices hold still from one day to the next.

// THE REAL BOOK'S DOUBT, fitted to real playoff title boards: Westgate's
// before the 2016 playoffs (with the 73-9 Warriors and 67-15 Spurs, the
// 55-win 3-seed Thunder +1600, the 6-seed Mavericks +25000, the 8-seed
// Rockets +50000) and DraftKings' at the 2025 and 2026 play-ins (20 teams
// each, from +110 to +200000). Each board priced from the teams' real
// point differentials (SRS) by this file's worlds - the real book's doubt,
// every rotation player's injuries at the engine's rate - the exact
// brackets and the book's own hold (futuresPricing.ts), against the posted
// prices: a t with 6 degrees of freedom, scale 2 points at real basketball's
// 13-point game, fits best (log-odds error 0.35 over 50 posted prices, most
// of it the books' own reads of rosters a point differential can't see -
// the 2025 Lakers after the Doncic trade, +1400 on a +1.5). Narrower and
// the longshots go to the top rung where real books post +25000 to
// +70000; a normal at 2.5 fits as well, a t of 3 a little worse.
// In points, the scale goes with the league's own game-to-game noise.
export const BOOK_DOUBT_SIGMAS = 2 / 13;
export const BOOK_DOUBT_DOF = 6;
export const bookDoubtFor = (sigma: number): BookDoubt => ({
	scale: BOOK_DOUBT_SIGMAS * sigma,
	dof: BOOK_DOUBT_DOF,
});

export type BookDoubt = {
	// Scale of the t, in points of margin.
	scale: number;
	// Its degrees of freedom (the smaller, the fatter the tails).
	dof: number;
};

// One man's playoff injury risk, as his team's strength sees it.
export type HurtRisk = {
	// His chance of being hurt in a game he plays.
	hazard: number;
	// lengths[k]: the chance an injury keeps him out k days (the engine's
	// injury table, gamesRemaining as it is set).
	lengths: ArrayLike<number>;
	// His team's strength change (points) on a day he has d days left
	// (index d; 0 = back, so 0). Past the last entry, the last entry.
	drop: readonly number[];
};

export type World = {
	miss: Map<number, number>;
	// tid -> strength change per day from tonight (index 0), the last entry
	// holding after (0: everyone back). Only teams hurt in this world.
	hurt: Map<number, number[]>;
};

// Inverse of the standard normal CDF (Acklam's rational approximation,
// relative error under 1.2e-9).
export const normalQuantile = (p: number): number => {
	const a = [
		-3.969683028665376e1, 2.209460984245205e2, -2.759285104469687e2,
		1.38357751867269e2, -3.066479806614716e1, 2.506628277459239,
	];
	const b = [
		-5.447609879822406e1, 1.615858368580409e2, -1.556989798598866e2,
		6.680131188771972e1, -1.328068155288572e1,
	];
	const c = [
		-7.784894002430293e-3, -3.223964580411365e-1, -2.400758277161838,
		-2.549732539343734, 4.374664141464968, 2.938163982698783,
	];
	const d = [
		7.784695709041462e-3, 3.224671290700398e-1, 2.445134137142996,
		3.754408661907416,
	];
	const lo = 0.02425;
	if (p <= 0) {
		return -Infinity;
	}
	if (p >= 1) {
		return Infinity;
	}
	if (p < lo) {
		const q = Math.sqrt(-2 * Math.log(p));
		return (
			(((((c[0]! * q + c[1]!) * q + c[2]!) * q + c[3]!) * q + c[4]!) * q +
				c[5]!) /
			((((d[0]! * q + d[1]!) * q + d[2]!) * q + d[3]!) * q + 1)
		);
	}
	if (p > 1 - lo) {
		return -normalQuantile(1 - p);
	}
	const q = p - 0.5;
	const r = q * q;
	return (
		((((((a[0]! * r + a[1]!) * r + a[2]!) * r + a[3]!) * r + a[4]!) * r +
			a[5]!) *
			q) /
		(((((b[0]! * r + b[1]!) * r + b[2]!) * r + b[3]!) * r + b[4]!) * r + 1)
	);
};

// ln Gamma (Lanczos).
const lnGamma = (x: number): number => {
	const g = [
		76.18009172947146, -86.50532032941678, 24.01409824083091,
		-1.231739572450155, 0.1208650973866179e-2, -0.5395239384953e-5,
	];
	let y = x;
	const tmp = x + 5.5 - (x + 0.5) * Math.log(x + 5.5);
	let ser = 1.000000000190015;
	for (const gj of g) {
		y += 1;
		ser += gj / y;
	}
	return -tmp + Math.log((2.5066282746310007 * ser) / x);
};

// Continued fraction for the regularized incomplete beta (Numerical Recipes).
const betaCf = (a: number, b: number, x: number): number => {
	const tiny = 1e-300;
	let c = 1;
	let d = 1 - ((a + b) * x) / (a + 1);
	if (Math.abs(d) < tiny) {
		d = tiny;
	}
	d = 1 / d;
	let h = d;
	for (let m = 1; m <= 300; m++) {
		const m2 = 2 * m;
		let aa = (m * (b - m) * x) / ((a + m2 - 1) * (a + m2));
		d = 1 + aa * d;
		if (Math.abs(d) < tiny) {
			d = tiny;
		}
		c = 1 + aa / c;
		if (Math.abs(c) < tiny) {
			c = tiny;
		}
		d = 1 / d;
		h *= d * c;
		aa = (-(a + m) * (a + b + m) * x) / ((a + m2) * (a + m2 + 1));
		d = 1 + aa * d;
		if (Math.abs(d) < tiny) {
			d = tiny;
		}
		c = 1 + aa / c;
		if (Math.abs(c) < tiny) {
			c = tiny;
		}
		d = 1 / d;
		const del = d * c;
		h *= del;
		if (Math.abs(del - 1) < 1e-14) {
			break;
		}
	}
	return h;
};

const incompleteBeta = (a: number, b: number, x: number): number => {
	if (x <= 0) {
		return 0;
	}
	if (x >= 1) {
		return 1;
	}
	const bt = Math.exp(
		lnGamma(a + b) -
			lnGamma(a) -
			lnGamma(b) +
			a * Math.log(x) +
			b * Math.log(1 - x),
	);
	return x < (a + 1) / (a + b + 2)
		? (bt * betaCf(a, b, x)) / a
		: 1 - (bt * betaCf(b, a, 1 - x)) / b;
};

// Student t CDF.
export const studentTCdf = (t: number, dof: number): number => {
	const x = dof / (dof + t * t);
	const tail = 0.5 * incompleteBeta(dof / 2, 0.5, x);
	return t >= 0 ? 1 - tail : tail;
};

export const studentTQuantile = (p: number, dof: number): number => {
	if (!Number.isFinite(dof)) {
		return normalQuantile(p);
	}
	if (p === 0.5) {
		return 0;
	}
	if (p < 0.5) {
		return -studentTQuantile(1 - p, dof);
	}
	let lo = 0;
	let hi = 1;
	while (studentTCdf(hi, dof) < p) {
		hi *= 2;
	}
	for (let i = 0; i < 100; i++) {
		const mid = (lo + hi) / 2;
		if (studentTCdf(mid, dof) < p) {
			lo = mid;
		} else {
			hi = mid;
		}
		if (hi - lo < 1e-10 * Math.max(1, hi)) {
			break;
		}
	}
	return (lo + hi) / 2;
};

// The midpoint quantiles of n strata, normal and t: worked out once per
// (n, dof).
const quantileCache = new Map<string, Float64Array>();
const stratumQuantiles = (n: number, dof: number): Float64Array => {
	const key = `${n},${dof}`;
	let out = quantileCache.get(key);
	if (!out) {
		out = new Float64Array(n);
		for (let i = 0; i < n; i++) {
			const p = (i + 0.5) / n;
			out[i] = i >= n / 2 ? studentTQuantile(p, dof) : 0;
		}
		for (let i = 0; i < Math.floor(n / 2); i++) {
			out[i] = -out[n - 1 - i]!;
		}
		quantileCache.set(key, out);
	}
	return out;
};

const permutation = (n: number, rand: () => number): Int32Array => {
	const out = new Int32Array(n);
	for (let i = 0; i < n; i++) {
		out[i] = i;
	}
	for (let i = n - 1; i > 0; i--) {
		const j = Math.floor(rand() * (i + 1));
		const tmp = out[i]!;
		out[i] = out[j]!;
		out[j] = tmp;
	}
	return out;
};

// Days off an injury of each length, the quantiles of `lengths` (each
// stratum's midpoint).
const lengthQuantile = (lengths: ArrayLike<number>, u: number): number => {
	let cum = 0;
	let total = 0;
	for (let k = 0; k < lengths.length; k++) {
		total += lengths[k]!;
	}
	for (let k = 0; k < lengths.length; k++) {
		cum += lengths[k]! / total;
		if (cum >= u) {
			return k;
		}
	}
	return lengths.length - 1;
};

// The worlds: `n` of them, each with every team's miss and, for the teams a
// man of theirs is hurt for in it, their strength day by day. `sd` is a
// team's normal measurement error, `doubt` the real book's t on top (the
// two drawn as one: a team the book is a long way wrong about is wrong in
// both). `firstDay(tid)`: the playoff day its next game is on (its men can't
// be hurt before), `days`: how many days the bracket can still run.
export const drawWorlds = ({
	tids,
	sd,
	doubt,
	hurtRisks,
	firstDay,
	days,
	n,
	seed,
}: {
	tids: readonly number[];
	sd: (tid: number) => number;
	doubt?: BookDoubt;
	hurtRisks?: ReadonlyMap<number, readonly HurtRisk[]>;
	firstDay: (tid: number) => number;
	days: number;
	n: number;
	seed: number;
}): World[] => {
	const rand = mulberry32(seed);
	const worlds: World[] = Array.from({ length: n }, () => ({
		miss: new Map(),
		hurt: new Map(),
	}));
	const zs = stratumQuantiles(n, Infinity);
	const ts = doubt && doubt.scale > 0 ? stratumQuantiles(n, doubt.dof) : zs;
	for (const tid of tids) {
		const s = sd(tid);
		const scale = doubt?.scale ?? 0;
		if (s > 0 || scale > 0) {
			const perm = permutation(n, rand);
			for (let i = 0; i < n; i++) {
				const k = perm[i]!;
				worlds[i]!.miss.set(tid, s * zs[k]! + scale * ts[k]!);
			}
		}
		const risks = hurtRisks?.get(tid);
		if (!risks || days <= 0) {
			continue;
		}
		const start = Math.max(0, firstDay(tid));
		for (const risk of risks) {
			if (!(risk.hazard > 0) || risk.drop.length < 2) {
				continue;
			}
			const whenPerm = permutation(n, rand);
			const howLongPerm = permutation(n, rand);
			const logStay = Math.log(1 - Math.min(0.999, risk.hazard));
			for (let i = 0; i < n; i++) {
				const u = (whenPerm[i]! + 0.5) / n;
				// The game he's hurt in, counted from his team's next one.
				const game = Math.floor(Math.log(1 - u) / logStay);
				const hurtDay = start + game;
				if (hurtDay >= days - 1) {
					continue;
				}
				const out = lengthQuantile(risk.lengths, (howLongPerm[i]! + 0.5) / n);
				if (out <= 0) {
					continue;
				}
				const world = worlds[i]!;
				let arr = world.hurt.get(tid);
				const until = Math.min(days, hurtDay + 1 + out + 1);
				if (!arr) {
					arr = [];
					world.hurt.set(tid, arr);
				}
				while (arr.length < until) {
					arr.push(0);
				}
				// From the next day on: he has out - 1 days left, then fewer.
				for (let day = hurtDay + 1; day < until; day++) {
					const left = out - (day - hurtDay);
					if (left <= 0) {
						break;
					}
					arr[day]! += risk.drop[Math.min(left, risk.drop.length - 1)]!;
				}
			}
		}
	}
	return worlds;
};
