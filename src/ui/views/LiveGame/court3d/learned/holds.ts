// HOLDING IT: the last shot of a period, and a team ahead late, running the
// clock. Nothing is run for most of the trip: one man keeps it out top, 35 ft
// from the rim, his mates go to their places and stand there, and with a few
// seconds to the shot the play begins. Left to the planner, which goes by the
// time to the shot and the shot clock and knows nothing of the horn, such a
// trip was played as any other: five men touched it (NBA 3.4), nobody for
// longer than 7 s (NBA 13), and with 8 s left the man with it was 25 ft out, his
// nearest mate 11 ft from him (NBA 36 and 21).
//
// 81 SportVU games of 2015-16: trips of 6 s and more from the last of the ten
// over half court to the shot on which the man who had it then kept it out
// there for half of that and more - 8 in 100 on any other trip, 64 on the last
// shot of a period (let go with under 5.5 s left), 32 in the last three minutes
// of a game, from three behind to fifteen ahead. `HELD_LAST` and `HELD_LATE` are
// how many are held so here (the rest are the planner's, some of which it holds
// itself), by which the time the ball is with one man comes out as theirs.
// Tools: /mnt/project-files/threads/smart-late-game/court3d/.

type Rng = { next: () => number };

const HELD_LAST = 0.8;
// (Up to two minutes left; fewer the more there is, none from five.)
const HELD_LATE = { most: 0.4, from: 300, all: 120 };
const LAST_SHOT = 5.5; // [s left as it goes up]
const LEADS = [-3, 15] as const;
// (Too short a trip to hold it: s from half court to the shot.)
const LEAST = 6;

// What is on as a trip starts and how it ends.
export type HoldTrip = {
	// Seconds from when the last of the ten is over half court to the shot
	trip: number;
	// The clock as it goes up
	left: number;
	// In the last period, or overtime
	last: boolean;
	// How far ahead they are
	lead: number;
};

// How likely they are to hold it.
export const heldOdds = ({ trip, left, last, lead }: HoldTrip): number => {
	if (trip < LEAST) {
		return 0;
	}
	if (left < LAST_SHOT && (!last || Math.abs(lead) <= 3)) {
		return HELD_LAST;
	}
	if (!last || lead < LEADS[0] || lead > LEADS[1]) {
		return 0;
	}
	const { most, from, all } = HELD_LATE;
	return most * Math.max(0, Math.min(1, (from - left - trip) / (from - all)));
};

// When the play begins: tenths before the shot, one an NBA trip that was held.
// prettier-ignore
const NBA_GO: number[] = [
	4, 10, 14, 15, 17, 17, 17, 18, 21, 23, 23, 24, 24, 24, 25, 25,
	26, 26, 27, 27, 27, 28, 28, 29, 29, 29, 31, 31, 31, 31, 31, 31,
	32, 33, 33, 34, 34, 34, 34, 35, 35, 36, 36, 36, 36, 37, 37, 37,
	38, 38, 38, 39, 39, 39, 39, 39, 40, 40, 41, 41, 41, 41, 41, 42,
	42, 42, 43, 43, 44, 44, 45, 45, 46, 46, 47, 48, 49, 49, 49, 49,
	50, 50, 51, 51, 51, 52, 52, 52, 52, 52, 53, 53, 53, 55, 55, 56,
	57, 58, 58, 60, 60, 61, 61, 62, 63, 63, 63, 65, 71, 71, 72, 75,
	82,
];
// (As far on in them as `u`, 0 to 1 - and never the first part of the trip.)
export const goAt = (trip: number, u: number): number =>
	Math.min(
		NBA_GO[Math.min(NBA_GO.length - 1, Math.floor(u * NBA_GO.length))]! / 10,
		0.6 * trip,
	);

// (No later than the shooter can get to where he shoots `far` ft from his
// place, at a run - given the ball first, if another man has held it. s)
const GO_PACE = 12;
export const goLeast = (far: number, his: boolean): number =>
	0.5 + far / GO_PACE + (his ? 0 : 0.7);

// Where the five of them stood 2 s before it began, one row a trip: the man
// with it, then his mates, the tallest first (x, y, ft; the rim at 5.25, 25).
// prettier-ignore
const NBA_FIVES: number[] = [
	40, 43, 15, 18, 32, 1, 3, 49, 6, 1, 44, 35, 7, 38, 11, 15, 26, 3, 14, 48,
	43, 26, 2, 21, 28, 4, 6, 48, 6, 2, 36, 24, 12, 14, 6, 41, 2, 24, 20, 27,
	40, 26, 21, 24, 24, 25, 3, 41, 21, 42, 26, 51, 23, 28, 10, 8, 6, 21, 12, 46,
	31, 5, 34, 34, 12, 22, 12, 46, 6, 1, 45, 32, 19, 16, 23, 2, 5, 47, 12, 4,
	43, 25, 18, 30, 20, 29, 9, 1, 7, 48, 39, 44, 19, 3, 8, 37, 6, 2, 13, 49,
	24, 5, 17, 30, 12, 31, 30, 37, 10, 7, 42, 35, 10, 2, 22, 22, 0, 31, 12, 49,
	43, 4, 7, 48, 7, 37, 39, 41, 6, 1, 44, 19, 4, 2, 9, 49, 1, 12, 25, 35,
	42, 10, 24, 38, 21, 23, 39, 31, 31, 28, 41, 18, 3, 16, 20, 48, 5, 1, 6, 48,
	43, 20, 1, 38, 8, 48, 23, 15, 3, 2, 43, 24, 4, 35, 11, 45, 13, 3, 4, 42,
	43, 24, 20, 17, 7, 2, 36, 49, 5, 48, 40, 25, 6, 2, 7, 49, 14, 34, 3, 13,
	42, 27, 23, 26, 5, 37, 9, 1, 9, 48, 42, 25, 2, 23, 10, 24, 5, 48, 7, 1,
	44, 21, 17, 21, 25, 49, 9, 1, 5, 48, 40, 36, 7, 33, 27, 18, 8, 4, 5, 48,
	44, 28, 6, 17, 2, 45, 8, 50, 8, 1, 42, 26, 3, 36, 3, 13, 7, 49, 19, 3,
	30, 42, 23, 37, 3, 47, 9, 2, 26, 9, 42, 36, 26, 23, 3, 49, 4, 2, 27, 4,
	42, 42, 26, 22, 7, 1, 3, 48, 22, 1, 44, 23, 7, 49, 25, 25, 23, 4, 1, 33,
	43, 25, 13, 44, 24, 33, 6, 4, 2, 16, 43, 25, 24, 15, 25, 34, 3, 1, 7, 49,
	36, 42, 11, 3, 5, 48, 28, 10, 19, 22, 36, 7, 10, 35, 7, 1, 30, 43, 27, 22,
	40, 8, 9, 3, 9, 47, 23, 3, 33, 41, 43, 15, 2, 14, 6, 3, 8, 49, 29, 44,
	44, 16, 18, 33, 0, 38, 5, 2, 23, 45, 42, 29, 15, 37, 1, 37, 2, 28, 18, 1,
	40, 7, 28, 14, 14, 35, 4, 47, 28, 45, 41, 13, 21, 22, 25, 43, 4, 48, 6, 1,
	42, 27, 20, 23, 6, 1, 18, 47, 5, 49, 40, 24, 16, 16, 5, 49, 22, 33, 10, 3,
	44, 23, 4, 48, 29, 18, 15, 36, 19, 1, 41, 20, 17, 37, 2, 29, 2, 35, 12, 16,
	36, 17, 19, 34, 6, 44, 27, 18, 3, 3, 37, 9, 28, 19, 21, 41, 3, 2, 8, 42,
	35, 18, 5, 15, 23, 34, 8, 2, 27, 43, 40, 20, 6, 16, 4, 5, 4, 12, 6, 49,
	39, 33, 2, 12, 31, 20, 8, 48, 9, 1, 42, 22, 6, 49, 9, 35, 5, 4, 3, 13,
	44, 11, 20, 32, 26, 48, 8, 1, 9, 48, 42, 25, 7, 8, 12, 38, 20, 47, 13, 1,
	39, 29, 30, 20, 6, 48, 15, 8, 18, 17, 43, 39, 26, 4, 22, 26, 7, 49, 6, 2,
	34, 25, 9, 18, 9, 34, 20, 3, 20, 47, 41, 30, 6, 2, 31, 4, 34, 29, 8, 49,
	42, 8, 11, 48, 24, 29, 36, 46, 7, 2, 42, 21, 5, 35, 22, 20, 7, 49, 17, 11,
	43, 23, 26, 24, 8, 46, 17, 47, 6, 1, 43, 9, 21, 21, 5, 49, 35, 42, 2, 1,
	42, 5, 4, 5, 12, 29, 7, 47, 11, 26, 32, 25, 23, 24, 10, 52, 2, 38, 4, 1,
	43, 27, 5, 2, 11, 49, 8, 12, 2, 34, 35, 6, 12, 49, 20, 7, 27, 38, 7, 46,
	35, 16, 25, 44, 5, 49, 5, 1, 1, 11, 42, 44, 2, 1, 21, 25, 28, 5, 1, 49,
	44, 23, 16, 14, 7, 48, 18, 34, 6, 1, 44, 13, 2, 36, 14, 45, 8, 2, 18, 4,
	42, 19, 12, 40, 9, 3, 19, 38, 26, 48, 43, 9, 9, 18, 4, 1, 19, 46, 4, 49,
	36, 15, 12, 42, 32, 39, 7, 49, 6, 2, 37, 13, 6, 13, 24, 28, 5, 3, 10, 49,
	39, 12, 6, 14, 3, 47, 11, 1, 28, 44, 41, 24, 19, 12, 11, 47, 11, 1, 15, 17,
	41, 37, 10, 18, 4, 2, 17, 3, 6, 48, 44, 42, 2, 3, 5, 48, 34, 38, 26, 5,
	42, 25, 6, 29, 5, 2, 7, 49, 19, 3, 33, 46, 20, 22, 6, 2, 7, 48, 26, 8,
	32, 11, 11, 32, 7, 8, 22, 47, 5, 20, 32, 41, 9, 6, 32, 16, 11, 2, 2, 49,
	43, 32, 24, 3, 10, 48, 11, 34, 19, 34, 40, 21, 19, 48, 8, 47, 10, 34, 18, 17,
	40, 28, 18, 15, 5, 48, 2, 12, 3, 2, 41, 26, 7, 43, 20, 17, 26, 6, 1, 25,
	29, 44, 14, 30, 28, 32, 9, 2, 7, 49, 41, 43, 1, 8, 24, 16, 8, 2, 4, 49,
	39, 6, 3, 34, 3, 1, 10, 48, 29, 42, 42, 5, 15, 34, 38, 32, 7, 48, 32, 43,
	38, 7, 21, 31, 8, 49, 5, 2, 30, 42, 42, 21, 1, 36, 2, 18, 7, 49, 8, 2,
	44, 37, 10, 33, 5, 13, 6, 49, 12, 2, 35, 12, 17, 19, 16, 10, 22, 16, 30, 40,
	41, 23, 11, 16, 5, 1, 6, 49, 23, 45, 30, 12, 17, 31, 15, 19, 14, 49, 32, 38,
	41, 25, 12, 32, 13, 15, 10, 2, 19, 49, 41, 23, 32, 24, 30, 33, 6, 2, 22, 48,
	44, 6, 32, 12, 8, 38, 26, 47, 42, 42, 40, 25, 13, 36, 19, 15, 5, 15, 3, 21,
	43, 18, 15, 1, 7, 49, 7, 1, 28, 42, 43, 10, 39, 45, 16, 22, 7, 47, 6, 1,
	29, 51, 23, 18, 17, 23, 7, 2, 12, 37, 30, 7, 17, 20, 30, 28, 6, 48, 17, 40,
	42, 41, 8, 14, 12, 13, 6, 48, 21, 2, 32, 13, 26, 28, 4, 26, 3, 11, 10, 48,
	26, 44, 24, 14, 13, 10, 15, 33, 9, 18, 37, 25, 18, 34, 1, 10, 9, 1, 6, 49,
	41, 15, 11, 4, 6, 36, 7, 47, 10, 7, 31, 42, 7, 41, 20, 14, 26, 12, 36, 18,
	36, 40, 5, 9, 19, 18, 5, 2, 5, 49, 40, 20, 25, 32, 7, 13, 6, 48, 10, 2,
	40, 35, 10, 16, 7, 1, 23, 5, 2, 14, 42, 33, 1, 14, 1, 41, 7, 49, 27, 25,
	41, 15, 8, 42, 7, 37, 7, 48, 35, 18,
];
const ROW = 10;
const MIDDLE = 25;

// The places of the man with it and his four mates (`mates`: the tallest first,
// where each is now) for this one: an NBA five's, on the side of the floor that
// is the shorter way for them, and each big man's place to a big man unless
// another is much the nearer. Of a few such fives the one that is the shortest
// way: NBA men stop about where they come over half court (the man with it 7 ft
// on from there, half of them; his mates 14).
const SHORTER = 6; // [ft a place in the order of height is worth]
const LOOKS = 8;
const OWN = 3; // [his own way counts this much more than a mate's]
const BACK = 3; // [and back out, which NBA men holding it did not go, more still]
const ORDERS: number[][] = [];
for (let a = 0; a < 4; a++) {
	for (let b = 0; b < 4; b++) {
		for (let c = 0; c < 4; c++) {
			if (a !== b && a !== c && b !== c) {
				ORDERS.push([a, b, c, 6 - a - b - c]);
			}
		}
	}
}
export const holdFive = (
	now: readonly (readonly [number, number])[],
	rng: Rng,
): [number, number][] => {
	let best: [number, number][] = [];
	let least = Infinity;
	let row = 0;
	for (let n = 0; n < 2 * LOOKS; n++) {
		const flip = n % 2 === 1;
		if (!flip) {
			row = ROW * Math.floor((rng.next() * NBA_FIVES.length) / ROW);
		}
		const at = (k: number): [number, number] => {
			const y = NBA_FIVES[row + 2 * k + 1]!;
			return [NBA_FIVES[row + 2 * k]!, flip ? 2 * MIDDLE - y : y];
		};
		const way = (m: number, p: [number, number]) =>
			Math.hypot(p[0] - now[m]![0], p[1] - now[m]![1]);
		const own = OWN * way(0, at(0)) + BACK * Math.max(0, at(0)[0] - now[0]![0]);
		for (const order of ORDERS) {
			let cost = own;
			for (const [m, k] of order.entries()) {
				cost += way(m + 1, at(k + 1)) + SHORTER * Math.abs(m - k);
			}
			if (cost < least) {
				least = cost;
				best = [at(0), ...order.map((k) => at(k + 1))];
			}
		}
	}
	return best;
};

// How long they take to get to their places [tenths]: there well before the
// play begins, and stood there till it does.
export const HOLD_SET = 35;

// The man with it walks straight to his place [ft/s], no farther off his way
// there than this [ft], and from then on is always this near to being stood at
// it [tenths].
export const HOLD_PACE = 5;
export const HOLD_ABOUT = 4;
export const HOLD_STILL = 10;
// (Now and then a step or two to one side, or back: as far as NBA men holding
// it moved about, ft.)
const STEP = { out: 1, across: 2 };
export const stepAbout = (
	[x, y]: readonly [number, number],
	rng: Rng & { normal: () => number },
): [number, number] => [
	x + STEP.out * rng.normal(),
	y + STEP.across * rng.normal(),
];
