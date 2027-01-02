// WHO HAS IT ON THE WAY (the realistic engine, realistic.ts): the passes between
// how a trip began and what it came to. The two ends are settled elsewhere, by the
// players' ratings: who won the ball or had it thrown in to him, who shoots it or
// loses it, off whose pass, and how many seconds later. What is drawn here is the
// way from the one to the other: how many passes that took, who had it in between
// and for how long. It changes nothing of the game, so it is only drawn for the
// play-by-play (see touches in PlayByPlayLogger.ts).
//
// Fit to 258 games the NBA's cameras tracked in 2015-16: 35,000 trips, 73,000
// passes, with the men's own ratings of that season. Tools and numbers:
// /mnt/project-files/threads/sim-engine.

export type WonBy = "basket" | "board" | "ownBoard" | "steal" | "dead";
export type Ended =
	| { how: "assisted" | "alone"; shot: "rim" | "post" | "mid" | "three" }
	| { how: "lost" | "stopped" };

// The ratings it goes by
type Man = { compositeRating: { passing: number; rebounding: number } };

// HOW MANY: the log odds of a pass more, on a trip of ten seconds and for every
// e-fold on that, by how it began and ended (on top of 1 over their number, and of
// fewer and fewer in the end: TIRED) - and of none at all. An e-fold is 2.7 times
// as long.
const PASSES: Record<WonBy, { more: number; longer: number; none: number }> = {
	basket: { more: -0.39, longer: 1.65, none: -0.53 },
	board: { more: -0.26, longer: 1.42, none: -0.61 },
	ownBoard: { more: -0.04, longer: 0.96, none: -0.45 },
	steal: { more: -0.04, longer: 1.28, none: -0.06 },
	dead: { more: -0.15, longer: 1.2, none: -0.18 },
};
const ENDS: Record<Ended["how"], { more: number; longer: number }> = {
	assisted: { more: 0, longer: 0.35 },
	alone: { more: -0.48, longer: 0.4 },
	lost: { more: -0.18, longer: 0.12 },
	stopped: { more: -0.21, longer: 0.22 },
};
const TIRED = 1.7 / 25;
const MOST = 13;

// WHO GETS THEM, by how he passes and rebounds beside the rest of the five: the
// first finds the guard who brings it up, the others a passer a little sooner than
// a big man. And a passer who begins with it keeps it: no pass at all the likelier,
// each of many the less.
const GETS_FIRST = { passing: 5.35, rebounding: -1.36 };
const GETS = { passing: 2.33, rebounding: 0 };
const KEEPS = { none: 4.7, each: -1.03 };

// FOR HOW LONG, from when it gets to him till it gets to the next. Nobody has it for
// less than LEAST; of the time there is on top of that he has a share, on the log
// odds (with so much luck in it). The last man's is settled first - a catch and
// shoot is as quick on a long trip as on a short one - then the first's, then the
// others' in order, each of what is left.
const LEAST = 0.3; // [seconds]
type Share = { base: number; longer: number; passes: number; luck: number };
const LAST: Record<
	"assisted" | "alone",
	Record<"rim" | "post" | "mid" | "three", Share>
> = {
	assisted: {
		rim: { base: -2.05, longer: -0.85, passes: -0.28, luck: 0.6 },
		post: { base: -1.86, longer: -0.68, passes: -0.35, luck: 0.53 },
		mid: { base: -2.32, longer: -0.96, passes: -0.07, luck: 0.45 },
		three: { base: -2.79, longer: -1.17, passes: -0.05, luck: 0.29 },
	},
	alone: {
		rim: { base: 0.4, longer: -0.55, passes: -1.28, luck: 0.78 },
		post: { base: 0.01, longer: -0.79, passes: -0.7, luck: 0.49 },
		mid: { base: 0.1, longer: -0.77, passes: -0.78, luck: 0.55 },
		three: { base: 0.56, longer: -0.27, passes: -1.42, luck: 0.67 },
	},
};
const LAST_OTHER: Record<"lost" | "stopped", Share> = {
	lost: { base: -0.67, longer: -0.22, passes: -1.01, luck: 0.85 },
	stopped: { base: -0.5, longer: -0.05, passes: -1.3, luck: 0.9 },
};
const FIRST: Record<WonBy, number> = {
	basket: -0.08,
	board: -0.3,
	ownBoard: 0.19,
	steal: -0.19,
	dead: -0.18,
};
const FIRST_SHARE = {
	men: -1.1,
	longer: -0.03,
	passing: 5.4,
	rebounding: -5.3,
	luck: 0.67,
};
const NEXT = 0.06;
const NEXT_SHARE = {
	men: -1.24,
	longer: 0.08,
	passing: 3.3,
	rebounding: -2.6,
	luck: 0.71,
};

const logistic = (x: number) => 1 / (1 + Math.exp(-x));
const luck = (random: () => number) => {
	const u = Math.min(0.999, Math.max(0.001, random()));
	return Math.log(u / (1 - u));
};

const drawn = (weights: readonly number[], random: () => number) => {
	let r = random() * weights.reduce((sum, x) => sum + x, 0);
	for (const [i, x] of weights.entries()) {
		r -= x;
		if (x > 0 && r < 0) {
			return i;
		}
	}
	return weights.findLastIndex((x) => x > 0);
};

export const touchesOf = ({
	won,
	ended,
	five,
	begins,
	thrower,
	passer,
	endsWith,
	seconds,
	random,
}: {
	won: WonBy;
	ended: Ended;
	five: readonly Man[];
	// How likely each of them is to begin with it, knowing nothing of what it came
	// to (nothing known at all, off a jump ball). All by their place in the five.
	begins: readonly number[] | undefined;
	// Who threw it in to him, and whose pass the last one has to be
	thrower?: number;
	passer?: number;
	// Can he have it in the end?
	endsWith: (i: number) => boolean;
	// ... which is so long after the first one got it
	seconds: number;
	random: () => number;
}): { man: number; at: number }[] => {
	const men = five.length;
	let passing = 0;
	let rebounding = 0;
	for (const { compositeRating } of five) {
		passing += compositeRating.passing / men;
		rebounding += compositeRating.rebounding / men;
	}
	const goesBy = (
		i: number,
		by: { passing: number; rebounding: number },
	): number => {
		const his = five[i]!.compositeRating;
		return (
			by.passing * (his.passing - passing) +
			by.rebounding * (his.rebounding - rebounding)
		);
	};
	const getsFirst = five.map((_, i) => Math.exp(goesBy(i, GETS_FIRST)));
	const gets = five.map((_, i) => Math.exp(goesBy(i, GETS)));

	const time = Math.max(0.3, seconds);
	const longer = Math.log(time / 10);
	const trip = PASSES[won];
	const end = ENDS[ended.how];
	const more = Math.exp(
		trip.more + end.more + (trip.longer + end.longer) * longer,
	);

	// Of all the ways it can go: toEnd[n][i], how much there is of those of n
	// passes from him on that end like this, and from[i][n], how much there is of
	// a trip he begins with it and n passes in all.
	const allWays = (ends: (i: number) => boolean, off: number | undefined) => {
		const toEnd: number[][] = [five.map((_, i) => (ends(i) ? 1 : 0))];
		const ways = (n: number, i: number, to: readonly number[]) =>
			n === 1 && off !== undefined && off !== i
				? 0
				: toEnd[n - 1]!.reduce(
						(sum, left, j) => (j === i ? sum : sum + to[j]! * left),
						0,
					);
		for (let n = 1; n < MOST; n++) {
			toEnd.push(five.map((_, i) => ways(n, i, gets)));
		}
		const from = (i: number) => {
			const his = five[i]!.compositeRating.passing - passing;
			const each = more * Math.exp(KEEPS.each * his);
			const none = off === undefined || off === thrower ? toEnd[0]![i]! : 0;
			const odds = [none * Math.exp(trip.none + KEEPS.none * his)];
			let x = 1;
			for (let n = 1; n <= MOST; n++) {
				x *= each / n;
				odds.push(x * Math.exp(-TIRED * n * n) * ways(n, i, getsFirst));
			}
			return odds;
		};
		return { toEnd, from };
	};
	const { toEnd, from } = allWays(endsWith, passer);
	const sum = (odds: readonly number[]) => odds.reduce((a, x) => a + x, 0);

	// Whoever it was that began with it, it came to this
	const may = begins ?? getsFirst;
	let first = may.findIndex((x) => x > 0);
	if (may.findLastIndex((x) => x > 0) !== first) {
		const any = allWays(() => true, undefined);
		first = drawn(
			may.map((x, i) => (x > 0 ? (x * sum(from(i))) / sum(any.from(i)) : 0)),
			random,
		);
	}
	const passes = Math.max(0, drawn(from(first), random));

	// Who
	const who = [first];
	for (let left = passes - 1; left >= 0; left--) {
		const has = who.at(-1)!;
		const to = who.length === 1 ? getsFirst : gets;
		who.push(
			drawn(
				toEnd[left]!.map((x, j) => (j === has ? 0 : to[j]! * x)),
				random,
			),
		);
	}

	// For how long
	const least = Math.min(LEAST, seconds / (2 * who.length));
	let left = seconds - least * who.length;
	const times = who.map(() => least);
	const takes = (i: number, share: number) => {
		times[i]! += left * share;
		left -= left * share;
	};
	const efolds = () => Math.log(Math.max(0.1, left) / 10);
	if (passes > 0) {
		const last =
			ended.how === "assisted" || ended.how === "alone"
				? LAST[ended.how][ended.shot]
				: LAST_OTHER[ended.how];
		takes(
			passes,
			logistic(
				last.base +
					last.longer * efolds() +
					last.passes * Math.log(passes) +
					last.luck * luck(random),
			),
		);
	}
	for (let i = 0; i < passes - 1; i++) {
		const by = i === 0 ? FIRST_SHARE : NEXT_SHARE;
		takes(
			i,
			logistic(
				(i === 0 ? FIRST[won] : NEXT) +
					by.men * Math.log(passes - 1 - i) +
					by.longer * efolds() +
					goesBy(who[i]!, by) +
					by.luck * luck(random),
			),
		);
	}
	takes(Math.max(0, passes - 1), 1);

	let at = 0;
	return who.map((man, i) => {
		const got = at;
		at += times[i]!;
		return { man, at: got };
	});
};
