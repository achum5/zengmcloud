// Exact pick probabilities of a lottery that draws `numToPick` teams one after
// another, each draw by the balls still in the drum, and hands the picks after
// those out in the order the teams are listed.
//
// Counting every set of teams that could be drawn grows with the number of
// different ball counts: a tiered lottery's bonuses give nearly every team its
// own, which took seconds, or an estimate. But drawing by balls is the same as
// giving every team an alarm that goes off at a random time, with a rate
// proportional to its balls, and taking the first `numToPick` alarms. At a
// given time the alarms are independent, so the chance that k of a group have
// gone off is a small product, whatever their balls. What's left is one
// integral over time, done numerically to about 12 digits.

// Trapezoid rule with t = exp(s - exp(-s)), which makes the integrands vanish doubly exponentially at the start, and evenly spaced s converge exponentially fast
const STEP = 0.05;
const S_MIN = -3.75;

// exp(-TAIL) is what's left of the slowest alarm at the last time looked at
const TAIL = 40;

/**
 * Returns probs[team][pick], both 0 indexed, in the order of `balls`, undefined for a pick a team can't get. A team without any balls can't be drawn. If fewer than `numToPick` teams have balls, only that many are drawn.
 */
export const getWeightedDrawProbs = (balls: number[], numToPick: number) => {
	const n = balls.length;
	const probs = balls.map(() => new Array<number>(n).fill(0));
	const onlyPossible = () =>
		probs.map((row) => row.map((prob) => (prob === 0 ? undefined : prob)));

	const total = Math.sumPrecise(balls);
	const rates = balls.map((x) => (total > 0 ? x / total : 0));
	const positiveRates = rates.filter((rate) => rate > 0);
	const numDrawn = Math.min(numToPick, positiveRates.length);
	if (numDrawn === 0) {
		for (const [i, row] of probs.entries()) {
			row[i] = 1;
		}
		return onlyPossible();
	}

	const width = numDrawn + 1;

	// For the first i teams: [i][k] is the chance that k of them have been drawn, and the rate at which it's becoming k (from k - 1) right now. Same for the teams from i on.
	const makeTable = () =>
		Array.from({ length: n + 1 }, () => new Float64Array(width));
	const ahead = makeTable();
	const aheadRate = makeTable();
	const behind = makeTable();
	const behindRate = makeTable();
	ahead[0]![0] = 1;
	behind[n]![0] = 1;

	const addTeam = (
		from: Float64Array,
		fromRate: Float64Array,
		to: Float64Array,
		toRate: Float64Array,
		rate: number,
		notDrawn: number,
	) => {
		for (let k = 0; k < width; k++) {
			to[k] = from[k]! * notDrawn;
			toRate[k] = fromRate[k]! * notDrawn;
			if (k > 0) {
				to[k]! += from[k - 1]! * (1 - notDrawn);
				toRate[k]! +=
					fromRate[k - 1]! * (1 - notDrawn) + from[k - 1]! * rate * notDrawn;
			}
		}
	};

	const sMax = Math.log(TAIL / Math.min(...positiveRates));
	for (let s = S_MIN; s <= sMax + STEP; s += STEP) {
		const time = Math.exp(s - Math.exp(-s));
		const dt = STEP * time * (1 + Math.exp(-s));
		const notDrawn = rates.map((rate) => Math.exp(-rate * time));

		for (let i = 0; i < n; i++) {
			addTeam(
				ahead[i]!,
				aheadRate[i]!,
				ahead[i + 1]!,
				aheadRate[i + 1]!,
				rates[i]!,
				notDrawn[i]!,
			);
		}
		for (let i = n - 1; i >= 0; i--) {
			addTeam(
				behind[i + 1]!,
				behindRate[i + 1]!,
				behind[i]!,
				behindRate[i]!,
				rates[i]!,
				notDrawn[i]!,
			);
		}

		for (let i = 0; i < n; i++) {
			const row = probs[i]!;
			const a = ahead[i]!;
			const aRate = aheadRate[i]!;
			const b = behind[i + 1]!;
			const bRate = behindRate[i + 1]!;

			// Drawn right now, after `pick` other teams
			const drawnNow = rates[i]! * notDrawn[i]! * dt;
			if (drawnNow > 0) {
				for (let pick = 0; pick < numDrawn; pick++) {
					let others = 0;
					for (let k = 0; k <= pick; k++) {
						others += a[k]! * b[pick - k]!;
					}
					row[pick]! += drawnNow * others;
				}
			}

			// Still in the drum as the last team is drawn, k of the drawn ones from ahead of it in the order
			const left = notDrawn[i]! * dt;
			for (let k = 0; k <= numDrawn; k++) {
				const pick = numDrawn + i - k;
				if (k <= i && pick < n) {
					row[pick]! +=
						left *
						(aRate[k]! * b[numDrawn - k]! + a[k]! * bRate[numDrawn - k]!);
				}
			}
		}
	}

	return onlyPossible();
};
