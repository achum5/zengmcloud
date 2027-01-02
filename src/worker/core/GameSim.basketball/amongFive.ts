// WHAT A MAN IS AMONG THE FIVE: who runs the offense goes by how he passes beside
// the men he is out there with, and a little better than they are is a lot where
// they are all alike. Fit to the NBA (258 games, 46,000 trips): his rating over the
// five's mean says most when it is measured halfway (the square root) between points
// of the rating and how far apart the five are.

// How far apart (the standard deviation) an NBA five usually is
const USUAL = {
	blocking: 0.06,
	dribbling: 0.086,
	passing: 0.087,
	rebounding: 0.076,
	shootingThreePointer: 0.11,
	usage: 0.055,
};
const ALIKE = 0.01;

export type Rating = keyof typeof USUAL;

export const amongFive = <R extends Rating>(
	five: readonly { compositeRating: Record<R, number> }[],
	rating: R,
): number[] => {
	let mean = 0;
	for (const p of five) {
		mean += p.compositeRating[rating] / five.length;
	}
	const over = five.map((p) => p.compositeRating[rating] - mean);
	let squares = 0;
	for (const x of over) {
		squares += x * x;
	}
	const spread = Math.max(ALIKE, Math.sqrt(squares / five.length));
	const per = Math.sqrt(USUAL[rating] / spread);
	return over.map((x) => x * per);
};
