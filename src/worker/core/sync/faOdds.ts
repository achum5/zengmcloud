// Sum the mood components the same way moodInfo does - this is the number the
// UI shows as the player's mood toward a team.
export const moodSum = (components: Record<string, any>): number => {
	let sum = 0;
	for (const [key, value] of Object.entries(components)) {
		if (key === "custom") {
			for (const row of value ?? []) {
				sum += row.amount;
			}
		} else if (typeof value === "number") {
			sum += value;
		}
	}
	return sum;
};

// Split 1 to `of` into contiguous bands proportional to the weights. Every
// team gets at least a 1-wide band; the last band always ends at `of`.
export const oddsBands = (
	weights: number[],
	of = 100,
): { pct: number; lo: number; hi: number }[] => {
	const total = weights.reduce((s, w) => s + w, 0);
	const out: { pct: number; lo: number; hi: number }[] = [];
	let prevHi = 0;
	let cum = 0;
	for (const [i, w] of weights.entries()) {
		cum += w;
		let hi = i === weights.length - 1 ? of : Math.round((cum / total) * of);
		hi = Math.min(of - (weights.length - 1 - i), Math.max(hi, prevHi + 1));
		out.push({
			pct: Math.round((w / total) * 1000) / 10,
			lo: prevHi + 1,
			hi,
		});
		prevHi = hi;
	}
	return out;
};
