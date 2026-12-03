// The tiered lottery's ball table, shared by the worker and the Draft Lottery
// page. See worker/core/draft/tiered.ts for the rules.

export const TIERED_NUM_TO_PICK = 7;

const TIER_SIZES = [7, 7, 4, 4, 4];
const TIER_BALLS = [10, 7, 4, 2, 1];
export const TIERED_BONUS_PER_DRY_YEAR = 0.125;

// Balls for each lottery team by record (worst first). Other league sizes keep
// the same shape: tier sizes scale with the number of lottery teams.
export const getTieredChances = (numLotteryTeams: number) => {
	const total = TIER_SIZES.reduce((sum, size) => sum + size, 0);
	const exact = TIER_SIZES.map((size) => (size * numLotteryTeams) / total);
	const sizes = exact.map(Math.floor);
	let left = numLotteryTeams - sizes.reduce((sum, size) => sum + size, 0);
	const byRemainder = exact
		.map((x, i) => ({ i, remainder: x - Math.floor(x) }))
		.sort((a, b) => b.remainder - a.remainder || a.i - b.i);
	for (const { i } of byRemainder) {
		if (left <= 0) {
			break;
		}
		sizes[i]! += 1;
		left -= 1;
	}

	return sizes.flatMap((size, i) =>
		new Array<number>(size).fill(TIER_BALLS[i]!),
	);
};
