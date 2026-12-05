// Cells of a two-sided playoff bracket of `numRounds` rounds for an HTML
// table with rowspans (the Playoffs page): each round's games split between
// the two sides, the final in the middle. Good lord, this is confusing, due
// to having to assemble it for an HTML table with rowspans.
export const playoffBracketCells = (numRounds: number) => {
	const matchups: {
		rowspan: number;
		matchup: [number, number];
	}[][] = [];

	for (let i = 0; i < 2 ** (numRounds - 2); i++) {
		matchups[i] = [];
	}

	for (let i = 0; i < numRounds; i++) {
		let numGamesInSide = 2 ** (numRounds - i - 2);

		if (numGamesInSide < 1) {
			numGamesInSide = 1;
		}

		const rowspan = 2 ** i;

		for (let j = 0; j < numGamesInSide; j++) {
			matchups[j * rowspan]!.splice(i, 0, {
				rowspan,
				matchup: [i, j],
			});

			if (numRounds !== i + 1) {
				matchups[j * rowspan]!.splice(i, 0, {
					rowspan,
					matchup: [i, numGamesInSide + j],
				});
			}
		}
	}

	return matchups;
};
