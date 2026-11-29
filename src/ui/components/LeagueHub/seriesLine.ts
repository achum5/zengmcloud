// A playoff game's place in its series, as the tag over its card writes it:
// its number, then the series ("Game 3", "CLE leads 2-0"). `won` is each
// team's wins in the series, home first - after the game for a played one,
// going in for one still to be played (whose Game 1 has only its number).
// Nothing for a one-game round, like the play-in.
export const seriesLine = ({
	won,
	abbrevs,
	toWin,
	upcoming = false,
}: {
	won: [number, number];
	abbrevs: [string, string];
	toWin: number | undefined;
	upcoming?: boolean;
}): [string, string | undefined] | undefined => {
	if (toWin === undefined || toWin <= 1) {
		return undefined;
	}
	const [h, a] = won;
	const number = `Game ${h + a + (upcoming ? 1 : 0)}`;
	if (h === a) {
		return [number, upcoming && h === 0 ? undefined : `Series tied ${h}-${a}`];
	}
	const [lead, hi, lo] = h > a ? [abbrevs[0], h, a] : [abbrevs[1], a, h];
	return [number, `${lead} ${hi >= toWin ? "wins" : "leads"} ${hi}-${lo}`];
};
