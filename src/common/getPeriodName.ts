export const getPeriodName = (numPeriods: number, short?: boolean) => {
	if (__SPORT === "baseball") {
		return short ? "Inn" : "inning";
	}

	if (numPeriods === 2) {
		return short ? "H" : "half";
	}

	if (numPeriods === 4) {
		return short ? "Q" : "quarter";
	}

	return short ? "P" : "period";
};

// The other way round, from a live game's short period ("Q2", "H1"): which
// period it is of how many in regulation. Undefined in overtime ("OT",
// "2OT") and where the name doesn't say how many ("P2").
export const periodOfShort = (
	short: string,
): { period: number; numPeriods: number } | undefined => {
	for (const numPeriods of [2, 4]) {
		const prefix = getPeriodName(numPeriods, true);
		const period = Number(short.slice(prefix.length));
		if (
			short.startsWith(prefix) &&
			Number.isInteger(period) &&
			period >= 1 &&
			period <= numPeriods
		) {
			return { period, numPeriods };
		}
	}
	return undefined;
};
