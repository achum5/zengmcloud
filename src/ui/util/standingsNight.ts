import { formatGameDate } from "../../common/calendarDates.ts";

// The Standings page's slider: which of a season's nights it is on.

type Night = { day: number; date?: string };

// The night picked, in the season it was picked in. It stays picked in another
// season - the same date there, or the same day in a league without dates -
// so that two years can be compared.
export type PickedNight = Night & { season: number };

export const nightIndex = (
	nights: readonly Night[],
	season: number,
	picked: PickedNight | undefined,
) => {
	const last = nights.length - 1;
	if (!picked) {
		return last;
	}
	if (picked.date !== undefined && nights[0]?.date !== undefined) {
		const year = Number(picked.date.slice(0, 4)) + season - picked.season;
		const date = `${year}${picked.date.slice(4)}`;
		return Math.max(
			0,
			nights.findLastIndex((night) => night.date! <= date),
		);
	}
	return Math.max(
		0,
		nights.findLastIndex((night) => night.day <= picked.day),
	);
};

export const nightLabel = (night: Night) =>
	night.date === undefined
		? `Day ${night.day}`
		: formatGameDate(night.date, "withYear");
