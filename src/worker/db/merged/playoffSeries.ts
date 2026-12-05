import {
	COLLEGE_PLAYOFF_SERIES_OFFSET,
	collegePlayoffKeyRange,
	isCollegePlayoffRow,
	type CollegePlayoffSeries,
} from "../../../common/collegePlayoffSeries.ts";
import type { PlayoffSeries } from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { idb } from "../index.ts";
import { MergedStore, type Exclusive, type Query } from "./engine.ts";

// The pros' seasons, unless a selector asks for the college level's
// tournaments (common/collegePlayoffSeries.ts), which are rows of this store
// too, keyed apart: collegeSeason, a season's; allCollege, every season's.
type PlayoffSeriesSelector = Exclusive<
	{ collegeSeason: number } | { allCollege: true }
>;

class PlayoffSeriesStore extends MergedStore<
	"playoffSeries",
	PlayoffSeriesSelector
> {
	protected override toQuery(
		selector: PlayoffSeriesSelector | undefined,
	): Query<PlayoffSeries> | undefined {
		if (selector === undefined) {
			return {
				fromDb: () =>
					idb.league
						.transaction("playoffSeries")
						.store.getAll(
							IDBKeyRange.upperBound(COLLEGE_PLAYOFF_SERIES_OFFSET, true),
						),
				matches: (row) => !isCollegePlayoffRow(row),
			};
		}

		if (selector.allCollege) {
			return {
				fromDb: () =>
					idb.league
						.transaction("playoffSeries")
						.store.getAll(
							IDBKeyRange.lowerBound(COLLEGE_PLAYOFF_SERIES_OFFSET),
						),
				matches: (row) => isCollegePlayoffRow(row),
			};
		}

		const [lo, hi] = collegePlayoffKeyRange(selector.collegeSeason);
		return {
			fromDb: () =>
				idb.league
					.transaction("playoffSeries")
					.store.getAll(IDBKeyRange.bound(lo, hi)),
			matches: (row) => row.season >= lo && row.season <= hi,
		};
	}

	override async get(key: number) {
		if (key === g.get("season")) {
			return super.get(key);
		}
		const row = await super.get(key);
		return row === undefined || isCollegePlayoffRow(row) ? undefined : row;
	}

	// A season's college tournaments, or every season's.
	async getCollege(season: number) {
		return (await this.getAll({
			collegeSeason: season,
		})) as CollegePlayoffSeries[];
	}

	async getAllCollege() {
		return (await this.getAll({
			allCollege: true,
		})) as CollegePlayoffSeries[];
	}
}

export default new PlayoffSeriesStore("playoffSeries", {
	currentSeasonInCache: true,
	small: true,
});
