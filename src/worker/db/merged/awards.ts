import { relabelAwardsFromSettings } from "../../../common/awards.ts";
import {
	collegeAwardsKey,
	collegeAwardsOfRow,
	isCollegeAwardsRow,
} from "../../../common/college.ts";
import type { Awards } from "../../../common/types.ts";
import { collegeAwardBrandName } from "../../../common/collegeBrands.ts";
import { g } from "../../util/index.ts";
import { normalizeAwardsRow } from "../normalizeAwardsRow.ts";
import { MergedStore, type GetAllOptions } from "./engine.ts";

// A season keeps the label its awards were given at the time; the settings say
// what they are called now. See relabelAwardsFromSettings.
const relabel = (row: Awards): Awards => {
	const awards = relabelAwardsFromSettings(row?.awards, g.get("awards"));
	return awards === undefined || awards === row?.awards
		? row
		: { ...row, awards };
};

// A row from before the custom-awards upgrade can still be sitting in the
// store; anything reading award history walks `awards.awards` and would die on
// it. See normalizeAwardsRow. Neither step mutates the stored row.
const normalize = (row: Awards) => relabel(normalizeAwardsRow(row));

// A college season's national awards go by the names a School Info file
// gives them now (common/collegeBrands.ts), whatever they were called then.
const relabelCollege = (row: Awards): Awards => {
	const brands = g.get("collegeBrands");
	if (!brands) {
		return row;
	}
	return {
		...row,
		awards: row.awards.map((award) => {
			const name = collegeAwardBrandName(brands, award);
			return name === award.name ? award : { ...award, name };
		}),
	};
};

// The college level's seasons are rows of this store too, keyed apart
// (common/college.ts collegeAwardsKey): get, getAll and forEach are the pro
// seasons only, getCollege and getAllCollege the college ones, with their
// real season. College award names are their own, never the pro settings'.
class AwardsStore extends MergedStore<"awards"> {
	override async get(key: number) {
		const row = await super.get(key);
		return row === undefined || isCollegeAwardsRow(row)
			? undefined
			: normalize(row);
	}

	async getCollege(season: number) {
		const row = await super.get(collegeAwardsKey(season));
		return row === undefined
			? undefined
			: relabelCollege(collegeAwardsOfRow(normalizeAwardsRow(row)));
	}

	// In season order.
	async getAllCollege() {
		const output: Awards[] = [];
		await super.forEach(undefined, (row) => {
			if (isCollegeAwardsRow(row)) {
				output.push(
					relabelCollege(collegeAwardsOfRow(normalizeAwardsRow(row))),
				);
			}
		});
		return output.sort((a, b) => a.season - b.season);
	}

	override async getAll<Output = Awards>(
		selector?: undefined,
		options: GetAllOptions<Awards, Output> = {},
	) {
		const { filter, map } = options;

		const output: Output[] = [];
		await this.forEach(selector, (row) => {
			if (filter && !filter(row)) {
				return;
			}

			// With no map function, Output is Awards
			output.push(map ? map(row) : (row as unknown as Output));
		});

		return output;
	}

	override async forEach(selector: undefined, callback: (row: Awards) => void) {
		await super.forEach(selector, (row) => {
			if (!isCollegeAwardsRow(row)) {
				callback(normalize(row));
			}
		});
	}
}

export default new AwardsStore("awards", { small: true });
