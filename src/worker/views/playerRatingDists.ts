import { RATINGS } from "../../common/constants.ts";
import { idb } from "../db/index.ts";
import { getActiveSeasonSelector } from "../db/merged/players.ts";
import { g } from "../util/index.ts";
import { defineView } from "../util/defineView.ts";
import { bySport } from "../../common/sportFunctions.ts";
import { validateSeason } from "../util/processInputs.ts";
import { player } from "../core/index.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { collegeRatingDists } from "./collegeDists.ts";

const processInputs = (params: RouteParams<"playerRatingDists">) => ({
	season: validateSeason(params.season),
	// The college level's players (collegeDists.ts).
	college: params.type === "college" && !!g.get("collegeLevel"),
});

export default defineView({
	id: "playerRatingDists",
	processInputs,
	load: async ({ inputs, updateEvents, prevInputs }) => {
		if (
			updateEvents.has("firstRun") ||
			(inputs.season === g.get("season") &&
				(updateEvents.has("gameSim") || updateEvents.has("playerMovement"))) ||
			inputs.season !== prevInputs?.season ||
			inputs.college !== prevInputs?.college
		) {
			if (inputs.college) {
				return collegeRatingDists(inputs.season);
			}
			const playersRaw = await idb.merged.players.getAll(
				getActiveSeasonSelector(inputs.season),
			);

			const extraRatings = bySport({
				baseball: ["ovrs", "pots"],
				basketball: [],
				football: ["ovrs", "pots"],
				hockey: ["ovrs", "pots"],
			} as const);

			const players = await player.formatAll(playersRaw, {
				ratings: ["ovr", "pot", ...extraRatings, ...RATINGS],
				season: inputs.season,
				fuzz: true,
			});

			// Only numeric values can be plotted. Insertion order determines the display order in the UI
			const ratingsAll: Record<string, number[]> = {};
			const addValue = (rating: string, value: unknown) => {
				if (typeof value !== "number") {
					return;
				}
				ratingsAll[rating] ??= [];
				ratingsAll[rating].push(value);
			};

			for (const p of players) {
				for (const [rating, value] of Object.entries(p.ratings)) {
					if (rating === "ovrs" || rating === "pots") {
						// Split into one rating per position, like ovrQB
						if (typeof value === "object") {
							for (const [pos, posValue] of Object.entries(value)) {
								addValue(`${rating.slice(0, -1)}${pos}`, posValue);
							}
						}
						continue;
					}

					addValue(rating, value);
				}
			}

			return {
				college: false as const,
				season: inputs.season,
				ratingsAll,
			};
		}
	},
});
