import { idb } from "../db/index.ts";
import { defineView } from "../util/defineView.ts";
import { env } from "../util/env.ts";
import {
	getSettingsFromGameAttributes,
	type NewLeagueSettings,
} from "./settings.ts";
import { unwrapGameAttribute } from "../../common/unwrapGameAttribute.ts";
import { newLeagueGodModeLimits } from "../util/newLeagueGodModeLimits.ts";
import { getNewLeagueLid } from "../util/getNewLeagueLid.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import type { RouteParams } from "../../ui/router/types.ts";
import { getMetaAttribute } from "../db/metaAttributes.ts";
import { newLeagueSchools } from "../core/collegeLevel/newLeague.ts";

const processInputs = (params: RouteParams<"newLeague">) => {
	let type: "custom" | "random" | "real" | "legends" | "crossEra" | "college" =
		"custom";
	let lid;
	if (params.x === "random") {
		type = "random";
	} else if (params.x === "real") {
		type = "real";
	} else if (params.x === "legends") {
		type = "legends";
	} else if (params.x === "cross_era") {
		type = "crossEra";
	} else if (params.x === "college") {
		type = "college";
	} else if (params.x !== undefined) {
		lid = Number.parseInt(params.x);
		if (Number.isNaN(lid)) {
			lid = undefined;
		}
		type = "custom";
	}

	return {
		lid,
		type,
	};
};

const getDefaultRealStats = () => {
	return env.mobile ? "none" : "allActiveHOF";
};

export const getDefaultSettings = (): NewLeagueSettings => {
	return {
		...getSettingsFromGameAttributes((key) =>
			unwrapGameAttribute(defaultGameAttributes, key),
		),
		realStats: getDefaultRealStats(),
		// Real Calendar starts on for every new league (Alex, 12-06). The game
		// attribute's own default stays off, so leagues made before (and files
		// without the setting saved) don't switch on by themselves when loaded.
		nbaCalendar: __SPORT === "basketball",
		// A new real players league with college lets its draft classes run
		// free, as Turn On College does (Alex, 2026-12-08): real prospects
		// declare like anyone else. Switched off here, real classes are kept.
		collegeReplaceRealClasses: __SPORT === "basketball",
		// Daily progs start on for every new league (Alex, 12-18); off in the
		// game attribute's own default, so older leagues keep theirs.
		dailyProgs: __SPORT === "basketball",
	};
};

// Test leagues keep Real Calendar off, as they were made before it started on;
// a test that wants it turns it on itself.
export const testDefaultSettings = (): NewLeagueSettings => ({
	...getDefaultSettings(),
	nbaCalendar: false,
	collegeReplaceRealClasses: false,
	dailyProgs: false,
});

export const getRealTeamInfo = async () => {
	const realTeamInfo = await getMetaAttribute("realTeamInfo");

	return realTeamInfo;
};

export default defineView({
	id: "newLeague",
	processInputs,
	load: async ({ inputs: { lid, type } }) => {
		const godModeLimits = newLeagueGodModeLimits();

		const overrides = await getMetaAttribute("defaultSettingsOverrides");

		const defaultSettings = {
			...getDefaultSettings(),
			...overrides,
		};

		if (lid !== undefined) {
			// Importing!
			const l = await idb.meta.get("leagues", lid);

			if (l) {
				return {
					lid,
					difficulty: l.difficulty,
					name: l.name,
					type,
					godModeLimits,
					defaultSettings,
				};
			}
		}

		// Find most recent league and add one to the LID
		const newLid = await getNewLeagueLid();

		return {
			lid: undefined,
			difficulty: defaultSettings.difficulty,
			name: `League ${newLid}`,
			realTeamInfo: await getRealTeamInfo(),
			// The schools to pick from: the college page's, and the College
			// switch's on the others.
			schools:
				type === "college" || __SPORT === "basketball"
					? await newLeagueSchools()
					: undefined,
			type,
			godModeLimits,
			defaultSettings,
		};
	},
});
