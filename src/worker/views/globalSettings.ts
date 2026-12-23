import { idb } from "../db/index.ts";
import { getGlobalSettings } from "../util/getGlobalSettings.ts";
import { defineView } from "../util/defineView.ts";

export default defineView({
	id: "globalSettings",
	load: async ({ updateEvents }) => {
		if (updateEvents.has("firstRun") || updateEvents.has("options")) {
			const options = await getGlobalSettings();

			const attributesStore = (await idb.meta.transaction("attributes")).store;

			// Don't assume these have the correct type, because even if they are invalid, we still should let the user edit
			const realPlayerPhotos: unknown =
				await attributesStore.get("realPlayerPhotos");
			const realTeamInfo: unknown = await attributesStore.get("realTeamInfo");
			const realSchoolInfo: unknown =
				await attributesStore.get("realSchoolInfo");
			const cardTemplates: unknown = await attributesStore.get("cardTemplates");
			// (The national networks, trophy and shoes it listed, back beside
			// its teams.)
			const realNational: unknown = await attributesStore.get("realNational");
			const realTrophy: unknown = await attributesStore.get("realTrophy");
			const realTrophyShapes: unknown =
				await attributesStore.get("realTrophyShapes");
			const realAllStar: unknown = await attributesStore.get("realAllStar");
			const realLeagueLogos: unknown =
				await attributesStore.get("realLeagueLogos");
			const realLeagueNames: unknown =
				await attributesStore.get("realLeagueNames");
			const realShoes: unknown = await attributesStore.get("realShoes");
			const realGear: unknown = await attributesStore.get("realGear");
			const realBall: unknown = await attributesStore.get("realBall");

			return {
				realPlayerPhotos:
					realPlayerPhotos === undefined
						? ""
						: JSON.stringify(realPlayerPhotos, null, 2),
				// (The college schools too, as "college" at the end.)
				realTeamInfo:
					realTeamInfo === undefined &&
					realSchoolInfo === undefined &&
					realLeagueLogos === undefined &&
					realLeagueNames === undefined
						? ""
						: JSON.stringify(
								{
									...(realLeagueLogos === undefined
										? {}
										: { leagueLogos: realLeagueLogos }),
									...(realLeagueNames === undefined
										? {}
										: { leagueNames: realLeagueNames }),
									...(realTrophy === undefined ? {} : { trophy: realTrophy }),
									...(realTrophyShapes === undefined
										? {}
										: { trophyShapes: realTrophyShapes }),
									...(realAllStar === undefined
										? {}
										: { allStar: realAllStar }),
									...((realTeamInfo ?? {}) as object),
									...(realNational === undefined
										? {}
										: { national: realNational }),
									...(realShoes === undefined ? {} : { shoes: realShoes }),
									...(realGear === undefined ? {} : { gear: realGear }),
									...(realBall === undefined ? {} : { ball: realBall }),
									...(realSchoolInfo === undefined
										? {}
										: { college: realSchoolInfo }),
								},
								null,
								2,
							),
				cardTemplates:
					cardTemplates === undefined
						? ""
						: JSON.stringify(cardTemplates, null, 2),
				tradingCards: options.tradingCards !== false,
				units: options.units,
				fullNames: !!options.fullNames,
				phaseChangeRedirects: options.phaseChangeRedirects,
				ownGameSimCutoffSeconds: options.ownGameSimCutoffSeconds,
				recapMaxPlayers: options.recapMaxPlayers,
			};
		}
	},
});
