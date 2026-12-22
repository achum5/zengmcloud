import { expect, test, vi } from "vitest";
import { simRealGame } from "../core/GameSim.basketball/realGameForTests.ts";
import { g } from "../util/index.ts";
import { idb } from "../db/index.ts";
import { EXHIBITION_GAME_SETTINGS } from "../../common/constants.ts";
import { defaultGameAttributes } from "../../common/defaultGameAttributes.ts";
import type { ExhibitionGameAttributes } from "../../ui/views/Exhibition/index.tsx";
import { simExhibitionGame } from "./exhibitionGame.ts";

test("an exhibition game is played outside any league", async () => {
	await simRealGame(1);
	const teams = [];
	for (const tid of [0, 1]) {
		teams.push({
			tid,
			season: 2020 + tid,
			abbrev: "AAA",
			region: "Region",
			name: "Name",
			imgURL: "",
			colors: ["#000000", "#ffffff", "#000000"],
			ovr: 50,
			players: structuredClone(
				await idb.cache.players.indexGetAll("playersByTid", tid),
			),
			seasonInfo: { won: 41, lost: 41 },
		});
	}

	// No league: no settings, nothing in the cache
	for (const key of Object.keys(g)) {
		if (typeof (g as any)[key] !== "function") {
			delete (g as any)[key];
		}
	}
	const { cache } = idb;
	(idb as any).cache = undefined;
	const error = vi.spyOn(console, "error");

	try {
		await simExhibitionGame(
			{
				neutralSite: false,
				healInjuries: false,
				gameAttributes: Object.fromEntries(
					EXHIBITION_GAME_SETTINGS.map((key) => [
						key,
						defaultGameAttributes[key],
					]),
				) as ExhibitionGameAttributes,
				phase: 1 as any,
				teams: teams as any,
			},
			undefined as any,
		);
	} finally {
		idb.cache = cache;
	}

	expect(error).not.toHaveBeenCalled();
	expect(g.get("season")).toBe(2021);
});
