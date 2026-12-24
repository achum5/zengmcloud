import { toUI } from "../../util/index.ts";
import type {
	GameAttributesLeagueWithHistory,
	GameAttributesLeague,
	LocalStateUI,
} from "../../../common/types.ts";
import { unwrapGameAttribute } from "../../../common/unwrapGameAttribute.ts";
import { gameAttributesSyncedToUi } from "../../../common/gameAttributesSyncedToUi.ts";
import { getLiveGate } from "../../util/liveGameGate.ts";
import {
	isCoCommissionerHere,
	onlyWatches,
	partHere,
} from "../sync/partHere.ts";

const gameAttributesToUI = async (
	gameAttributes: GameAttributesLeagueWithHistory,
) => {
	const update: Partial<GameAttributesLeague> = {};
	let updated = false;
	for (const key of gameAttributesSyncedToUi) {
		if (Object.hasOwn(gameAttributes, key)) {
			(update as any)[key] = unwrapGameAttribute(gameAttributes, key);
			updated = true;
		}
	}

	// (What an online league lets this device's person do: partHere.ts.)
	if (Object.hasOwn(update, "spectator") && onlyWatches()) {
		update.spectator = true;
	}
	if (Object.hasOwn(update, "godMode") && partHere() !== undefined) {
		update.godMode &&= isCoCommissionerHere();
	}

	// The phase the screen has while a game whose tip-off moved it on is still
	// being played live (util/liveGameGate.ts): every page and menu the UI
	// builds from it would otherwise give the final away.
	if (Object.hasOwn(update, "phase")) {
		const shown = (await getLiveGate()).phase;
		if (shown !== undefined) {
			update.phase = shown;
		}
	}

	let flagOverrides: LocalStateUI["flagOverrides"] | undefined;
	// Check the key rather than the value, so removing playerBioInfo also clears flagOverrides
	if (Object.hasOwn(gameAttributes, "playerBioInfo")) {
		flagOverrides = {};
		updated = true;
		const countries = gameAttributes.playerBioInfo?.countries;
		if (countries) {
			for (const [country, { flag }] of Object.entries(countries)) {
				if (flag !== undefined) {
					flagOverrides[country] = flag;
				}
			}
		}
	}

	if (updated) {
		await toUI("setGameAttributes", [update, flagOverrides]);
	}
};

export default gameAttributesToUI;
