import { photoOf } from "../../../common/playerPhoto.ts";
import { draft, player } from "../index.ts";
import type {
	PlayerWithoutKey,
	RealPlayerPhotos,
} from "../../../common/types.ts";
import { g } from "../../util/index.ts";
import { isSchoolTid } from "../../../common/college.ts";
import {
	putRealPlayerPhoto,
	realPlayerPhotoFor,
	type PhotoPlayer,
} from "./realPlayerPhoto.ts";
import { putRealHand } from "./realHand.ts";
import type { PreProcessParams } from "./createStream.ts";

export const applyRealPlayerPhotos = (
	realPlayerPhotos: RealPlayerPhotos | undefined,
	p: PhotoPlayer,
) => {
	if (realPlayerPhotos) {
		// Do this before augment so it doesn't need to create a face
		// p.imgURL check means creating a league with specified images does not get overwritten
		if (p.srID && !photoOf(p.imgURL)) {
			const realPlayerPhoto = realPlayerPhotoFor(realPlayerPhotos, p);
			if (realPlayerPhoto !== undefined) {
				putRealPlayerPhoto(realPlayerPhoto, p);
			}
		}
	}
};

const processPlayerNewLeague = async ({
	p,
	activeTids,
	hasRookieContracts,
	noStartingInjuries,
	realPlayerPhotos,
	scoutingLevel,
	version,
}: {
	p: any;
} & Pick<
	PreProcessParams,
	| "activeTids"
	| "hasRookieContracts"
	| "noStartingInjuries"
	| "realPlayerPhotos"
	| "scoutingLevel"
	| "version"
>) => {
	applyRealPlayerPhotos(realPlayerPhotos, p);
	putRealHand(p);

	const p2: PlayerWithoutKey = await player.augmentPartialPlayer(
		{ ...p },
		scoutingLevel,
		version,
	);

	// No current contract or contract demand in the file, so augmentPartialPlayer gave him a placeholder contract demand (see repairContracts), which needs to be normalized. Then for players on a team, that will become their contract. Past contracts don't matter, like for a real player with no contract data for this season.
	const noContractInfo =
		!p.contract && !p.contractDemand && p2.contractDemand !== undefined;
	if (noContractInfo && p2.contractDemand) {
		p2.contractDemand.temp = true;
	}

	// Impute rookie contract status if there is no contract for this player, or if the entire league file has no rookie contracts. Don't check draftPickAutoContract here because we want all rookie contracts to be labeled as such, not just rookie scale contracts.
	// (A school's players are a school's: school tids, college.ts.)
	const pro = p2.tid >= 0 && !isSchoolTid(p2.tid);

	if (pro && (noContractInfo || !hasRookieContracts)) {
		const rookieContractLength = draft.getRookieContractLength(p2.draft.round);
		const rookieContractExp = p2.draft.year + rookieContractLength;

		if (rookieContractExp >= g.get("season")) {
			(p2 as any).rookieContract = true;
		}
	}

	if (pro && !activeTids.includes(p2.tid)) {
		// His team was removed from the league
		player.addToFreeAgents(p2, {}, undefined);
	}

	if (noStartingInjuries && p.injury) {
		p2.injury = {
			type: "Healthy",
			gamesRemaining: 0,
		};
	}

	return p2;
};

export default processPlayerNewLeague;
