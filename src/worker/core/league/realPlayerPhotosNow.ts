import fastDeepEqual from "fast-deep-equal";
import { PLAYER } from "../../../common/constants.ts";
import { realPlayerPhotosSchema } from "../../../common/types.ts";
import { idb } from "../../db/index.ts";
import { getMetaAttribute } from "../../db/metaAttributes.ts";
import { toUI } from "../../util/toUI.ts";
import { putRealPlayerPhoto, realPlayerPhotoFor } from "./realPlayerPhoto.ts";

// GLOBAL SETTINGS' PLAYER PHOTOS PUT ON THIS LEAGUE, NOW (League Settings'
// button - see RealPlayerPhotosApply): every player it lists, active, retired
// or still to be drafted, gets its photo or face, over whatever he had. A
// league otherwise keeps the photos it was made with. Saved replays keep
// theirs.

const getRealPlayerPhotos = async () => {
	const raw = await getMetaAttribute("realPlayerPhotos");
	if (raw === undefined) {
		return;
	}
	const result = realPlayerPhotosSchema.safeParse(raw);
	return result.success ? result.data : undefined;
};

// How many entries the file has (the button shows when there are any).
export const realPlayerPhotosListed = async (): Promise<number> => {
	const photos = await getRealPlayerPhotos();
	return photos ? Object.keys(photos).length : 0;
};

// How many players changed.
export const applyRealPlayerPhotosNow = async (): Promise<number> => {
	const photos = await getRealPlayerPhotos();
	if (!photos) {
		return 0;
	}

	const players = [
		...(await idb.merged.players.getAll({ activeAndRetired: true })),
		...(await idb.cache.players.indexGetAll("playersByTid", PLAYER.UNDRAFTED)),
	];

	let changed = 0;
	for (const p of players) {
		const photo = realPlayerPhotoFor(photos, p);
		if (photo === undefined) {
			continue;
		}
		const was = { imgURL: p.imgURL, face: p.face };
		putRealPlayerPhoto(photo, p);
		if (!fastDeepEqual(was, { imgURL: p.imgURL, face: p.face })) {
			await idb.cache.players.put(p);
			changed += 1;
		}
	}

	if (changed > 0) {
		await toUI("realtimeUpdate", [["playerMovement"]]);
	}

	return changed;
};
