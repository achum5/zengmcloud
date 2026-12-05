import type { FaceConfig } from "facesjs";
import type {
	PlayerWithoutKey,
	RealPlayerPhotos,
} from "../../../common/types.ts";
import helpers from "../../util/helpers.ts";

// Global Settings' Player Photos (each an imgURL or a facesjs face), as a new
// real players league puts them on (processPlayerNewLeague) and League
// Settings' Apply Player Photos (realPlayerPhotosNow).

export type PhotoPlayer = Pick<PlayerWithoutKey, "imgURL" | "srID"> & {
	draft: {
		year: number;
	};
	face?: FaceConfig;
} & (
		| {
				name?: string;
				firstName: string;
				lastName: string;
		  }
		| {
				name: string;
				firstName?: string;
				lastName?: string;
		  }
	);

// The photo or face Player Photos lists for a player, if any.
export const realPlayerPhotoFor = (
	realPlayerPhotos: RealPlayerPhotos,
	p: PhotoPlayer,
) => {
	if (!p.srID) {
		return;
	}
	let realPlayerPhoto = realPlayerPhotos[p.srID];
	if (realPlayerPhoto === undefined) {
		const name = (p.name ?? `${p.firstName} ${p.lastName}`)
			.replaceAll(" ", "_")
			.toLowerCase();

		// Keep in sync with bbgm-rosters
		realPlayerPhoto =
			realPlayerPhotos[`dp_${p.draft.year}_${name}`] ??
			realPlayerPhotos[`dp_${name}`];
	}
	return realPlayerPhoto;
};

// Puts a listed photo or face on the player, in place.
export const putRealPlayerPhoto = (
	realPlayerPhoto: RealPlayerPhotos[string],
	p: PhotoPlayer,
) => {
	if (typeof realPlayerPhoto === "string") {
		p.imgURL = realPlayerPhoto;
	} else {
		// Empty imgURL so the face is displayed rather than the blank face image
		p.imgURL = "";
		p.face = helpers.deepCopy(realPlayerPhoto);
	}
};
