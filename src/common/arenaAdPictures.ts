import type { ArenaAdSpot, CourtStyle } from "./types.ts";

// THE PLACES A SPONSOR CAN HAVE in a building (see ArenaAdSpot), and how
// many sponsors a building can: a real one has a couple of dozen.
export const ARENA_AD_SPOTS: ArenaAdSpot[] = [
	"table",
	"basket",
	"ribbon",
	"plate",
	"arm",
	"pad",
	"boardTop",
	"boardFoot",
];
export const ARENA_ADS_MOST = 40;

// A list of ads checked field by field (as a file has them): what is wrong
// with it, if anything.
export const arenaAdsProblem = (value: unknown): string | undefined => {
	if (!Array.isArray(value) || value.length > ARENA_ADS_MOST) {
		return `"arenaAds" should be a list of up to ${ARENA_ADS_MOST} ads.`;
	}
	for (const ad of value) {
		if (typeof ad !== "object" || ad === null || Array.isArray(ad)) {
			return `Each of "arenaAds" should be an object.`;
		}
		for (const [k, v] of Object.entries(ad)) {
			if (k === "on") {
				if (
					!Array.isArray(v) ||
					v.length === 0 ||
					v.some((spot) => !ARENA_AD_SPOTS.includes(spot))
				) {
					return `"arenaAds.on" should be a list of ${ARENA_AD_SPOTS.join(", ")}.`;
				}
			} else if (!["text", "sub", "bg", "fg", "imageURL"].includes(k)) {
				return `Unknown field "${k}" in "arenaAds".`;
			} else if (typeof v !== "string") {
				return `"arenaAds.${k}" should be text.`;
			}
		}
	}
	return undefined;
};

// A court's arena ads' pictures (see CourtStyle.arenaAds) - or a football
// stadium's (StadiumLook.arenaAds): the ones uploaded to the league, by id -
// and the ads with each of those filled in from `pictures` (one not there
// left without its picture).
const PIC = "pic:";

export const arenaAdPictureIds = (
	court: Pick<CourtStyle, "arenaAds"> | undefined,
): string[] =>
	(court?.arenaAds ?? [])
		.map((a) => a.imageURL)
		.filter((u): u is string => typeof u === "string" && u.startsWith(PIC))
		.map((u) => u.slice(PIC.length));

export const withArenaAdPictures = (
	ads: NonNullable<CourtStyle["arenaAds"]>,
	pictures: Record<string, string>,
): NonNullable<CourtStyle["arenaAds"]> =>
	ads.map((a) => {
		if (!a.imageURL?.startsWith(PIC)) {
			return a;
		}
		const url = pictures[a.imageURL.slice(PIC.length)];
		const { imageURL: _, ...rest } = a;
		return url === undefined ? rest : { ...rest, imageURL: url };
	});
