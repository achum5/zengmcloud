import type { CrewMember } from "./crewWho.ts";
import type { Kit, Outfit, StreetFit } from "./dress.ts";

// THE SAME CLOTHES MADE AS CLOTH: what somebody is put in by its colors and
// its cut alone (its sleeves, its trousers, a zip, a shirt and tie - see
// figure.ts Outfit) was painted on his skin, every bend of his back in it
// and its hem cut round his neck and his hips in steps. Each of those cuts
// is one that has been made in Blender and hung on him (the staff's suit
// and quarter-zip, see meshBody.ts STAFF_WEAR; a player's street clothes,
// see streetWear.ts) - this says which. The fewest that will do: each
// different pair of a street top and a bottom is points of its own on the
// card (see gpu/men.ts streetReady), the staff's there already. (A dressed-up
// scene's people - draft night's, a press conference's - by crew.ts inCloth.)

// (The team's: its logo or its name printed on it, as on his warm-up.)
const streetFor = (outfit: Outfit, kit: Kit, team: boolean): StreetFit => {
	const printed = team ? ({ topStyle: "printed" } as const) : {};
	// (All one color, his top and his trousers: sweats.)
	const sweats = kit.jersey === kit.shorts;
	if (!outfit.trousers) {
		return outfit.sleeves === "long"
			? { top: "crew", bottom: "shorts", ...printed }
			: { top: "tee", bottom: "shorts", ...printed };
	}
	if (outfit.sleeves === "long" && sweats) {
		return team
			? { top: "crew", bottom: "joggers", ...printed }
			: { top: "hoodie", bottom: "joggers" };
	}
	return {
		...(outfit.sleeves === "long"
			? { top: "crew", topStyle: "longSleeve" }
			: { top: "tee" }),
		bottom: "jeans",
		bottomStyle: "chinos",
		...printed,
	};
};

export const inTeamCloth = <
	T extends { kit: Kit; outfit?: Outfit; wordmark?: string; crest?: unknown },
>(
	worn: T,
): T => {
	const { outfit, kit } = worn;
	if (
		!outfit ||
		outfit.bare ||
		outfit.cloth ||
		outfit.street ||
		outfit.over ||
		outfit.stripes ||
		outfit.sides
	) {
		return worn;
	}
	// A shirt in the neck of it: a suit, or a sport coat and trousers.
	if (outfit.shirt) {
		return { ...worn, outfit: { ...outfit, cloth: "suit" } };
	}
	if (outfit.sleeves === "long" && !outfit.plain) {
		return { ...worn, outfit: { ...outfit, cloth: "quarterZip" } };
	}
	const { sleeveColor: _, ...rest } = outfit;
	return {
		...worn,
		outfit: {
			...rest,
			street: streetFor(outfit, kit, !!(worn.crest || worn.wordmark)),
		},
	};
};
export const castInTeamCloth = (cast: CrewMember[]): CrewMember[] =>
	cast.map((m) => {
		const dress = inTeamCloth(m.dress);
		return dress === m.dress ? m : { ...m, dress };
	});
