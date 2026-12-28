import type { FaceConfig } from "facesjs";
import type { PlayerFace } from "../../../util/playerFaces.ts";
import type { OnFace } from "./faceLayers.ts";
import { gearFor, kitsFor, maskOf } from "./figure.ts";
import { headbandWorn } from "./gearEra.ts";
import { bareFace } from "./offCourt.ts";

// WHAT A PLAYER PLAYS IN ON HIS FACE, on his face as his head is made from it
// (see faceLayers.ts wornOnHead): his gear's mask over a broken nose or
// goggles; or his face's own mask, or glasses - which he plays in as goggles
// on a strap - unless someone picked none for him.
// (The same one back for the same face with the same on it: made of it once.)
const dressed = new WeakMap<FaceConfig, Map<string, FaceConfig>>();
const withOn = (face: FaceConfig, id: string, worn?: OnFace): FaceConfig => {
	let was = dressed.get(face);
	if (!was) {
		was = new Map();
		dressed.set(face, was);
	}
	const key = `${id}|${worn}`;
	let out = was.get(key);
	if (!out) {
		const glasses: FaceConfig["glasses"] & { worn?: OnFace } = {
			...face.glasses,
			id,
			...(worn && { worn }),
		};
		out = { ...face, glasses };
		was.set(key, out);
	}
	return out;
};
export const faceInGear = (
	pid: number,
	face: FaceConfig,
	{
		gear,
		realGear,
		hurt,
		age,
		season,
	}: Pick<PlayerFace, "gear" | "realGear" | "hurt" | "age"> & {
		season?: number;
	},
): FaceConfig => {
	const { mask, goggles } = gearFor(pid, kitsFor(undefined, undefined)[1], {
		picks: gear,
		real: realGear,
		hurt,
		age,
		season,
	});
	const none = (of: "mask" | "goggles") =>
		(gear?.whole ? gear[of] : (gear?.[of] ?? realGear?.[of])) === false;
	const own = face.glasses?.id ?? "none";
	if (mask) {
		return withOn(face, "facemask", mask);
	}
	if (own === "facemask" && !none("mask") && !goggles) {
		return withOn(face, own, maskOf(pid, season));
	}
	const glasses = own !== "none" && own !== "facemask";
	if (goggles || (glasses && !none("goggles"))) {
		return withOn(face, glasses ? own : "glasses1-primary", "goggles");
	}
	return own === "none" ? face : withOn(face, "none");
};

// A PLAYER'S FACE AS A GAME DRAWS HIM, from his face as the league has it:
// what he plays in on it (see faceInGear) - and a made-up player's headband
// off in a season hardly anybody wore one (see gearEra.ts headbandWorn). The
// one way the court has his face and the heads made ahead for it (see
// headsAhead.ts) have it - so that his head made ahead is the head the court
// asks for.
// (The same one back for the same one in, each time.)
const made = new WeakMap<PlayerFace, Map<string, PlayerFace>>();
export const courtFace = (
	pid: number,
	player: PlayerFace,
	season: number | undefined,
): PlayerFace => {
	const { face, madeUp } = player;
	if (!face) {
		return player;
	}
	let was = made.get(player);
	if (!was) {
		was = new Map();
		made.set(player, was);
	}
	const key = `${pid}|${season ?? ""}`;
	let out = was.get(key);
	if (!out) {
		const bare = madeUp && !headbandWorn(pid, season) ? bareFace(face) : face;
		const on = faceInGear(pid, bare, { ...player, season });
		out = on === face ? player : { ...player, face: on };
		was.set(key, out);
	}
	return out;
};
