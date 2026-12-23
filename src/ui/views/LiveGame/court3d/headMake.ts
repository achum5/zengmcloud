import { layersFrom, SMALL_TILE, TILE } from "./faceLayers.ts";
import { loadParts } from "./faceParts.ts";
import { loadCards } from "./hairCards.ts";
import { castHead, castOf, loadLocks } from "./headCast.ts";
import {
	HEAD_SMALL,
	headField,
	headMeshes,
	type HeadDeep,
	type HeadTone,
} from "./headGeo.ts";
import { headWear } from "./headWear.ts";
import { loadSculpt, sculptDeep } from "./headSculpt.ts";
import { loadMan } from "./manHead.ts";

// A HEAD WITH DEPTH MADE from its drawings' pictures - apart from who asks
// for it and how it is sent there and back (see headWorker.ts), which can
// change with no head any different for it: see headStore.ts, WHAT MAKES
// THEM.

// (His face's drawings' pictures - RGBA, each TILE in size, or SMALL_TILE for
// one made small; none for a drawing with nothing in it.)
export type Tiles = (Uint8ClampedArray | undefined)[];

// (With what he wears on it, made to fit it: see headWear.ts.)
const wearing = (deep: HeadDeep, tone: HeadTone) => {
	const wear = tone.worn && headWear(deep, tone.worn);
	if (wear) {
		deep.wear = wear;
	}
	return deep;
};
// (Sculpted, if it is to be and can be - see headSculpt.ts; else his
// drawing blown up.)
export const makeHead = async (tiles: Tiles, tone: HeadTone) => {
	const layers = layersFrom(tiles, tone.small ? SMALL_TILE : TILE);
	if (tone.sculpt) {
		const base = await loadSculpt();
		let deep: HeadDeep | undefined;
		try {
			deep = base ? sculptDeep(base, layers, tone) : undefined;
		} catch {
			deep = undefined;
		}
		if (deep) {
			return deep;
		}
	}
	// (A drawn head's parts objects of their own - see faceParts.ts.)
	const kits =
		tone.drawn && tone.parts ? await loadParts(tone.parts) : undefined;
	// (His cut's cards, if it is groomed in them - see hairCards.ts.)
	const cards = await loadCards(tone.grow?.id);
	// (A real man's face under his drawing - see manHead.ts.)
	const man = tone.drawn ? await loadMan() : undefined;
	const field = headField(layers, tone, kits, man);
	if (!field) {
		return;
	}
	if (!tone.small) {
		return wearing(headMeshes(field, undefined, cards), tone);
	}
	const deep = headMeshes(
		field,
		HEAD_SMALL.cells,
		cards,
		HEAD_SMALL.first,
		tone.castOnly,
	);
	wearing(deep, tone);
	deep.cast = castHead(deep, await loadLocks());
	return tone.castOnly && deep.cast ? castOf(deep) : deep;
};
