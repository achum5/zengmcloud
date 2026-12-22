import { loadCards } from "./hairCards.ts";
import { layersFrom } from "./faceLayers.ts";
import { loadParts } from "./faceParts.ts";
import {
	headField,
	headMeshes,
	type HeadDeep,
	type HeadTone,
} from "./headGeo.ts";
import { loadSculpt, sculptDeep } from "./headSculpt.ts";
import { loadMan } from "./manHead.ts";

// A HEAD WITH DEPTH MADE from its drawings' pictures - apart from who asks
// for it and how it is sent there and back (see headWorker.ts), which can
// change with no head any different for it: see headStore.ts, WHAT MAKES
// THEM.

// (His face's drawings' pictures - RGBA, each TILE in size; none for a
// drawing with nothing in it.)
export type Tiles = (Uint8ClampedArray | undefined)[];

// (Sculpted, if it is to be and can be - see headSculpt.ts; else his
// drawing blown up.)
export const makeHead = async (tiles: Tiles, tone: HeadTone) => {
	const layers = layersFrom(tiles);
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
	return field ? headMeshes(field, undefined, cards) : undefined;
};
