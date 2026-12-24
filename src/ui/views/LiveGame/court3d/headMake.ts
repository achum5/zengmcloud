import { headPlan, layersFrom, tileFor, type HeadAsk } from "./faceLayers.ts";
import { loadParts } from "./faceParts.ts";
import { loadCards } from "./hairCards.ts";
import { loadCuts } from "./hairCasts.ts";
import { castHead, castOf } from "./headCast.ts";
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
import { svgPainter } from "./svgPaint.ts";

// A HEAD WITH DEPTH MADE: his face's drawings written (see faceLayers.ts), each
// made a picture (see svgPaint.ts), his head built from those - all of it
// here, off the page, none of it the page's work - apart from who asks for it
// and how it is sent back (see headWorker.ts), which can change with no head
// any different for it: see headStore.ts, WHAT MAKES THEM.

// (His face's drawings' pictures - RGBA, each the size of its tile (see
// faceLayers.ts tileFor); none for a drawing with nothing in it.)
export type Tiles = (Uint8ClampedArray | undefined)[];
const painters = new Map<object, ReturnType<typeof svgPainter>>();
export const headOf = async (ask: HeadAsk) => {
	const { tiles, tone } = await headPlan(ask);
	const tile = tileFor(tone);
	let paint = painters.get(tile);
	if (!paint) {
		paint = svgPainter(tile.w, tile.h);
		painters.set(tile, paint);
	}
	return makeHead(
		tiles.map((svg) => (svg ? paint(svg) : undefined)),
		tone,
	);
};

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
	const layers = layersFrom(tiles, tileFor(tone));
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
	const cards = tone.castOnly ? undefined : await loadCards(tone.grow?.id);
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
	// (Its cast alone: see headCast.ts. Who is close enough for the rest of it
	// is made again, for that - see faces.ts closeHead.)
	if (tone.castOnly) {
		const cut = tone.grow && (await loadCuts())?.get(tone.grow.id);
		deep.cast = castHead(deep, cut && { cut, field });
		return deep.cast && castOf(deep);
	}
	return deep;
};
