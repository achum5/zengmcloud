// A TOOL, not part of the game: the banners' shapes as the game has them
// (src/common/realBanners.ts) written out for banners.py, which cuts the
// cloth to them:
//   node --experimental-strip-types tools/court3d-arena/bannerShapes.ts > tools/court3d-arena/banner-shapes.json
import {
	BANNER_SHAPES,
	BANNER_SHAPE_KEYS,
	BANNER_SLEEVE,
	bannerOutline,
} from "../../src/common/realBanners.ts";

const shapes: Record<string, unknown> = {};
for (const k of BANNER_SHAPE_KEYS) {
	shapes[k] = { ...BANNER_SHAPES[k], outline: bannerOutline(k) };
}
console.log(JSON.stringify({ sleeve: BANNER_SLEEVE, shapes }));
