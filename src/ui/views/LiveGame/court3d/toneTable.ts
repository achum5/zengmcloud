import { TONE_URL } from "./bowlData.ts";
import {
	type Fetched,
	fetchSource,
	makeCanvas,
	pen2d,
	sourceSize,
} from "./canvases.ts";

// THE TABLE OF COLORS every lit thing in the building is toned by (AgX, as
// Blender's - see bowl.py export_tone): the stands, the props round the
// floor, the scoreboard, a Team Day room. One picture, read once a visit
// into the table the graphics card looks colors up in (each card given one
// copy of it to look them up in - see toneTexture); the picture let go
// of once read. (Each of the four read it for itself till 2026-12-14, and
// kept its own copy of the picture all visit.)

// How many steps of each of red, green and blue.
export const TONE_N = 33;

let picture: Fetched | undefined;
let table: Uint8Array | undefined;
const tableOf = (): Uint8Array | undefined => {
	if (table) {
		return table;
	}
	picture ??= fetchSource(TONE_URL);
	const pic = picture.pic;
	if (!pic || sourceSize(pic).w !== TONE_N * TONE_N) {
		return undefined;
	}
	const c = makeCanvas(TONE_N * TONE_N, TONE_N);
	const ctx = pen2d(c)!;
	ctx.drawImage(pic, 0, 0);
	const px = ctx.getImageData(0, 0, c.width, c.height).data;
	// (Blue across in blocks, red along each, green down - into red, green,
	// blue as the card has them.)
	const data = new Uint8Array(TONE_N * TONE_N * TONE_N * 4);
	for (let b = 0; b < TONE_N; b++) {
		for (let g = 0; g < TONE_N; g++) {
			for (let r = 0; r < TONE_N; r++) {
				const from = (g * c.width + b * TONE_N + r) * 4;
				const to = ((b * TONE_N + g) * TONE_N + r) * 4;
				data[to] = px[from]!;
				data[to + 1] = px[from + 1]!;
				data[to + 2] = px[from + 2]!;
				data[to + 3] = 255;
			}
		}
	}
	c.width = 0;
	c.height = 0;
	picture.drop();
	table = data;
	return table;
};

// The table on `gl` - or undefined till the picture is in. One for all that is
// drawn on it (made, it is bound to TEXTURE0).
const onCards = new WeakMap<WebGL2RenderingContext, WebGLTexture>();
export const toneTexture = (
	gl: WebGL2RenderingContext,
): WebGLTexture | undefined => {
	const had = onCards.get(gl);
	if (had) {
		return had;
	}
	const data = tableOf();
	if (!data) {
		return undefined;
	}
	const t = gl.createTexture();
	gl.activeTexture(gl.TEXTURE0);
	gl.bindTexture(gl.TEXTURE_3D, t);
	gl.texParameteri(gl.TEXTURE_3D, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(gl.TEXTURE_3D, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	for (const w of [gl.TEXTURE_WRAP_S, gl.TEXTURE_WRAP_T, gl.TEXTURE_WRAP_R]) {
		gl.texParameteri(gl.TEXTURE_3D, w, gl.CLAMP_TO_EDGE);
	}
	gl.texImage3D(
		gl.TEXTURE_3D,
		0,
		gl.RGBA8,
		TONE_N,
		TONE_N,
		TONE_N,
		0,
		gl.RGBA,
		gl.UNSIGNED_BYTE,
		data,
	);
	onCards.set(gl, t);
	return t;
};
