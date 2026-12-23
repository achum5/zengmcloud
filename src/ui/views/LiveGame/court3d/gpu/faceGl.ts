import {
	FACE_UNITS,
	type FaceFile,
	fetchFace,
	FOLD_MAP,
	UNIT_MAP,
	UNIT_ROWS,
} from "../faceUnits.ts";

// WHAT FACES MOVE BY, ON THE CARD (see ../faceUnits.ts, ../faceRig.ts): every
// unit's map, one over the other, and the creases' - fetched when a head is
// first drawn close enough to have a face; nothing in them till then, his
// face still. One of each for all the heads, on units of their own.
export const FACE_UNITS_UNIT = 13;
export const FACE_FOLDS_UNIT = 14;

export type FaceGl = {
	maps: WebGLTexture;
	folds: WebGLTexture;
	// (In, to be put on the card; or asked for, when: ms.)
	got?: FaceFile;
	asked: number;
	on: boolean;
};
const AGAIN_MS = 20_000;

const soft = (gl: WebGL2RenderingContext, target: number) => {
	gl.texParameteri(target, gl.TEXTURE_MIN_FILTER, gl.LINEAR);
	gl.texParameteri(target, gl.TEXTURE_MAG_FILTER, gl.LINEAR);
	gl.texParameteri(target, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
	gl.texParameteri(target, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
};
const put = (
	gl: WebGL2RenderingContext,
	f: FaceGl,
	maps: Int8Array,
	size: readonly [number, number, number],
	folds: Uint8Array,
	fold: readonly [number, number],
) => {
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 1);
	gl.activeTexture(gl.TEXTURE0 + FACE_UNITS_UNIT);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, f.maps);
	gl.texImage3D(
		gl.TEXTURE_2D_ARRAY,
		0,
		gl.RGBA8_SNORM,
		...size,
		0,
		gl.RGBA,
		gl.BYTE,
		maps,
	);
	soft(gl, gl.TEXTURE_2D_ARRAY);
	gl.activeTexture(gl.TEXTURE0 + FACE_FOLDS_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, f.folds);
	gl.texImage2D(
		gl.TEXTURE_2D,
		0,
		gl.RG8,
		...fold,
		0,
		gl.RG,
		gl.UNSIGNED_BYTE,
		folds,
	);
	soft(gl, gl.TEXTURE_2D);
	gl.pixelStorei(gl.UNPACK_ALIGNMENT, 4);
};
export const faceOnto = (gl: WebGL2RenderingContext): FaceGl => {
	const f: FaceGl = {
		maps: gl.createTexture(),
		folds: gl.createTexture(),
		asked: -Infinity,
		on: false,
	};
	put(
		gl,
		f,
		new Int8Array(4),
		[1, 1, 1],
		new Uint8Array([128, 128, 0, 0]),
		[1, 1],
	);
	return f;
};
// (Bound for the programs a frame's heads are drawn by, what has come in put
// on the card first.)
export const faceBind = (gl: WebGL2RenderingContext, f: FaceGl) => {
	if (f.got) {
		put(
			gl,
			f,
			f.got.maps,
			[UNIT_MAP.cols, UNIT_ROWS[0] + UNIT_ROWS[1], FACE_UNITS.length],
			f.got.folds,
			[FOLD_MAP.w, FOLD_MAP.h],
		);
		f.got = undefined;
		f.on = true;
	} else if (!f.on && Date.now() - f.asked > AGAIN_MS) {
		f.asked = Date.now();
		void fetchFace().then((got) => {
			f.got = got;
		});
	}
	gl.activeTexture(gl.TEXTURE0 + FACE_UNITS_UNIT);
	gl.bindTexture(gl.TEXTURE_2D_ARRAY, f.maps);
	gl.activeTexture(gl.TEXTURE0 + FACE_FOLDS_UNIT);
	gl.bindTexture(gl.TEXTURE_2D, f.folds);
};
export const faceDrop = (gl: WebGL2RenderingContext, f: FaceGl) => {
	gl.deleteTexture(f.maps);
	gl.deleteTexture(f.folds);
};
