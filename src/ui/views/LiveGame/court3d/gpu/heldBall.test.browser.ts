import { assert, beforeAll, describe, test } from "vitest";
import { makeCamera, MAIN_RIG } from "../camera.ts";
import type { PlayerState } from "../evaluate.ts";
import type { Look } from "../figure.ts";
import { CAST, CAST_POINTS, type HeadCast } from "../headCast.ts";
import { loadMesh } from "../meshBody.ts";
import { bodyOf } from "../poses.ts";
import { castsDraw, castsOnto, castsReady } from "./headCasts.ts";
import type { HeadDrawn } from "./heads3d.ts";
import {
	drawAllHands,
	drawMen,
	type ManReady,
	menOnto,
	menPaint,
	menRows,
	menUnknown,
	type MenGl,
	readyMan,
} from "./men.ts";

// THE BALL IN A MAN'S HANDS IS SEEN WHATEVER THE CARD DREW BEFORE IT: it is
// drawn with his hands and nowhere else, and the card refuses that draw whole
// while a picture of another kind is left where one of its own goes - with
// the heads made small drawn before it, every held ball was gone.

const W = 300;
const H = 480;
const body = bodyOf();
const k = H / (body.H * 1.5);
const cam = makeCamera(
	{ x: 47, width: W / k, y: 25, z: body.H * 0.6 },
	W,
	H,
	MAIN_RIG,
);
const look: Look = {
	kit: {
		jersey: "#1d428a",
		trim: "#ffc72c",
		number: "#ffffff",
		numberEdge: "#000000",
		shorts: "#1d428a",
		stripe: "#ffc72c",
		sock: "#ffffff",
		shoe: "#f4f4f4",
		sole: "#22252c",
	},
	skin: "#8d5524",
	hair: "#1f1612",
	jerseyNumber: "",
	name: "",
	lastName: "",
	wordmark: "",
};
const man = (over: Partial<PlayerState>): PlayerState =>
	({
		pid: 0,
		team: 0,
		shown: true,
		x: 47,
		y: 25,
		z: 0,
		yaw: -Math.PI / 2,
		anim: "ready",
		phase: 0.3,
		moving: false,
		holding: true,
		...over,
	}) as PlayerState;

const until = async <T>(ask: () => T | undefined | false): Promise<T> => {
	for (;;) {
		const got = ask();
		if (got) {
			return got;
		}
		await new Promise((done) => {
			setTimeout(done, 20);
		});
	}
};

describe("a ball held in his hands", { timeout: 60_000 }, () => {
	let gl: WebGL2RenderingContext;
	let g: MenGl;
	let casts: ReturnType<typeof castsOnto>;
	beforeAll(async () => {
		const c = document.createElement("canvas");
		c.width = W;
		c.height = H;
		gl = c.getContext("webgl2", { preserveDrawingBuffer: true })!;
		await loadMesh();
		g = await until(() => menOnto(gl));
		casts = castsOnto(gl);
		await until(() => castsReady(casts));
	}, 60_000);

	// (One head made small, somewhere on the picture.)
	const smallHead = () => {
		const cast: HeadCast = {
			points: new Int16Array(CAST_POINTS * 4),
			pic: new Uint8Array(CAST.pic.w * CAST.pic.h * 4),
			reach: 1,
		};
		const turn = new Float32Array([1, 0, 0, 0, 1, 0, 0, 0, 1]);
		const head = {
			row: 0,
			at: [47, 25, 0, 0],
			pose: new Float32Array(12),
			see: turn,
			lit: new Float32Array(64),
			skin: [141, 85, 36],
			r: 10,
			heat: 0,
		} as unknown as HeadDrawn;
		castsDraw(
			gl,
			casts,
			[{ cast, head }],
			new Float32Array(16),
			[1, 1, 1],
			true,
			g.bones,
		);
	};
	// (Pictures of whole numbers on every unit there is.)
	const otherKinds = () => {
		const t = gl.createTexture();
		const units = gl.getParameter(gl.MAX_TEXTURE_IMAGE_UNITS) as number;
		for (let i = 0; i < units; i++) {
			gl.activeTexture(gl.TEXTURE0 + i);
			gl.bindTexture(gl.TEXTURE_2D, t);
		}
		gl.texImage2D(
			gl.TEXTURE_2D,
			0,
			gl.RGBA16I,
			1,
			1,
			0,
			gl.RGBA_INTEGER,
			gl.SHORT,
			new Int16Array(4),
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MIN_FILTER, gl.NEAREST);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_MAG_FILTER, gl.NEAREST);
	};
	const ready = (st: Partial<PlayerState>): ManReady[] => {
		const men = [readyMan(cam, man(st), body, look, undefined)];
		menUnknown(g, true);
		menRows(gl, g, men);
		return men;
	};
	// How many pixels are a ball's: orange, on nothing else he has on.
	const balls = (men: ManReady[]) => {
		gl.bindFramebuffer(gl.FRAMEBUFFER, null);
		gl.viewport(0, 0, W, H);
		gl.disable(gl.DEPTH_TEST);
		gl.disable(gl.CULL_FACE);
		gl.clearColor(0, 0, 0, 0);
		gl.clear(gl.COLOR_BUFFER_BIT);
		gl.enable(gl.BLEND);
		gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA);
		menUnknown(g, true);
		drawAllHands(gl, g, men, W, H);
		gl.disable(gl.BLEND);
		const px = new Uint8Array(W * H * 4);
		gl.readPixels(0, 0, W, H, gl.RGBA, gl.UNSIGNED_BYTE, px);
		let n = 0;
		for (let i = 0; i < px.length; i += 4) {
			n += px[i + 3]! > 200 ? 1 : 0;
		}
		return n;
	};

	for (const st of [
		{ anim: "triple" },
		{ anim: "shoot", phase: 0.25 },
		{ anim: "layup", phase: 0.3 },
		{ anim: "dunk", phase: 0.3 },
	] as const) {
		test(`is seen: ${st.anim}`, () => {
			const men = ready(st);
			assert.isAbove(men[0]!.ball, 0);
			const least = Math.PI * men[0]!.ball ** 2 * 0.5;
			assert.isAbove(balls(men), least);
			smallHead();
			assert.strictEqual(gl.getError(), gl.NO_ERROR);
			assert.isAbove(balls(men), least, "after heads made small");
			otherKinds();
			assert.isAbove(balls(men), least, "after pictures of other kinds");
			assert.strictEqual(gl.getError(), gl.NO_ERROR);
		});
	}

	test("nor is a man himself refused", () => {
		const men = ready({ anim: "triple" });
		otherKinds();
		menUnknown(g, true);
		menPaint(gl, g, 0);
		drawMen(gl, g, men);
		assert.strictEqual(gl.getError(), gl.NO_ERROR);
	});
});
