import { gl2Of, type PicCanvas } from "../canvases.ts";
import { freeCard, keepTrackOf } from "../gpu/cardFree.ts";
import type { City, CityShot } from "./cityFile.ts";
import { type CityTime, lightOf, type Light, type V3 } from "./citySky.ts";
import {
	BLUR_FRAG,
	CAR_FRAG,
	CAR_VERT,
	GROUND_FRAG,
	GROUND_VERT,
	LAMP_VERT,
	POST_FRAG,
	POST_VERT,
	ROOF_FRAG,
	ROOF_VERT,
	shadeOnly,
	SKY_FRAG,
	SKY_VERT,
	SOLID_FRAG,
	SOLID_VERT,
	TREE_FRAG,
	TREE_VERT,
	WALL_FRAG,
	WALL_VERT,
} from "./cityShaders.ts";

// A CITY DRAWN: its file's parts put on a card as they are, once, then a
// handful of draws a frame - next to nothing for the page to do, which has a
// game to build meanwhile. Its shadows are worked out once a shot (the sun
// stands still for one). Everything is let go of with `drop`.

// How much of it a device is given (see CityFilm.tsx).
export type CityDetail = {
	// The picture's most pixels across.
	most: number;
	samples: number;
	shadow: number;
	pic: number;
	mirror: boolean;
};

type Prog = {
	p: WebGLProgram;
	u: (name: string) => WebGLUniformLocation | null;
};
type List = { vao: WebGLVertexArrayObject; n: number };

const PLACE: [number, number, number, number] = [0.25, 0.1, -300, 0];

export type CityGl = {
	draw: (t: number, w: number, h: number, look: CityLook) => void;
	drop: () => void;
	lost: () => boolean;
	// Ms all its shots take.
	ms: number;
	// How many draws a frame, how many bytes on the card (for the log).
	bytes: number;
};
export type CityLook = CityTime & {
	// The home team's color, for what the city lights up.
	team: V3;
	fade: number;
};

const sub = (a: V3, b: V3): V3 => [a[0] - b[0], a[1] - b[1], a[2] - b[2]];
const cross = (a: V3, b: V3): V3 => [
	a[1] * b[2] - a[2] * b[1],
	a[2] * b[0] - a[0] * b[2],
	a[0] * b[1] - a[1] * b[0],
];
const dot = (a: V3, b: V3) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
const unit = (a: V3): V3 => {
	const l = Math.hypot(...a) || 1;
	return [a[0] / l, a[1] / l, a[2] / l];
};
const lerp3 = (a: V3, b: V3, u: number): V3 => [
	a[0] + (b[0] - a[0]) * u,
	a[1] + (b[1] - a[1]) * u,
	a[2] + (b[2] - a[2]) * u,
];
const mul = (a: Float32Array, b: Float32Array) => {
	const o = new Float32Array(16);
	for (let c = 0; c < 4; c++) {
		for (let r = 0; r < 4; r++) {
			let s = 0;
			for (let k = 0; k < 4; k++) {
				s += a[k * 4 + r]! * b[c * 4 + k]!;
			}
			o[c * 4 + r] = s;
		}
	}
	return o;
};
const viewOf = (eye: V3, look: V3, up: V3 = [0, 0, 1]) => {
	const f = unit(sub(look, eye));
	const r = unit(cross(f, up));
	const u = cross(r, f);
	return {
		m: new Float32Array([
			r[0],
			u[0],
			-f[0],
			0,
			r[1],
			u[1],
			-f[1],
			0,
			r[2],
			u[2],
			-f[2],
			0,
			-dot(r, eye),
			-dot(u, eye),
			dot(f, eye),
			1,
		]),
		f,
		r,
		u,
	};
};
const NEAR = 12;
const FAR = 260_000;
const lensOf = (fov: number, aspect: number) => {
	// (`fov` across a 16:9 picture: a taller one sees as much across; a wider
	// one, as much up and down.)
	const tx = Math.tan((fov * Math.PI) / 360) * Math.max(1, aspect / (16 / 9));
	const ty = tx / aspect;
	return new Float32Array([
		1 / tx,
		0,
		0,
		0,
		0,
		1 / ty,
		0,
		0,
		0,
		0,
		-(FAR + NEAR) / (FAR - NEAR),
		-1,
		0,
		0,
		(-2 * FAR * NEAR) / (FAR - NEAR),
		0,
	]);
};
// The way back from the picture to the world, for the sky.
const backOf = (eye: V3, v: ReturnType<typeof viewOf>, lens: Float32Array) => {
	const tx = 1 / lens[0]!;
	const ty = 1 / lens[5]!;
	const { r, u, f } = v;
	return new Float32Array([
		r[0] * tx,
		r[1] * tx,
		r[2] * tx,
		0,
		u[0] * ty,
		u[1] * ty,
		u[2] * ty,
		0,
		0,
		0,
		0,
		0,
		eye[0] + f[0],
		eye[1] + f[1],
		eye[2] + f[2],
		1,
	]);
};

export const shotAt = (
	shots: CityShot[],
	t: number,
): [CityShot, number, number] => {
	let left = t;
	for (const [i, s] of shots.entries()) {
		if (left < s.ms || i === shots.length - 1) {
			return [s, Math.min(1, Math.max(0, left / s.ms)), i];
		}
		left -= s.ms;
	}
	return [shots[0]!, 0, 0];
};

export const cityOnto = (
	canvas: PicCanvas,
	city: City,
	pics: { near: ImageBitmap; far: ImageBitmap; shape: ImageBitmap },
	how: CityDetail,
): CityGl | undefined => {
	const gl = gl2Of(canvas, {
		alpha: false,
		antialias: false,
		depth: false,
		powerPreference: "low-power",
	});
	if (!gl) {
		return undefined;
	}
	keepTrackOf(gl);
	let lost = false;
	canvas.addEventListener("webglcontextlost", () => {
		lost = true;
	});
	let bytes = 0;

	// ITS SHADERS: all sent off to be built at once, asked after once.
	const pending: { p: WebGLProgram; name: string }[] = [];
	const shaders = new Map<string, WebGLShader>();
	const shaderOf = (kind: number, src: string) => {
		const had = shaders.get(src);
		if (had) {
			return had;
		}
		const s = gl.createShader(kind)!;
		gl.shaderSource(s, src);
		gl.compileShader(s);
		shaders.set(src, s);
		return s;
	};
	const prog = (name: string, vert: string, frag: string): Prog => {
		const p = gl.createProgram();
		gl.attachShader(p, shaderOf(gl.VERTEX_SHADER, vert));
		gl.attachShader(p, shaderOf(gl.FRAGMENT_SHADER, frag));
		gl.linkProgram(p);
		pending.push({ p, name });
		const at = new Map<string, WebGLUniformLocation | null>();
		return {
			p,
			u: (n) => {
				if (!at.has(n)) {
					at.set(n, gl.getUniformLocation(p, n));
				}
				return at.get(n)!;
			},
		};
	};
	const P = {
		wall: prog("wall", WALL_VERT, WALL_FRAG),
		roof: prog("roof", ROOF_VERT, ROOF_FRAG),
		solid: prog("solid", SOLID_VERT, SOLID_FRAG),
		ground: prog("ground", GROUND_VERT, GROUND_FRAG),
		tree: prog("tree", TREE_VERT, TREE_FRAG),
		car: prog("car", CAR_VERT, CAR_FRAG),
		lamp: prog("lamp", LAMP_VERT, CAR_FRAG),
		sky: prog("sky", SKY_VERT, SKY_FRAG),
		wallShade: prog("wallShade", WALL_VERT, shadeOnly),
		roofShade: prog("roofShade", ROOF_VERT, shadeOnly),
		solidShade: prog("solidShade", SOLID_VERT, shadeOnly),
		blur: prog("blur", POST_VERT, BLUR_FRAG),
		post: prog("post", POST_VERT, POST_FRAG),
	};

	// ITS PARTS.
	const upload = (
		kind: number,
		data: Uint8Array | Uint16Array | Uint32Array,
	) => {
		const b = gl.createBuffer();
		gl.bindBuffer(kind, b);
		gl.bufferData(kind, data, gl.STATIC_DRAW);
		bytes += data.byteLength;
		return b;
	};
	type Attr = [
		size: number,
		type: number,
		whole: boolean,
		at: number,
		norm?: boolean,
	];
	const list = (
		data: Uint8Array,
		stride: number,
		attrs: Attr[],
		each: boolean,
		faces?: Uint8Array | Uint16Array | Uint32Array,
	): List => {
		const vao = gl.createVertexArray();
		gl.bindVertexArray(vao);
		upload(gl.ARRAY_BUFFER, data);
		for (const [i, [size, type, whole, at, norm]] of attrs.entries()) {
			gl.enableVertexAttribArray(i);
			if (whole) {
				gl.vertexAttribIPointer(i, size, type, stride, at);
			} else {
				gl.vertexAttribPointer(i, size, type, !!norm, stride, at);
			}
			if (each) {
				gl.vertexAttribDivisor(i, 1);
			}
		}
		if (faces) {
			upload(gl.ELEMENT_ARRAY_BUFFER, faces);
		}
		gl.bindVertexArray(null);
		return {
			vao,
			n: faces
				? faces.byteLength / (faces instanceof Uint16Array ? 2 : 4)
				: data.byteLength / stride,
		};
	};
	const { SHORT, UNSIGNED_SHORT, UNSIGNED_BYTE, BYTE, UNSIGNED_INT } = gl;
	const [nx, ny, half, side] = city.head.near;
	const nearFaces = new Uint16Array((side - 1) ** 2 * 6);
	for (let b = 0, k = 0; b < side - 1; b++) {
		for (let a = 0; a < side - 1; a++) {
			const i = b * side + a;
			for (const v of [i, i + 1, i + side + 1, i, i + side + 1, i + side]) {
				nearFaces[k++] = v;
			}
		}
	}
	// (The far ground's: but where the near one is.)
	const [half2, side2] = city.head.far;
	const [hx0, hy0, hx1, hy1] = city.head.hole;
	const inHole = (a: number, b: number) => {
		const x = -half2 + (a * 2 * half2) / (side2 - 1);
		const y = -half2 + (b * 2 * half2) / (side2 - 1);
		return x > hx0 && x < hx1 && y > hy0 && y < hy1;
	};
	const farList: number[] = [];
	for (let b = 0; b < side2 - 1; b++) {
		for (let a = 0; a < side2 - 1; a++) {
			if (
				inHole(a, b) &&
				inHole(a + 1, b) &&
				inHole(a, b + 1) &&
				inHole(a + 1, b + 1)
			) {
				continue;
			}
			const i = b * side2 + a;
			farList.push(i, i + 1, i + side2 + 1, i, i + side2 + 1, i + side2);
		}
	}
	const farFaces = new Uint16Array(farList);
	const L = {
		walls: list(
			city.part("walls"),
			16,
			[
				[4, SHORT, false, 0],
				[2, UNSIGNED_SHORT, false, 8],
				[2, UNSIGNED_BYTE, true, 12],
				[1, UNSIGNED_SHORT, true, 14],
			],
			true,
		),
		roofs: list(
			city.part("roofs"),
			8,
			[
				[2, SHORT, false, 0],
				[2, UNSIGNED_SHORT, true, 4],
			],
			false,
			city.part("roofFaces"),
		),
		solids: list(
			city.part("solids"),
			12,
			[
				[2, SHORT, false, 0],
				[2, UNSIGNED_SHORT, true, 4],
				[3, BYTE, false, 8, true],
				[1, UNSIGNED_BYTE, true, 11],
			],
			false,
		),
		ground: list(
			city.part("ground"),
			2,
			[[1, UNSIGNED_SHORT, false, 0]],
			false,
			nearFaces,
		),
		far: list(city.part("far"), 2, [[1, SHORT, false, 0]], false, farFaces),
		trees: list(
			city.part("trees"),
			8,
			[
				[2, SHORT, false, 0],
				[2, UNSIGNED_SHORT, true, 4],
			],
			true,
		),
		cars: list(
			city.part("cars"),
			16,
			[
				[2, SHORT, false, 0],
				[2, SHORT, false, 4],
				[2, UNSIGNED_SHORT, true, 8],
				[2, UNSIGNED_BYTE, false, 12],
			],
			true,
		),
		lights: list(
			city.part("lights"),
			8,
			[
				[2, SHORT, false, 0],
				[2, UNSIGNED_SHORT, true, 4],
			],
			false,
		),
		towns: list(
			city.part("towns"),
			8,
			[
				[2, SHORT, false, 0],
				[2, UNSIGNED_SHORT, true, 4],
			],
			false,
		),
	};
	const bare = gl.createVertexArray();

	// ITS PICTURES.
	const picture = (src: ImageBitmap) => {
		const t = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texImage2D(gl.TEXTURE_2D, 0, gl.RGB8, gl.RGB, UNSIGNED_BYTE, src);
		gl.generateMipmap(gl.TEXTURE_2D);
		gl.texParameteri(
			gl.TEXTURE_2D,
			gl.TEXTURE_MIN_FILTER,
			gl.LINEAR_MIPMAP_LINEAR,
		);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_S, gl.CLAMP_TO_EDGE);
		gl.texParameteri(gl.TEXTURE_2D, gl.TEXTURE_WRAP_T, gl.CLAMP_TO_EDGE);
		const more = gl.getExtension("EXT_texture_filter_anisotropic");
		if (more) {
			gl.texParameteri(gl.TEXTURE_2D, more.TEXTURE_MAX_ANISOTROPY_EXT, 8);
		}
		return t;
	};
	const nearPic = picture(pics.near);
	const farPic = picture(pics.far);
	const farShape = picture(pics.shape);
	bytes += (how.pic * how.pic * 4 * 4) / 3 + (512 * 512 * 4 * 4) / 3;

	// WHAT IT IS DRAWN INTO.
	const flat = (
		w: number,
		h: number,
		kind: number,
		from: number,
		type: number,
		linear: boolean,
	) => {
		const t = gl.createTexture();
		gl.bindTexture(gl.TEXTURE_2D, t);
		gl.texImage2D(gl.TEXTURE_2D, 0, kind, w, h, 0, from, type, null);
		for (const p of [gl.TEXTURE_MIN_FILTER, gl.TEXTURE_MAG_FILTER]) {
			gl.texParameteri(gl.TEXTURE_2D, p, linear ? gl.LINEAR : gl.NEAREST);
		}
		for (const p of [gl.TEXTURE_WRAP_S, gl.TEXTURE_WRAP_T]) {
			gl.texParameteri(gl.TEXTURE_2D, p, gl.CLAMP_TO_EDGE);
		}
		return t;
	};
	const into = (t: WebGLTexture | null, depth?: [number, number]) => {
		const f = gl.createFramebuffer();
		gl.bindFramebuffer(gl.FRAMEBUFFER, f);
		gl.framebufferTexture2D(
			gl.FRAMEBUFFER,
			gl.COLOR_ATTACHMENT0,
			gl.TEXTURE_2D,
			t,
			0,
		);
		if (depth) {
			const d = gl.createRenderbuffer();
			gl.bindRenderbuffer(gl.RENDERBUFFER, d);
			gl.renderbufferStorage(gl.RENDERBUFFER, gl.DEPTH_COMPONENT24, ...depth);
			gl.framebufferRenderbuffer(
				gl.FRAMEBUFFER,
				gl.DEPTH_ATTACHMENT,
				gl.RENDERBUFFER,
				d,
			);
		}
		return f;
	};
	type Room = {
		w: number;
		h: number;
		many: WebGLFramebuffer | null;
		one: WebGLFramebuffer | null;
		pic: WebGLTexture | null;
		blur: [WebGLFramebuffer | null, WebGLTexture | null][];
		mirror?: [WebGLFramebuffer | null, WebGLTexture | null, number, number];
		held: (() => void)[];
	};
	let room: Room | undefined;
	const roomFor = (w: number, h: number): Room => {
		if (room && room.w === w && room.h === h) {
			return room;
		}
		for (const f of room?.held ?? []) {
			f();
		}
		const held: (() => void)[] = [];
		const many = gl.createFramebuffer();
		gl.bindFramebuffer(gl.FRAMEBUFFER, many);
		for (const [kind, at] of [
			[gl.RGBA8, gl.COLOR_ATTACHMENT0],
			[gl.DEPTH_COMPONENT24, gl.DEPTH_ATTACHMENT],
		] as const) {
			const r = gl.createRenderbuffer();
			gl.bindRenderbuffer(gl.RENDERBUFFER, r);
			gl.renderbufferStorageMultisample(
				gl.RENDERBUFFER,
				how.samples,
				kind,
				w,
				h,
			);
			gl.framebufferRenderbuffer(gl.FRAMEBUFFER, at, gl.RENDERBUFFER, r);
			held.push(() => gl.deleteRenderbuffer(r));
		}
		const pic = flat(w, h, gl.RGBA8, gl.RGBA, UNSIGNED_BYTE, true);
		const one = into(pic);
		const bw = Math.max(1, w >> 2);
		const bh = Math.max(1, h >> 2);
		const blur = [0, 1].map(() => {
			const t = flat(bw, bh, gl.RGBA8, gl.RGBA, UNSIGNED_BYTE, true);
			return [into(t), t] as [WebGLFramebuffer | null, WebGLTexture | null];
		});
		let mirror: Room["mirror"];
		if (how.mirror) {
			const mw = w >> 1;
			const mh = h >> 1;
			const t = flat(mw, mh, gl.RGBA8, gl.RGBA, UNSIGNED_BYTE, true);
			mirror = [into(t, [mw, mh]), t, mw, mh];
		}
		held.push(() => {
			for (const f of [many, one, ...blur.map((b) => b[0]), mirror?.[0]]) {
				gl.deleteFramebuffer(f ?? null);
			}
			for (const t of [pic, ...blur.map((b) => b[1]), mirror?.[1]]) {
				gl.deleteTexture(t ?? null);
			}
		});
		room = { w, h, many, one, pic, blur, mirror, held };
		return room;
	};

	// THE SUN'S OWN VIEW, once a shot.
	let shadeTex: WebGLTexture | null = null;
	let shadeInto: WebGLFramebuffer | null = null;
	let shadeFor = -1;
	let shadeCam = new Float32Array(16);
	const shadeSize = how.shadow;
	const wide = (p: Prog, cam: Float32Array) => {
		gl.useProgram(p.p);
		gl.uniformMatrix4fv(p.u("uCam"), false, cam);
		gl.uniform4f(p.u("uScale"), ...PLACE);
	};
	const buildings = (w: Prog, r: Prog, s: Prog, set: (p: Prog) => void) => {
		set(s);
		gl.bindVertexArray(L.solids.vao);
		gl.drawArrays(gl.TRIANGLES, 0, L.solids.n);
		set(w);
		gl.bindVertexArray(L.walls.vao);
		gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, L.walls.n);
		set(r);
		gl.bindVertexArray(L.roofs.vao);
		gl.drawElements(gl.TRIANGLES, L.roofs.n, UNSIGNED_INT, 0);
	};
	const shadow = (shot: CityShot, index: number, light: Light) => {
		shadeFor = index;
		if (!shadeTex) {
			shadeTex = flat(
				shadeSize,
				shadeSize,
				gl.DEPTH_COMPONENT16,
				gl.DEPTH_COMPONENT,
				UNSIGNED_SHORT,
				true,
			);
			gl.texParameteri(
				gl.TEXTURE_2D,
				gl.TEXTURE_COMPARE_MODE,
				gl.COMPARE_REF_TO_TEXTURE,
			);
			shadeInto = gl.createFramebuffer();
			gl.bindFramebuffer(gl.FRAMEBUFFER, shadeInto);
			gl.framebufferTexture2D(
				gl.FRAMEBUFFER,
				gl.DEPTH_ATTACHMENT,
				gl.TEXTURE_2D,
				shadeTex,
				0,
			);
		}
		// (Over what the shot is of: out from the camera to a way past what it
		// looks at.)
		const f = unit([
			shot.look[0] - shot.from[0],
			shot.look[1] - shot.from[1],
			0,
		]);
		const reach = Math.min(
			4200,
			Math.max(
				1500,
				Math.hypot(shot.look[0] - shot.from[0], shot.look[1] - shot.from[1]) *
					1.25,
			),
		);
		const r = reach * 0.62;
		const c: V3 = [
			shot.from[0] + f[0] * reach * 0.56,
			shot.from[1] + f[1] * reach * 0.56,
			60,
		];
		const eye: V3 = [
			c[0] + light.dir[0] * 6000,
			c[1] + light.dir[1] * 6000,
			c[2] + light.dir[2] * 6000,
		];
		const v = viewOf(eye, c).m;
		const ortho = new Float32Array([
			1 / r,
			0,
			0,
			0,
			0,
			1 / r,
			0,
			0,
			0,
			0,
			-2 / 12_000,
			0,
			0,
			0,
			-1,
			1,
		]);
		shadeCam = mul(ortho, v);
		gl.bindFramebuffer(gl.FRAMEBUFFER, shadeInto);
		gl.viewport(0, 0, shadeSize, shadeSize);
		gl.enable(gl.DEPTH_TEST);
		gl.depthMask(true);
		gl.clear(gl.DEPTH_BUFFER_BIT);
		gl.enable(gl.POLYGON_OFFSET_FILL);
		gl.polygonOffset(2, 3);
		buildings(P.wallShade, P.roofShade, P.solidShade, (p) => wide(p, shadeCam));
		gl.disable(gl.POLYGON_OFFSET_FILL);
	};

	const draw: CityGl["draw"] = (t, w0, h0, look) => {
		if (lost || w0 < 2 || h0 < 2) {
			return;
		}
		const k = Math.min(1, how.most / w0);
		const w = Math.max(2, Math.round(w0 * k));
		const h = Math.max(2, Math.round(h0 * k));
		if (canvas.width !== w || canvas.height !== h) {
			canvas.width = w;
			canvas.height = h;
		}
		const rm = roomFor(w, h);
		const [shot, u, index] = shotAt(city.head.shots, t);
		const light = lightOf(look.sunDir, look.weather, city.head.sky.clear);
		const shaded = light.sun[0] > 0.1;
		if (shaded && shadeFor !== index) {
			shadow(shot, index, light);
		}
		const eye = lerp3(shot.from, shot.to, u);
		const aim = lerp3(shot.look, shot.lookTo, u);
		const lens = lensOf(shot.fov, w / h);
		const view = viewOf(eye, aim);
		const cam = mul(lens, view.m);
		const secs = t / 1000;
		const wx = look.weather;

		const scene = (p: Prog, c: Float32Array, e: V3) => {
			wide(p, c);
			gl.uniform3f(p.u("uEye"), ...e);
			gl.uniform3f(p.u("uSunDir"), ...light.dir);
			gl.uniform3f(p.u("uSun"), ...light.sun);
			gl.uniform3f(p.u("uZenith"), ...light.zenith);
			gl.uniform3f(p.u("uHorizon"), ...light.horizon);
			gl.uniform3f(p.u("uGlow"), ...light.glow);
			gl.uniform2f(p.u("uGlowTo"), ...light.glowTo);
			gl.uniform3f(p.u("uTown"), ...light.town);
			gl.uniform4f(
				p.u("uSeason"),
				look.season.turned,
				look.season.lawns,
				...look.rooms,
			);
			gl.uniform4f(p.u("uAir"), 1 / light.air, wx.fog, 95, light.exposure);
			gl.uniform4f(
				p.u("uNight"),
				light.night,
				secs + 40,
				wx.lying,
				Math.max(wx.rain, wx.lying * 0.3),
			);
			gl.uniform4f(
				p.u("uCloud"),
				wx.cloud,
				look.seed * 13.7 + secs * 0.004,
				look.seed * 7.1,
				look.season.leaves,
			);
			gl.uniform3f(p.u("uTeam"), ...look.team);
			gl.uniform1i(p.u("uShade"), 2);
			gl.uniformMatrix4fv(p.u("uShadeCam"), false, shadeCam);
			gl.uniform2f(p.u("uShadeOn"), shaded ? 1 : 0, 1 / shadeSize);
		};
		gl.activeTexture(gl.TEXTURE2);
		gl.bindTexture(gl.TEXTURE_2D, shadeTex);
		gl.activeTexture(gl.TEXTURE0);
		gl.enable(gl.DEPTH_TEST);
		gl.depthFunc(gl.LEQUAL);
		gl.depthMask(true);
		gl.disable(gl.BLEND);

		// What stands over the water, in it: the city upside down, small.
		const mirror = city.head.sea ? rm.mirror : undefined;
		if (mirror) {
			const flip = new Float32Array([
				1, 0, 0, 0, 0, 1, 0, 0, 0, 0, -1, 0, 0, 0, 0, 1,
			]);
			gl.bindFramebuffer(gl.FRAMEBUFFER, mirror[0]);
			gl.viewport(0, 0, mirror[2], mirror[3]);
			gl.clearColor(0, 0, 0, 0);
			gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
			gl.colorMask(true, true, true, true);
			buildings(P.wall, P.roof, P.solid, (p) =>
				scene(p, mul(cam, flip), [eye[0], eye[1], -eye[2]]),
			);
		}

		gl.bindFramebuffer(gl.FRAMEBUFFER, rm.many);
		gl.viewport(0, 0, w, h);
		gl.clearColor(0, 0, 0, 0);
		gl.clear(gl.COLOR_BUFFER_BIT | gl.DEPTH_BUFFER_BIT);
		buildings(P.wall, P.roof, P.solid, (p) => scene(p, cam, eye));
		scene(P.tree, cam, eye);
		gl.bindVertexArray(L.trees.vao);
		gl.drawArraysInstanced(gl.TRIANGLE_STRIP, 0, 4, L.trees.n);

		scene(P.ground, cam, eye);
		gl.uniform1i(P.ground.u("uPic"), 0);
		gl.uniform1i(P.ground.u("uMirror"), 1);
		gl.uniform1i(P.ground.u("uShape"), 3);
		gl.uniform1f(P.ground.u("uSnowFrom"), look.snowFrom);
		gl.uniform1f(P.ground.u("uWild"), city.head.wild ?? 1);
		gl.activeTexture(gl.TEXTURE3);
		gl.bindTexture(gl.TEXTURE_2D, farShape);
		gl.activeTexture(gl.TEXTURE1);
		gl.bindTexture(gl.TEXTURE_2D, mirror?.[1] ?? nearPic);
		gl.activeTexture(gl.TEXTURE0);
		gl.uniform4f(P.ground.u("uSea"), mirror ? 1 : 0, w, h, 0);
		gl.bindTexture(gl.TEXTURE_2D, nearPic);
		gl.uniform1f(P.ground.u("uFar"), 0);
		gl.uniform4f(P.ground.u("uGrid"), nx, ny, half, side);
		gl.uniform2f(P.ground.u("uUp"), 0.1, -300);
		gl.bindVertexArray(L.ground.vao);
		gl.drawElements(gl.TRIANGLES, L.ground.n, UNSIGNED_SHORT, 0);
		gl.bindTexture(gl.TEXTURE_2D, farPic);
		gl.uniform1f(P.ground.u("uFar"), 1);
		gl.uniform4f(P.ground.u("uGrid"), 0, 0, city.head.far[0], city.head.far[1]);
		gl.uniform2f(P.ground.u("uUp"), 0.5, 0);
		gl.bindVertexArray(L.far.vao);
		gl.drawElements(gl.TRIANGLES, L.far.n, UNSIGNED_SHORT, 0);

		scene(P.sky, cam, eye);
		gl.uniformMatrix4fv(P.sky.u("uBack"), false, backOf(eye, view, lens));
		gl.bindVertexArray(bare);
		gl.drawArrays(gl.TRIANGLES, 0, 3);

		// Its traffic and its lamps, over it all: none of them hides anything.
		gl.depthMask(false);
		gl.enable(gl.BLEND);
		gl.blendFuncSeparate(
			gl.SRC_ALPHA,
			gl.ONE_MINUS_SRC_ALPHA,
			gl.SRC_ALPHA,
			gl.ONE,
		);
		const px = (lens[0]! * w) / 2;
		scene(P.car, cam, eye);
		gl.uniform1f(P.car.u("uPx"), px);
		gl.bindVertexArray(L.cars.vao);
		gl.drawArraysInstanced(gl.POINTS, 0, 16, L.cars.n);
		if (light.night > 0.05) {
			scene(P.lamp, cam, eye);
			gl.uniform1f(P.lamp.u("uPx"), px);
			gl.bindVertexArray(L.lights.vao);
			gl.drawArrays(gl.POINTS, 0, L.lights.n);
			// (The far towns', by a longer step.)
			gl.uniform4f(P.lamp.u("uScale"), 4, 0.1, -300, 0);
			gl.bindVertexArray(L.towns.vao);
			gl.drawArrays(gl.POINTS, 0, L.towns.n);
		}
		gl.disable(gl.BLEND);
		gl.depthMask(true);

		gl.bindFramebuffer(gl.READ_FRAMEBUFFER, rm.many);
		gl.bindFramebuffer(gl.DRAW_FRAMEBUFFER, rm.one);
		gl.blitFramebuffer(0, 0, w, h, 0, 0, w, h, gl.COLOR_BUFFER_BIT, gl.NEAREST);
		gl.bindFramebuffer(gl.READ_FRAMEBUFFER, rm.many);
		gl.invalidateFramebuffer(gl.READ_FRAMEBUFFER, [
			gl.COLOR_ATTACHMENT0,
			gl.DEPTH_ATTACHMENT,
		]);

		// The bloom, then the picture.
		gl.disable(gl.DEPTH_TEST);
		gl.bindVertexArray(bare);
		gl.useProgram(P.blur.p);
		gl.uniform1i(P.blur.u("uPic"), 0);
		const bw = Math.max(1, w >> 2);
		const bh = Math.max(1, h >> 2);
		gl.viewport(0, 0, bw, bh);
		for (const [i, from] of [rm.pic, rm.blur[0]![1]].entries()) {
			gl.bindFramebuffer(gl.FRAMEBUFFER, rm.blur[i]![0]);
			gl.bindTexture(gl.TEXTURE_2D, from);
			gl.uniform3f(
				P.blur.u("uStep"),
				i === 0 ? 1 / bw : 0,
				i === 0 ? 0 : 1 / bh,
				i === 0 ? 1 : 0,
			);
			gl.drawArrays(gl.TRIANGLES, 0, 3);
		}
		gl.bindFramebuffer(gl.FRAMEBUFFER, null);
		gl.viewport(0, 0, w, h);
		gl.useProgram(P.post.p);
		gl.uniform1i(P.post.u("uPic"), 0);
		gl.uniform1i(P.post.u("uBloom"), 1);
		gl.uniform4f(P.post.u("uFall"), wx.rain, wx.snow, secs, w / h);
		gl.uniform2f(P.post.u("uFade"), look.fade, (t * 0.37) % 97);
		gl.bindTexture(gl.TEXTURE_2D, rm.pic);
		gl.activeTexture(gl.TEXTURE1);
		gl.bindTexture(gl.TEXTURE_2D, rm.blur[1]![1]);
		gl.activeTexture(gl.TEXTURE0);
		gl.drawArrays(gl.TRIANGLES, 0, 3);
		gl.bindVertexArray(null);
	};

	for (const { p, name } of pending) {
		if (!gl.getProgramParameter(p, gl.LINK_STATUS) && !gl.isContextLost()) {
			const logs = [
				gl.getProgramInfoLog(p),
				...(gl.getAttachedShaders(p) ?? []).map((s) => gl.getShaderInfoLog(s)),
			]
				.filter(Boolean)
				.join("\n");
			console.error(`city ${name}: ${logs}`);
			freeCard(gl);
			return undefined;
		}
	}
	return {
		draw,
		drop: () => freeCard(gl),
		lost: () => lost,
		ms: city.head.shots.reduce((n, s) => n + s.ms, 0),
		bytes,
	};
};
