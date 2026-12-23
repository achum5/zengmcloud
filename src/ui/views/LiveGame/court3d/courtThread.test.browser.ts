import { generate } from "facesjs";
import { assert, test } from "vitest";
import {
	pixelsOn,
	svgForCourt,
	svgPainted,
	svgPixels,
	type SvgPaint,
} from "./canvases.ts";
import { faceSvg, TILE } from "./faceLayers.ts";
import { makeCourtRng } from "../courtRng.ts";
import { pageFontsHere } from "./pictureFonts.ts";
import { storeFrom } from "./threadStore.ts";
import { makeWall } from "./wall.ts";

// THE COURT ON A THREAD OF ITS OWN PAINTS WHAT THE PAGE'S COURT PAINTS (see
// courtThread.ts): a drawing in SVG the page paints for it is the same
// pixels there as it is here - a player's face as he is drawn small, his
// head's drawings read back, a fan's face in the stands smoothed down (as
// faces.js draws it in the page) - and the home floor handed over is the
// floor.

// The court there: the page's painting of it, its pixels put on a canvas
// of its own with the pen as asked (see canvases.ts svgPainted, off the
// page).
const there = async (p: SvgPaint) => {
	const { pen } = pixelsOn(await svgForCourt(p), p.w, p.h, p.pen);
	return pen.getImageData(0, 0, p.w, p.h).data;
};
const here = async (p: SvgPaint) => {
	const { pen } = await svgPainted(p);
	return pen.getImageData(0, 0, p.w, p.h).data;
};
const same = (a: Uint8ClampedArray, b: Uint8ClampedArray, what: string) => {
	assert.strictEqual(a.length, b.length, what);
	let off = 0;
	for (let i = 0; i < a.length; i++) {
		if (a[i] !== b[i]) {
			off += 1;
		}
	}
	assert.strictEqual(off, 0, `${what}: ${off} values off`);
};
const faceOf = (n: number) => {
	const real = Math.random;
	Math.random = makeCourtRng(`thread test|${n}`);
	try {
		return generate(undefined, { gender: n % 3 === 0 ? "female" : "male" });
	} finally {
		Math.random = real;
	}
};

test("a drawing the page paints for the court there is the same pixels", async () => {
	for (let n = 0; n < 6; n++) {
		const svg = faceSvg(faceOf(n), {});
		// His face as he is drawn small (see faces.ts faceSprite).
		const sprite: SvgPaint = {
			svg,
			w: Math.round(360 * 0.6),
			h: Math.round(445 * 0.6),
			from: [20, 60, 360, 445],
			pen: { willReadFrequently: true },
		};
		same(await here(sprite), await there(sprite), `face ${n}`);
		// A fan's (see crowdFaces.ts).
		const fan: SvgPaint = {
			svg,
			w: 36,
			h: Math.round((36 * 445) / 360),
			from: [20, 60, 360, 445],
			smooth: "high",
		};
		same(await here(fan), await there(fan), `fan ${n}`);
		// His head's drawings, read back (see faces.ts tilePixels).
		const tile: SvgPaint = {
			svg: svg
				.replace('width="400"', `width="${TILE.w}"`)
				.replace('height="600"', `height="${TILE.h}"`),
			w: TILE.w,
			h: TILE.h,
			pen: { willReadFrequently: true },
		};
		same(await svgPixels(tile), await svgForCourt(tile), `tile ${n}`);
	}
});

test("a fan's face, drawn by faces.js in the page for the court there, is the same pixels", async () => {
	for (let n = 0; n < 12; n++) {
		const fan: SvgPaint = {
			svg: {
				face: faceOf(n),
				overrides: { body: { id: "none" }, jersey: { id: "none" } },
			},
			w: 36,
			h: Math.round((36 * 445) / 360),
			from: [20, 60, 360, 445],
			smooth: "high",
		};
		same(await here(fan), await there(fan), `fan's face ${n}`);
	}
});

test("the home floor handed over is the floor", async () => {
	const c = document.createElement("canvas");
	c.width = 333;
	c.height = 177;
	const g = c.getContext("2d")!;
	const grad = g.createLinearGradient(0, 0, 333, 177);
	grad.addColorStop(0, "rgba(180, 120, 60, 1)");
	grad.addColorStop(1, "rgba(20, 60, 160, 0.4)");
	g.fillStyle = grad;
	g.fillRect(0, 0, 333, 177);
	g.font = "bold 40px sans-serif";
	g.fillStyle = "rgba(255,255,255,0.7)";
	g.fillText("HOME", 60, 110);
	// (As courtHost.ts hands it over: its pixels, put on there.)
	const { pen } = pixelsOn(g.getImageData(0, 0, 333, 177).data, 333, 177);
	same(
		g.getImageData(0, 0, 333, 177).data,
		pen.getImageData(0, 0, 333, 177).data,
		"floor",
	);
});

test("the settings there: read as the page had them, kept written back", () => {
	const kept: [string, string | null][] = [];
	const s = storeFrom({ a: "1", b: "2" }, (k, v) => kept.push([k, v]));
	assert.strictEqual(s.getItem("a"), "1");
	assert.strictEqual(s.getItem("z"), null);
	s.setItem("c", "3");
	s.removeItem("a");
	assert.strictEqual(s.getItem("c"), "3");
	assert.strictEqual(s.getItem("a"), null);
	assert.strictEqual(s.length, 2);
	assert.deepEqual(kept, [
		["c", "3"],
		["a", null],
	]);
});

test("the wall keeps what is said till the other end listens, in order", () => {
	const wall = makeWall();
	wall.page.say({ k: "skipShow" });
	wall.page.say({ k: "skipIntro" });
	const heard: string[] = [];
	wall.court.hear((m) => heard.push(m.k));
	wall.page.say({ k: "skipShow" });
	assert.deepEqual(heard, ["skipShow", "skipIntro", "skipShow"]);
});

// (Lettered on a thread with none of the page's stylesheets: a plain worker
// would letter it in the next font the device has, and say it had it.)
test("a font the page's stylesheets declare letters there as it does here", async () => {
	const file =
		"/fonts/saira-extra-condensed/saira-extra-condensed-latin-700-normal.woff2";
	const style = document.createElement("style");
	style.textContent = `@font-face { font-family: "Thread Test"; font-weight: 700; src: url("${file}") format("woff2"); unicode-range: U+0000-00FF; }`;
	document.head.append(style);
	const font = '700 40px "Thread Test", monospace';
	const words = "44 JOHANN KRAFT";
	const wide = (g: CanvasRenderingContext2D) => {
		g.font = font;
		return g.measureText(words).width;
	};
	const pen = document.createElement("canvas").getContext("2d")!;
	const plain = wide(pen);
	await document.fonts.load(font, words);
	const onPage = wide(pen);
	assert.notStrictEqual(onPage, plain);
	const fonts = pageFontsHere().filter((f) => f.family === "Thread Test");
	assert.strictEqual(fonts.length, 1);
	assert.strictEqual(fonts[0]!.how.weight, "700");
	assert.include(fonts[0]!.src, new URL(file, location.href).href);
	const worker = new Worker(
		URL.createObjectURL(
			new Blob(
				[
					`import { declareFonts, lettersWith, pictureFontsIn } from ${JSON.stringify(new URL("./pictureFonts.ts", import.meta.url).href)};
onmessage = async ({ data: { fonts: list, font, words } }) => {
	declareFonts(list);
	const wide = (font) => {
		const g = new OffscreenCanvas(1, 1).getContext("2d");
		g.font = font;
		return g.measureText(words).width;
	};
	const had = fonts.check(font, words);
	const before = wide("700 40px monospace");
	await fonts.load(font, words);
	// (And one the court fetches for itself, painted with before it is in.)
	const own = { family: "Own", src: ${JSON.stringify(new URL(file, location.href).href)}, weight: "700" };
	const board = () => wide("700 40px " + lettersWith(own, "monospace"));
	const ownBefore = board();
	await pictureFontsIn([own]);
	postMessage({ had, before, wide: wide(font), ownBefore, own: board() });
};
postMessage("up");`,
				],
				{ type: "text/javascript" },
			),
		),
		{ type: "module" },
	);
	const said = () =>
		new Promise<unknown>((resolve, reject) => {
			worker.onmessage = (e) => resolve(e.data);
			worker.onerror = (e) => reject(new Error(e.message || "worker"));
		});
	await said();
	worker.postMessage({ fonts, font, words });
	// (Not in till it is asked for: the court asks, see nameTag.ts fontIn.)
	assert.deepEqual(await said(), {
		had: false,
		before: plain,
		wide: onPage,
		ownBefore: plain,
		own: onPage,
	});
	worker.terminate();
	style.remove();
});
